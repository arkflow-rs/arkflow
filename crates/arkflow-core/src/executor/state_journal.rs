//! Execution-local state mutation journal for stateful and window operators.
//!
//! The [`StateBackend`] trait has no cross-component transaction, so a stateful
//! operator cannot ask the backend to "commit with the output". Instead, the
//! mutations of one processing unit are staged in an execution-local journal:
//!
//! * writes go to the pending overlay (bounded by count and bytes);
//! * reads see committed state plus the overlay, so later batches in the same
//!   chain observe staged-but-unacknowledged mutations;
//! * the backend itself only ever contains applied state, which is exactly
//!   what a checkpoint barrier snapshots (the committed epoch);
//! * [`CommitOnAck`] ties the apply to the final output acknowledgement —
//!   staged mutations reach the backend only after the downstream write is
//!   confirmed, and if the wrapped (source-side) acknowledgement then fails,
//!   the applied prefix is compensated so an at-least-once replay cannot
//!   double-apply it.

use crate::input::Ack;
use crate::state::{StateBackend, StateEntry};
use crate::Error;
use async_trait::async_trait;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

// Nested finalization of the same journal must reuse its lock. Compensation
// may outlive its waiter and run in a separate task: carry actual owned lock
// guards across those explicit spawn boundaries, never just journal IDs.
type FinalizationGuard = Arc<tokio::sync::OwnedMutexGuard<()>>;
tokio::task_local! {
    static ACTIVE_FINALIZATION_JOURNALS: Vec<FinalizationGuard>;
}

/// Spawn an owned compensation that a finalization chain awaits. Keep the
/// inherited locks alive even if the original waiter is cancelled. Only this
/// serial, nested compensation path inherits the scope, not unrelated tasks.
pub(crate) fn spawn_with_finalize_scope<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match ACTIVE_FINALIZATION_JOURNALS.try_with(Clone::clone) {
        Ok(locks) => tokio::spawn(ACTIVE_FINALIZATION_JOURNALS.scope(locks, future)),
        Err(_) => tokio::spawn(future),
    }
}

/// Bounds on staged (uncommitted) state. Exceeding either bound fails the
/// staging call so the affected chain surfaces the error instead of growing
/// memory without limit.
#[derive(Debug, Clone, Copy)]
pub(crate) struct JournalLimits {
    /// Maximum number of simultaneously registered transactions (one per
    /// unacknowledged output / open window group).
    pub max_pending_transactions: usize,
    /// Maximum total staged payload bytes across all transactions.
    pub max_staged_bytes: usize,
}

impl Default for JournalLimits {
    fn default() -> Self {
        Self {
            max_pending_transactions: 4_096,
            max_staged_bytes: 64 * 1024 * 1024,
        }
    }
}

/// One staged mutation, in apply order within its transaction.
#[derive(Debug, Clone)]
enum StagedMutation {
    Put {
        namespace: String,
        key: Vec<u8>,
        value: Vec<u8>,
        ttl_ms: Option<u64>,
    },
    Delete {
        namespace: String,
        key: Vec<u8>,
    },
    /// Counter delta — order-independent across transactions, so two
    /// transactions touching the same key may apply in any order.
    Increment {
        namespace: String,
        key: Vec<u8>,
        delta: i64,
        ttl_ms: Option<u64>,
    },
}

impl StagedMutation {
    fn bytes(&self) -> usize {
        match self {
            Self::Put { key, value, .. } => key.len() + value.len(),
            Self::Delete { key, .. } | Self::Increment { key, .. } => key.len(),
        }
    }

    fn storage(&self) -> (&str, &[u8]) {
        match self {
            Self::Put { namespace, key, .. }
            | Self::Delete { namespace, key }
            | Self::Increment { namespace, key, .. } => (namespace, key),
        }
    }

    fn apply_to(&self, value: Option<Vec<u8>>) -> Option<Vec<u8>> {
        match self {
            Self::Put { value: staged, .. } => Some(staged.clone()),
            Self::Delete { .. } => None,
            Self::Increment { delta, .. } => {
                let current = value
                    .and_then(|raw| serde_json::from_slice::<i64>(&raw).ok())
                    .unwrap_or_default();
                Some(
                    serde_json::to_vec(&current.saturating_add(*delta))
                        .expect("i64 serialization cannot fail"),
                )
            }
        }
    }
}

/// Handle for one staging group. `Copy` by design: the journal tracks the
/// group's lifecycle, making `apply`/`complete`/`undo`/`rollback` idempotent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct StateTxn {
    id: u64,
}

/// Lifecycle of a registered transaction.
#[derive(Debug)]
enum TxnState {
    /// Mutations not yet applied to the backend.
    Staged(Vec<StagedMutation>),
    /// Applied to the backend; `previous` holds the pre-apply value of every
    /// mutation (in apply order) so `undo` can compensate. `applied_versions`
    /// is aligned with `mutations`; `None` marks a mutation skipped by the
    /// version fence (it owns nothing and is never restored).
    Applied {
        mutations: Vec<StagedMutation>,
        previous: Vec<Option<StateEntry>>,
        previous_versions: Vec<Option<u64>>,
        applied_versions: Vec<Option<u64>>,
    },
}

/// Durable compensation data retained by an acknowledgement after a journal
/// transaction has been completed.  A later sibling acknowledgement may
/// still need to undo that already-completed state change; dropping the
/// pre-apply values at `complete` would make that impossible.
#[derive(Debug, Clone)]
pub(crate) struct StateRollback {
    txn: StateTxn,
    mutations: Vec<StagedMutation>,
    previous: Vec<Option<StateEntry>>,
    /// Versions the mutations replaced at apply time (what a compensation
    /// restores). `None` for a mutation the version fence skipped.
    previous_versions: Vec<Option<u64>>,
    applied_versions: Vec<Option<u64>>,
    /// Versions the mutations were staged at, kept so a restage can re-arm the
    /// fence with the staged version for a mutation the fence skipped.
    staged_versions: Vec<Option<u64>>,
}

#[derive(Debug, Default)]
struct JournalInner {
    next_id: u64,
    next_version: u64,
    txns: BTreeMap<u64, TxnState>,
    staged_bytes: usize,
    key_versions: BTreeMap<(String, Vec<u8>), u64>,
    /// Version fence, per transaction and aligned with its staged mutations:
    /// the version each key held when the mutation was staged. A retried
    /// apply (after an undo or a delayed attempt) must not overwrite a value
    /// a later committed transaction owns — the staged snapshot is stale and
    /// the replay re-accumulates the same rows into the newer value.
    apply_fences: BTreeMap<u64, Vec<Option<u64>>>,
    /// Mutation indices whose effect is already embedded in a later
    /// transaction's committed value: their compensation was skipped by the
    /// ownership check, so a retried apply must NOT execute them again
    /// (replaying a relative `Increment` would count its delta twice).
    /// Cleared when the transaction completes or is discarded.
    replay_applied: BTreeMap<u64, std::collections::BTreeSet<usize>>,
    /// Transactions whose apply failed AND whose compensating restore also
    /// failed partway. The backend is in an unknown mixed state; a retried
    /// apply would execute relative mutations (Increment) a second time, so
    /// the journal refuses to apply them again until the transaction is
    /// discarded.
    failed_compensation: std::collections::BTreeSet<u64>,
}

impl JournalInner {
    fn release_bytes(&mut self, mutations: &[StagedMutation]) {
        self.staged_bytes = self
            .staged_bytes
            .saturating_sub(mutations.iter().map(StagedMutation::bytes).sum::<usize>());
    }
}

/// The execution-local mutation journal over one state backend.
pub(crate) struct StateJournal {
    backend: Arc<dyn StateBackend>,
    inner: Mutex<JournalInner>,
    /// Serialize backend mutations and their journal version transitions.
    commit_lock: Mutex<()>,
    /// Serialize acknowledgement finalization for this journal across the
    /// whole `apply -> wrapped ack -> complete/undo` interval. Without a
    /// lock spanning that interval, transaction A could be applied, B could
    /// commit the same key, and A could then be retried after undoing over B.
    /// Journals are scoped to one stateful operator task, so this conservative
    /// per-journal lock preserves correctness without a process-wide mutex.
    finalize_lock: Arc<tokio::sync::Mutex<()>>,
    limits: JournalLimits,
}

impl StateJournal {
    pub fn new(backend: Arc<dyn StateBackend>) -> Self {
        Self::with_limits(backend, JournalLimits::default())
    }

    pub fn with_limits(backend: Arc<dyn StateBackend>, limits: JournalLimits) -> Self {
        Self {
            backend,
            inner: Mutex::new(JournalInner::default()),
            commit_lock: Mutex::new(()),
            finalize_lock: Arc::new(tokio::sync::Mutex::new(())),
            limits,
        }
    }

    async fn with_finalize_scope<F, T>(&self, future: F) -> T
    where
        F: Future<Output = T> + Send,
        T: Send,
    {
        let mut locks = ACTIVE_FINALIZATION_JOURNALS
            .try_with(Clone::clone)
            .unwrap_or_default();
        if locks.iter().any(|guard| {
            Arc::ptr_eq(
                tokio::sync::OwnedMutexGuard::mutex(guard),
                &self.finalize_lock,
            )
        }) {
            return future.await;
        }
        locks.push(Arc::new(self.finalize_lock.clone().lock_owned().await));
        ACTIVE_FINALIZATION_JOURNALS.scope(locks, future).await
    }

    /// Undo/abort must complete their outer journal bookkeeping as well as
    /// detached inner rewinds, in particular abort's final rollback/discard.
    /// Acquire the scope first so a cancelled lock waiter never starts work.
    async fn with_compensation_scope<F>(&self, future: F) -> Result<(), Error>
    where
        F: Future<Output = Result<(), Error>> + Send + 'static,
    {
        self.with_finalize_scope(async {
            spawn_with_finalize_scope(future).await.map_err(|error| {
                Error::Process(format!("journal compensation task failed: {error}"))
            })?
        })
        .await
    }

    /// The committed-only backend. Barrier snapshots read through this handle
    /// so a checkpoint captures the applied epoch, never the pending overlay.
    #[cfg(test)]
    pub fn backend(&self) -> &Arc<dyn StateBackend> {
        &self.backend
    }

    #[cfg(test)]
    pub fn pending_transactions(&self) -> usize {
        self.inner.lock().unwrap().txns.len()
    }

    fn transaction_is_registered(&self, txn: StateTxn) -> bool {
        self.inner.lock().unwrap().txns.contains_key(&txn.id)
    }

    /// Capture the pre-apply values for a transaction that is about to be
    /// completed.  The returned token is bounded by the transaction itself
    /// and lets a composite acknowledgement compensate a successful state
    /// child if a later sibling fails.
    fn capture_applied(&self, txn: StateTxn) -> Option<StateRollback> {
        let inner = self.inner.lock().unwrap();
        match inner.txns.get(&txn.id) {
            Some(TxnState::Applied {
                mutations,
                previous,
                previous_versions,
                applied_versions,
            }) => Some(StateRollback {
                txn,
                mutations: mutations.clone(),
                previous: previous.clone(),
                previous_versions: previous_versions.clone(),
                applied_versions: applied_versions.clone(),
                staged_versions: inner.apply_fences.get(&txn.id).cloned().unwrap_or_default(),
            }),
            _ => None,
        }
    }

    /// Restore a completed transaction's bytes conditionally.  Version
    /// fencing in `restore_previous` prevents an older compensation from
    /// erasing a newer commit on the same key. A restore skipped by that
    /// ownership check marks the mutation's effect as embedded in the newer
    /// commit, so a retried apply of the re-staged transaction must not
    /// execute it again.
    fn undo_snapshot(&self, snapshot: &StateRollback) -> Result<(), Error> {
        let _commit_guard = self.commit_lock.lock().unwrap();
        let ownership_skipped = self.restore_previous(
            &snapshot.mutations,
            &snapshot.previous,
            &snapshot.previous_versions,
            &snapshot.applied_versions,
        )?;
        if !ownership_skipped.is_empty() {
            let mut inner = self.inner.lock().unwrap();
            let skips = inner.replay_applied.entry(snapshot.txn.id).or_default();
            for index in ownership_skipped {
                if matches!(
                    snapshot.mutations.get(index),
                    Some(StagedMutation::Increment { .. })
                ) {
                    skips.insert(index);
                }
            }
        }
        Ok(())
    }

    /// Re-stage a completed transaction after a compensating undo.  A
    /// composite acknowledgement can finish its state child before a
    /// sibling source acknowledgement fails; if the composite is retried,
    /// the same transaction id must contain the original mutations again or
    /// the retry would acknowledge the source without reapplying state.
    fn restage_snapshot(&self, snapshot: &StateRollback) -> Result<(), Error> {
        let _commit_guard = self.commit_lock.lock().unwrap();
        let mut inner = self.inner.lock().unwrap();
        if inner.txns.contains_key(&snapshot.txn.id) {
            return Ok(());
        }
        let bytes = snapshot
            .mutations
            .iter()
            .map(StagedMutation::bytes)
            .sum::<usize>();
        if inner.txns.len() >= self.limits.max_pending_transactions {
            return Err(Error::Process(format!(
                "state journal exceeds the {}-transaction pending bound",
                self.limits.max_pending_transactions
            )));
        }
        if inner.staged_bytes.saturating_add(bytes) > self.limits.max_staged_bytes {
            return Err(Error::Process(format!(
                "state journal exceeds the {}-byte staging bound",
                self.limits.max_staged_bytes
            )));
        }
        inner.staged_bytes = inner.staged_bytes.saturating_add(bytes);
        inner.txns.insert(
            snapshot.txn.id,
            TxnState::Staged(snapshot.mutations.clone()),
        );
        // Re-arm the version fence so a retried composite acknowledgement
        // cannot overwrite a value a later committed transaction owns.
        //
        // A mutation that actually applied keeps the version it replaced (the
        // value a compensation writes back). A mutation the fence SKIPPED must
        // keep the version it was STAGED at: its `previous_versions` entry
        // records the newer version it observed while being skipped, and
        // re-arming with that value would make the retry compare equal and
        // write the stale snapshot the skip existed to prevent.
        let fence = snapshot
            .previous_versions
            .iter()
            .enumerate()
            .map(
                |(index, version)| match snapshot.applied_versions.get(index) {
                    Some(Some(_)) => *version,
                    _ => snapshot.staged_versions.get(index).copied().flatten(),
                },
            )
            .collect::<Vec<_>>();
        inner.apply_fences.insert(snapshot.txn.id, fence);
        Ok(())
    }

    /// The version fence a transaction currently carries (test observability).
    #[cfg(test)]
    fn fence_for_test(&self, txn: StateTxn) -> Option<Vec<Option<u64>>> {
        self.inner
            .lock()
            .unwrap()
            .apply_fences
            .get(&txn.id)
            .cloned()
    }

    #[cfg(test)]
    pub fn staged_bytes(&self) -> usize {
        self.inner.lock().unwrap().staged_bytes
    }

    /// Begin a new staging group.
    pub fn begin(&self) -> Result<StateTxn, Error> {
        let mut inner = self.inner.lock().unwrap();
        if inner.txns.len() >= self.limits.max_pending_transactions {
            return Err(Error::Process(format!(
                "state journal exceeds the {}-transaction pending bound: one transaction is \
                 held per open window group (window key) or unacknowledged output, so very \
                 high per-window key cardinality can exhaust the bound — raise \
                 state.max_pending_transactions or reduce the live key set",
                self.limits.max_pending_transactions
            )));
        }
        inner.next_id = inner.next_id.saturating_add(1);
        let id = inner.next_id;
        inner.txns.insert(id, TxnState::Staged(Vec::new()));
        Ok(StateTxn { id })
    }

    /// Read through the overlay: the applied backend value with every staged
    /// transaction's mutations applied in begin order.
    pub fn get(&self, namespace: &str, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        let staged = self.overlay_value(namespace, key)?;
        if let Some(value) = staged {
            return Ok(value);
        }
        self.backend.get(namespace, key)
    }

    /// Overlay value for one key across staged (unapplied) transactions, or
    /// `None` when no staged mutation touches it. Mutations marked
    /// replay-applied (their compensation was skipped because a later commit
    /// owns the key) are already embedded in the backend value and are
    /// excluded, so the overlay does not count them twice either.
    fn overlay_value(&self, namespace: &str, key: &[u8]) -> Result<Option<Option<Vec<u8>>>, Error> {
        // Serialize with apply/undo: a read must not observe the window where
        // a transaction's mutations are already in the backend but its state
        // is still Staged, which would apply the same increment twice.
        let _commit_guard = self.commit_lock.lock().unwrap();
        let inner = self.inner.lock().unwrap();
        let mut value = self.backend.get(namespace, key)?;
        let mut touched = false;
        for (txn_id, state) in inner.txns.iter() {
            let TxnState::Staged(mutations) = state else {
                continue;
            };
            let skips = inner.replay_applied.get(txn_id);
            for (index, mutation) in mutations.iter().enumerate() {
                if skips.is_some_and(|set| set.contains(&index)) {
                    continue;
                }
                let (mutation_namespace, mutation_key) = mutation.storage();
                if mutation_namespace == namespace && mutation_key == key {
                    touched = true;
                    value = mutation.apply_to(value);
                }
            }
        }
        Ok(touched.then_some(value))
    }

    /// Stage a raw put.
    #[cfg(test)]
    pub fn put(
        &self,
        txn: StateTxn,
        namespace: &str,
        key: &[u8],
        value: Vec<u8>,
        ttl_ms: Option<u64>,
    ) -> Result<(), Error> {
        self.stage(
            txn,
            StagedMutation::Put {
                namespace: namespace.to_owned(),
                key: key.to_vec(),
                value,
                ttl_ms,
            },
        )
    }

    /// Replace the snapshot for one key inside a staged transaction.
    ///
    /// Window buffers are serialized as complete values. Appending another
    /// `Put` for the same open window on every input batch would make the
    /// journal's byte bound grow with traffic even though only the latest
    /// snapshot is live. This operation removes older mutations for the key
    /// before staging the replacement while preserving the transaction's
    /// overlay semantics.
    pub fn put_compact(
        &self,
        txn: StateTxn,
        namespace: &str,
        key: &[u8],
        value: Vec<u8>,
        ttl_ms: Option<u64>,
    ) -> Result<(), Error> {
        let mutation = StagedMutation::Put {
            namespace: namespace.to_owned(),
            key: key.to_vec(),
            value,
            ttl_ms,
        };
        let _commit_guard = self.commit_lock.lock().unwrap();
        let mut inner = self.inner.lock().unwrap();
        let removed_bytes = {
            let Some(TxnState::Staged(mutations)) = inner.txns.get(&txn.id) else {
                return Err(Error::Process(
                    "state journal transaction is no longer staged".into(),
                ));
            };
            mutations
                .iter()
                .filter(|existing| existing.storage() == mutation.storage())
                .map(StagedMutation::bytes)
                .sum::<usize>()
        };
        let next_bytes = inner
            .staged_bytes
            .saturating_sub(removed_bytes)
            .saturating_add(mutation.bytes());
        if next_bytes > self.limits.max_staged_bytes {
            return Err(Error::Process(format!(
                "state journal exceeds the {}-byte staging bound",
                self.limits.max_staged_bytes
            )));
        }
        inner.staged_bytes = next_bytes;
        // Rebuild the transaction's mutation list and its version fence
        // together so the two stay aligned while compacting away replaced
        // entries. The journal inner is behind a mutex guard, so the reads
        // are collected as owned data before anything is written back.
        let storage = mutation.storage();
        let storage = (storage.0.to_owned(), storage.1.to_vec());
        let removed_fence = inner.apply_fences.remove(&txn.id);
        let (mut kept_mutations, mut kept_fence) = {
            let Some(TxnState::Staged(mutations)) = inner.txns.get(&txn.id) else {
                return Ok(());
            };
            let mut kept_mutations = Vec::with_capacity(mutations.len());
            let mut kept_fence = Vec::with_capacity(mutations.len());
            let mut fence = removed_fence.unwrap_or_default().into_iter();
            for existing in mutations.iter() {
                let version = fence.next().flatten();
                let existing_storage = existing.storage();
                if existing_storage.0 != storage.0 || existing_storage.1 != storage.1.as_slice() {
                    kept_mutations.push(existing.clone());
                    kept_fence.push(version);
                }
            }
            (kept_mutations, kept_fence)
        };
        kept_mutations.push(mutation);
        let (namespace, key) = kept_mutations
            .last()
            .map(StagedMutation::storage)
            .expect("a compacted transaction always retains one mutation");
        kept_fence.push(
            inner
                .key_versions
                .get(&(namespace.to_owned(), key.to_vec()))
                .copied(),
        );
        kept_fence.resize(kept_mutations.len(), None);
        if let Some(TxnState::Staged(mutations)) = inner.txns.get_mut(&txn.id) {
            *mutations = kept_mutations;
        }
        inner.apply_fences.insert(txn.id, kept_fence);
        Ok(())
    }

    /// Stage a delete.
    pub fn delete(&self, txn: StateTxn, namespace: &str, key: &[u8]) -> Result<(), Error> {
        self.stage(
            txn,
            StagedMutation::Delete {
                namespace: namespace.to_owned(),
                key: key.to_vec(),
            },
        )
    }

    /// Stage a counter delta. Returns the next effective value computed from
    /// the applied backend state plus the staged overlay.
    pub fn update_i64(
        &self,
        txn: StateTxn,
        namespace: &str,
        key: &[u8],
        delta: i64,
        ttl_ms: Option<u64>,
    ) -> Result<i64, Error> {
        let current = self
            .get(namespace, key)?
            .map(|value| serde_json::from_slice::<i64>(&value))
            .transpose()
            .map_err(Error::Serialization)?
            .unwrap_or_default();
        let next = current.saturating_add(delta);
        self.stage(
            txn,
            StagedMutation::Increment {
                namespace: namespace.to_owned(),
                key: key.to_vec(),
                delta,
                ttl_ms,
            },
        )?;
        Ok(next)
    }

    fn stage(&self, txn: StateTxn, mutation: StagedMutation) -> Result<(), Error> {
        let _commit_guard = self.commit_lock.lock().unwrap();
        let mut inner = self.inner.lock().unwrap();
        let byte_len = mutation.bytes();
        if !matches!(inner.txns.get(&txn.id), Some(TxnState::Staged(_))) {
            return Err(Error::Process(
                "state journal transaction is no longer staged".into(),
            ));
        }
        if inner.staged_bytes + byte_len > self.limits.max_staged_bytes {
            return Err(Error::Process(format!(
                "state journal exceeds the {}-byte staging bound",
                self.limits.max_staged_bytes
            )));
        }
        inner.staged_bytes += byte_len;
        let fence_version = {
            let (namespace, key) = mutation.storage();
            inner
                .key_versions
                .get(&(namespace.to_owned(), key.to_vec()))
                .copied()
        };
        if let Some(TxnState::Staged(mutations)) = inner.txns.get_mut(&txn.id) {
            mutations.push(mutation);
        }
        inner
            .apply_fences
            .entry(txn.id)
            .or_default()
            .push(fence_version);
        Ok(())
    }

    /// Apply a staged transaction to the backend. The transaction stays
    /// registered (as applied) until [`StateJournal::complete`], so a
    /// wrapped-acknowledgement failure can still [`StateJournal::undo`] it.
    /// A backend failure during apply compensates the applied prefix and
    /// returns the transaction to the staged state so the caller may retry.
    pub fn apply(&self, txn: StateTxn) -> Result<(), Error> {
        let _commit_guard = self.commit_lock.lock().unwrap();
        let (mutations, staged_versions, replay_applied) = {
            let inner = self.inner.lock().unwrap();
            if inner.failed_compensation.contains(&txn.id) {
                return Err(Error::Process(
                    "state journal transaction already failed to compensate; refusing to \
                     re-apply mutations over an unknown backend state"
                        .into(),
                ));
            }
            match inner.txns.get(&txn.id) {
                Some(TxnState::Staged(mutations)) => {
                    // The fence records the key version each mutation observed
                    // when it was staged (falling back to the current version
                    // for transactions staged before a fence existed). A
                    // retried apply must not overwrite a value a later
                    // committed transaction owns: the staged snapshot is
                    // stale, and the replay re-accumulates the same rows into
                    // the newer value.
                    let staged_versions = match inner.apply_fences.get(&txn.id) {
                        Some(fence) => fence.clone(),
                        None => mutations
                            .iter()
                            .map(|mutation| {
                                let (namespace, key) = mutation.storage();
                                inner
                                    .key_versions
                                    .get(&(namespace.to_owned(), key.to_vec()))
                                    .copied()
                            })
                            .collect::<Vec<_>>(),
                    };
                    // Mutations whose compensation was skipped by the
                    // ownership check are already embedded in a later
                    // committed value; a retried apply must not execute them.
                    let replay_applied = inner.replay_applied.get(&txn.id).cloned();
                    (mutations.clone(), staged_versions, replay_applied)
                }
                Some(TxnState::Applied { .. }) | None => return Ok(()),
            }
        };
        // Capture the pre-apply value of each mutation so `undo` and the
        // failure compensation can restore exactly what changed.
        let mut previous = Vec::with_capacity(mutations.len());
        for mutation in &mutations {
            let (namespace, key) = mutation.storage();
            previous.push(self.backend.get_entry(namespace, key)?);
        }
        let mut applied_versions: Vec<Option<u64>> = vec![None; mutations.len()];
        // The version each mutation actually REPLACED, captured at apply time.
        // `restore_previous` writes this back into the version map, so recording
        // the version observed when the mutation was STAGED would write back a
        // value older than a concurrent commit and silently disable the
        // ownership check for the transaction that owns it.
        let mut previous_versions: Vec<Option<u64>> = vec![None; mutations.len()];
        // Versions written by THIS apply pass: a later mutation of the same
        // transaction on the same key legitimately builds on them instead of
        // being fenced out.
        let mut local_versions = std::collections::BTreeMap::<(String, Vec<u8>), u64>::new();
        for (index, mutation) in mutations.iter().enumerate() {
            let (namespace, key) = mutation.storage();
            let version_key = (namespace.to_owned(), key.to_vec());
            // A mutation whose compensation was skipped (a later committed
            // transaction owns the key) is already in effect; re-executing
            // it would double-apply. Treat it as applied-but-unowned: no
            // backend call, no version, and nothing to compensate later.
            if replay_applied
                .as_ref()
                .is_some_and(|skips| skips.contains(&index))
            {
                continue;
            }
            let current = {
                let inner = self.inner.lock().unwrap();
                local_versions
                    .get(&version_key)
                    .copied()
                    .or_else(|| inner.key_versions.get(&version_key).copied())
            };
            previous_versions[index] = current;
            let owned_by_this_pass = local_versions.contains_key(&version_key);
            // A mutation is stale when the key's version moved since the
            // mutation was staged, because its staged snapshot then predates a
            // newer committed value.
            //
            // `Increment` is exempt: its mutation is a relative delta that the
            // backend applies to whatever value is current, so it composes
            // across transactions in any order and a version move does not make
            // it wrong. `Delete` is destructive and therefore fenced, and it
            // cannot be partially skipped without leaving the transaction's
            // post-conditions inconsistent, so a stale delete fails the whole
            // apply and the caller compensates and retries.
            let destructive = !matches!(mutation, StagedMutation::Increment { .. });
            let stale = destructive && !owned_by_this_pass && current != staged_versions[index];
            if stale {
                match mutation {
                    StagedMutation::Put { .. } => {
                        tracing::debug!(
                            namespace = %namespace,
                            key = %String::from_utf8_lossy(key),
                            "skipping stale journal mutation fenced by a newer committed value"
                        );
                        continue;
                    }
                    StagedMutation::Delete { .. } | StagedMutation::Increment { .. } => {
                        if let Err(rollback_error) = self.restore_previous(
                            &mutations,
                            &previous,
                            &previous_versions,
                            &applied_versions,
                        ) {
                            self.inner
                                .lock()
                                .unwrap()
                                .failed_compensation
                                .insert(txn.id);
                            return Err(Error::Process(format!(
                                "state journal apply refused a stale mutation; rollback also \
                                 failed ({rollback_error})"
                            )));
                        }
                        return Err(Error::Process(format!(
                            "state journal refused a stale {} for key '{}': the staged snapshot \
                             predates a newer committed value",
                            if matches!(mutation, StagedMutation::Delete { .. }) {
                                "delete"
                            } else {
                                "increment"
                            },
                            String::from_utf8_lossy(key)
                        )));
                    }
                }
            }
            let result = match mutation {
                StagedMutation::Put {
                    namespace,
                    key,
                    value,
                    ttl_ms,
                } => self.backend.put_with_ttl(
                    namespace,
                    key,
                    value,
                    *ttl_ms,
                    crate::state::now_ms(),
                ),
                StagedMutation::Delete { namespace, key } => {
                    self.backend.delete(namespace, key).map(|_| ())
                }
                StagedMutation::Increment {
                    namespace,
                    key,
                    delta,
                    ttl_ms,
                } => self
                    .backend
                    .update_i64_with_ttl(namespace, key, *delta, *ttl_ms)
                    .map(|_| ()),
            };
            match result {
                Ok(_) => {
                    let version = {
                        let mut inner = self.inner.lock().unwrap();
                        inner.next_version = inner.next_version.saturating_add(1);
                        let version = inner.next_version;
                        let (namespace, key) = mutation.storage();
                        inner
                            .key_versions
                            .insert((namespace.to_owned(), key.to_vec()), version);
                        version
                    };
                    applied_versions[index] = Some(version);
                    local_versions.insert(version_key, version);
                }
                Err(error) => {
                    // Compensate the applied mutations so the backend does not
                    // keep a partial transaction a retry would double-apply.
                    // Fenced (skipped) mutations own nothing and are excluded
                    // by the None entries.
                    let ownership_skipped = self.restore_previous(
                        &mutations,
                        &previous,
                        &previous_versions,
                        &applied_versions,
                    );
                    if let Err(rollback_error) = ownership_skipped {
                        self.inner
                            .lock()
                            .unwrap()
                            .failed_compensation
                            .insert(txn.id);
                        return Err(Error::Process(format!(
                            "state journal apply failed ({error}); rollback also failed ({rollback_error})"
                        )));
                    }
                    return Err(error);
                }
            }
        }
        let mut inner = self.inner.lock().unwrap();
        if let Some(state) = inner.txns.get_mut(&txn.id) {
            if matches!(state, TxnState::Staged(_)) {
                *state = TxnState::Applied {
                    mutations,
                    previous,
                    previous_versions,
                    applied_versions,
                };
            }
        }
        Ok(())
    }

    /// Complete an applied transaction: its wrapped acknowledgement
    /// succeeded, so the applied state becomes final. No-op otherwise.
    pub fn complete(&self, txn: StateTxn) {
        let _commit_guard = self.commit_lock.lock().unwrap();
        let mut inner = self.inner.lock().unwrap();
        inner.apply_fences.remove(&txn.id);
        inner.replay_applied.remove(&txn.id);
        inner.failed_compensation.remove(&txn.id);
        if let Some(state) = inner.txns.remove(&txn.id) {
            let (mutations, applied_versions) = match state {
                // A rolled-back transaction never touched the backend: its
                // staged fences belong to the PREVIOUS value and must stay.
                TxnState::Staged(mutations) => (mutations, Vec::new()),
                TxnState::Applied {
                    mutations,
                    applied_versions,
                    ..
                } => (mutations, applied_versions),
            };
            // A COMPLETED delete leaves no live value, so its fence can be
            // reclaimed — but only when the fence still belongs to this
            // delete and no pending transaction staged on top of it. Removing
            // it unconditionally made a Put staged after the delete (fence =
            // the delete's version) look stale and silently drop the write;
            // removing a fence a newer commit now owns would break that
            // transaction's undo ownership check.
            for (index, mutation) in mutations.iter().enumerate() {
                let StagedMutation::Delete { .. } = mutation else {
                    continue;
                };
                let Some(version) = applied_versions.get(index).copied().flatten() else {
                    continue;
                };
                let (namespace, key) = mutation.storage();
                let version_key = (namespace.to_owned(), key.to_vec());
                if inner.key_versions.get(&version_key).copied() != Some(version) {
                    continue;
                }
                if Self::fence_referenced(&inner, txn.id, &version_key, version) {
                    continue;
                }
                inner.key_versions.remove(&version_key);
            }
            inner.release_bytes(&mutations);
        }
    }

    /// Whether another live transaction staged a mutation on `key` while the
    /// key's fence was `version`. Such a transaction's apply is not stale:
    /// the fence it captured is the value it intends to build on, so the
    /// delete's fence must survive until that transaction settles.
    fn fence_referenced(
        inner: &JournalInner,
        completed: u64,
        key: &(String, Vec<u8>),
        version: u64,
    ) -> bool {
        inner.txns.iter().any(|(id, state)| {
            if *id == completed {
                return false;
            }
            let mutations = match state {
                TxnState::Staged(mutations) => mutations,
                TxnState::Applied { mutations, .. } => mutations,
            };
            let Some(fences) = inner.apply_fences.get(id) else {
                return false;
            };
            mutations.iter().enumerate().any(|(index, mutation)| {
                let (namespace, candidate) = mutation.storage();
                namespace == key.0.as_str()
                    && candidate == key.1.as_slice()
                    && fences.get(index).copied().flatten() == Some(version)
            })
        })
    }

    /// Compensating rollback of an applied transaction: restore the
    /// pre-apply value of every mutation so an at-least-once replay cannot
    /// double-apply it. A successful undo returns the transaction to
    /// `Staged`, because a transient wrapped-ack failure retries this same
    /// acknowledgement and must apply the mutation again.
    pub fn undo(&self, txn: StateTxn) -> Result<(), Error> {
        let _commit_guard = self.commit_lock.lock().unwrap();
        let applied = {
            let inner = self.inner.lock().unwrap();
            match inner.txns.get(&txn.id) {
                Some(TxnState::Applied {
                    mutations,
                    previous,
                    previous_versions,
                    applied_versions,
                }) => (
                    mutations.clone(),
                    previous.clone(),
                    previous_versions.clone(),
                    applied_versions.clone(),
                ),
                _ => return Ok(()),
            }
        };
        let ownership_skipped =
            self.restore_previous(&applied.0, &applied.1, &applied.2, &applied.3)?;
        let mut inner = self.inner.lock().unwrap();
        // A skipped restore means the mutation's effect is embedded in a
        // later committed value. Mark relative mutations (Increment) so the
        // retried apply does not execute them again — that would count the
        // delta a second time. Absolute writes are self-healing: their
        // version fence refuses the stale snapshot on replay.
        if !ownership_skipped.is_empty() {
            let skips = inner.replay_applied.entry(txn.id).or_default();
            for index in ownership_skipped {
                if matches!(applied.0.get(index), Some(StagedMutation::Increment { .. })) {
                    skips.insert(index);
                }
            }
        }
        if let Some(TxnState::Applied { mutations, .. }) = inner.txns.remove(&txn.id) {
            inner.txns.insert(txn.id, TxnState::Staged(mutations));
        }
        Ok(())
    }

    /// Apply and complete in one step, for callers that gate the commit on a
    /// condition they already know succeeded (no wrapped acknowledgement).
    pub fn commit(&self, txn: StateTxn) -> Result<(), Error> {
        self.apply(txn)?;
        self.complete(txn);
        Ok(())
    }

    /// Discard a staged (unapplied) transaction without applying it.
    pub fn rollback(&self, txn: StateTxn) {
        self.complete(txn);
    }

    /// Restore pre-apply values in reverse order (a transaction may mutate
    /// the same key more than once). `applied_versions` is aligned with
    /// `mutations`; `None` entries were skipped by the version fence and own
    /// nothing, so restoring them would erase a newer committed value.
    /// Returns the indices whose restore was skipped because a later
    /// committed transaction owns the key — the mutation's effect lives
    /// inside that newer value.
    fn restore_previous(
        &self,
        mutations: &[StagedMutation],
        previous: &[Option<StateEntry>],
        previous_versions: &[Option<u64>],
        applied_versions: &[Option<u64>],
    ) -> Result<Vec<usize>, Error> {
        let entries = mutations
            .iter()
            .zip(previous)
            .zip(previous_versions)
            .zip(applied_versions)
            .enumerate()
            .collect::<Vec<_>>();
        let mut ownership_skipped = Vec::new();
        for (index, (((mutation, value), previous_version), applied_version)) in
            entries.into_iter().rev()
        {
            let Some(applied_version) = applied_version else {
                continue;
            };
            let applied_version = *applied_version;
            let (namespace, key) = mutation.storage();
            let version_key = (namespace.to_owned(), key.to_vec());
            let owns_current_value = self
                .inner
                .lock()
                .unwrap()
                .key_versions
                .get(&version_key)
                .copied()
                == Some(applied_version);
            if !owns_current_value {
                // A later committed transaction owns this key. Restoring the
                // older bytes would erase that valid commit.
                ownership_skipped.push(index);
                continue;
            }
            self.backend.restore_entry(namespace, key, value.as_ref())?;
            let mut inner = self.inner.lock().unwrap();
            if inner.key_versions.get(&version_key).copied() == Some(applied_version) {
                match previous_version {
                    Some(version) => {
                        inner.key_versions.insert(version_key, *version);
                    }
                    None => {
                        inner.key_versions.remove(&version_key);
                    }
                }
            }
        }
        Ok(ownership_skipped)
    }
}

/// Acknowledgement that applies a journal transaction before delegating, so
/// state finalization is ordered after the downstream output confirms its
/// write (and before the WAL cursor / source commit of the wrapped ack).
///
/// If the wrapped acknowledgement fails after the apply, the transaction is
/// undone: the source position stays uncommitted, the record replays, and the
/// replayed mutation applies exactly once.
#[derive(Clone)]
pub(crate) struct CommitOnAck {
    journal: Arc<StateJournal>,
    txn: StateTxn,
    inner: Arc<dyn Ack>,
    completed_rollback: Arc<Mutex<Option<StateRollback>>>,
}

/// Acknowledgement that atomically finalizes several journal transactions with
/// one wrapped acknowledgement. Window firing can touch multiple groups in a
/// single output; keeping the source acknowledgement inside this composite is
/// what lets a source failure undo every group instead of leaving finalized
/// window state behind.
#[derive(Clone)]
pub(crate) struct CommitGroupOnAck {
    journal: Arc<StateJournal>,
    txns: Vec<StateTxn>,
    inner: Arc<dyn Ack>,
    completed_rollbacks: Arc<Mutex<Option<Vec<StateRollback>>>>,
}

impl CommitGroupOnAck {
    pub fn new(journal: Arc<StateJournal>, txns: Vec<StateTxn>, inner: Arc<dyn Ack>) -> Self {
        Self {
            journal,
            txns,
            inner,
            completed_rollbacks: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl Ack for CommitGroupOnAck {
    async fn ack(&self) -> Result<(), Error> {
        self.journal
            .with_finalize_scope(async {
                let mut applied = Vec::with_capacity(self.txns.len());
                for txn in &self.txns {
                    if let Err(error) = self.journal.apply(*txn) {
                        for applied_txn in applied.iter().rev() {
                            let _ = self.journal.undo(*applied_txn);
                        }
                        return Err(error);
                    }
                    applied.push(*txn);
                }
                match self.inner.ack().await {
                    Ok(()) => {
                        let rollbacks = self
                            .txns
                            .iter()
                            .filter_map(|txn| self.journal.capture_applied(*txn))
                            .collect::<Vec<_>>();
                        for txn in &self.txns {
                            self.journal.complete(*txn);
                        }
                        let should_store = !rollbacks.is_empty()
                            || self.completed_rollbacks.lock().unwrap().is_none();
                        if should_store {
                            *self.completed_rollbacks.lock().unwrap() = Some(rollbacks);
                        }
                        Ok(())
                    }
                    Err(error) => {
                        let mut rollback_error = None;
                        for txn in applied.iter().rev() {
                            if let Err(undo_error) = self.journal.undo(*txn) {
                                rollback_error.get_or_insert(undo_error);
                            }
                        }
                        match rollback_error {
                            Some(undo_error) => Err(Error::Process(format!(
                                "source acknowledgement failed ({error}); state rollback also failed ({undo_error})"
                            ))),
                            None => Err(error),
                        }
                    }
                }
            })
            .await
    }

    fn mark_held(&self) {
        self.inner.mark_held();
    }

    fn release_held(&self) {
        self.inner.release_held();
    }

    async fn undo(&self) -> Result<(), Error> {
        let owned = self.clone();
        self.journal
            .with_compensation_scope(async move {
                // Compensate the journal state BEFORE rewinding the source/WAL
                // cursor: the rewind is the last durable step, mirroring the
                // forward path where the cursor advances only after state
                // commits. A crash between the two steps leaves the delivery
                // replayable instead of a cursor rewound over an
                // uncompensated mutation. If the state compensation itowned
                // fails, the cursor is NOT rewound — the transaction stays
                // retryable.
                let mut state_error = None;
                for txn in &owned.txns {
                    if owned.journal.transaction_is_registered(*txn) {
                        if let Err(error) = owned.journal.undo(*txn) {
                            state_error.get_or_insert(error);
                        }
                    }
                }
                let completed_rollbacks = { owned.completed_rollbacks.lock().unwrap().take() };
                if let Some(rollbacks) = completed_rollbacks {
                    for rollback in rollbacks.iter().rev() {
                        if let Err(error) = owned.journal.undo_snapshot(rollback) {
                            state_error.get_or_insert(error);
                        }
                    }
                    for rollback in &rollbacks {
                        if let Err(error) = owned.journal.restage_snapshot(rollback) {
                            state_error.get_or_insert(error);
                        }
                    }
                    *owned.completed_rollbacks.lock().unwrap() = Some(rollbacks);
                }
                if let Some(error) = state_error {
                    return Err(error);
                }
                owned.inner.undo().await.err().map_or(Ok(()), Err)
            })
            .await
    }

    async fn abort(&self) -> Result<(), Error> {
        // The output may fail before this acknowledgement is ever called.
        // `fired_ack` has already removed the transactions from the window's
        // lookup map, so explicitly discard their staged mutations here;
        // otherwise a one-target send failure leaks a transaction forever and
        // can eventually exhaust the journal bound.
        let owned = self.clone();
        self.journal
            .with_compensation_scope(async move {
                let inner_result = owned.inner.abort().await;
                let mut compensation_error = None;
                for txn in &owned.txns {
                    if owned.journal.transaction_is_registered(*txn) {
                        if let Err(error) = owned.journal.undo(*txn) {
                            compensation_error.get_or_insert(error);
                        }
                        owned.journal.rollback(*txn);
                    }
                }
                if let Some(rollbacks) = owned.completed_rollbacks.lock().unwrap().take() {
                    for rollback in rollbacks.iter().rev() {
                        if let Err(error) = owned.journal.undo_snapshot(rollback) {
                            compensation_error.get_or_insert(error);
                        }
                    }
                }
                match (inner_result, compensation_error) {
                    (Ok(()), None) => Ok(()),
                    (Ok(()), Some(error)) => Err(error),
                    (Err(error), Some(compensation)) => Err(Error::Process(format!(
                        "{error}; compensation also failed: {compensation}"
                    ))),
                    (Err(error), None) => Err(error),
                }
            })
            .await
    }
}

impl CommitOnAck {
    pub fn new(journal: Arc<StateJournal>, txn: StateTxn, inner: Arc<dyn Ack>) -> Self {
        Self {
            journal,
            txn,
            inner,
            completed_rollback: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl Ack for CommitOnAck {
    async fn ack(&self) -> Result<(), Error> {
        self.journal
            .with_finalize_scope(async {
                // Idempotent at the journal level: a retry after a transient
                // backend failure re-applies only the unapplied transaction.
                self.journal.apply(self.txn)?;
                match self.inner.ack().await {
                    Ok(()) => {
                        if let Some(rollback) = self.journal.capture_applied(self.txn) {
                            *self.completed_rollback.lock().unwrap() = Some(rollback);
                        }
                        self.journal.complete(self.txn);
                        Ok(())
                    }
                    Err(error) => {
                        if let Err(undo_error) = self.journal.undo(self.txn) {
                            return Err(Error::Process(format!(
                                "source acknowledgement failed ({error}); state rollback also failed ({undo_error})"
                            )));
                        }
                        Err(error)
                    }
                }
            })
            .await
    }

    fn mark_held(&self) {
        self.inner.mark_held();
    }

    fn release_held(&self) {
        self.inner.release_held();
    }

    async fn undo(&self) -> Result<(), Error> {
        let owned = self.clone();
        self.journal
            .with_compensation_scope(async move {
                // Compensate the journal state BEFORE rewinding the source/WAL
                // cursor: the rewind is the last durable step, mirroring the
                // forward path where the cursor advances only after state
                // commits. If the state compensation itself fails, the cursor
                // is NOT rewound — the transaction stays retryable.
                let state_result = if owned.journal.transaction_is_registered(owned.txn) {
                    owned.journal.undo(owned.txn)
                } else {
                    let completed_rollback = { owned.completed_rollback.lock().unwrap().take() };
                    if let Some(rollback) = completed_rollback {
                        let result = owned
                            .journal
                            .undo_snapshot(&rollback)
                            .and_then(|()| owned.journal.restage_snapshot(&rollback));
                        *owned.completed_rollback.lock().unwrap() = Some(rollback);
                        result
                    } else {
                        Ok(())
                    }
                };
                state_result?;
                owned.inner.undo().await.err().map_or(Ok(()), Err)
            })
            .await
    }

    async fn abort(&self) -> Result<(), Error> {
        let owned = self.clone();
        self.journal
            .with_compensation_scope(async move {
                let inner_result = owned.inner.abort().await;
                let mut compensation_error = None;
                if owned.journal.transaction_is_registered(owned.txn) {
                    if let Err(error) = owned.journal.undo(owned.txn) {
                        compensation_error.get_or_insert(error);
                    }
                    owned.journal.rollback(owned.txn);
                } else {
                    let completed_rollback = { owned.completed_rollback.lock().unwrap().take() };
                    if let Some(rollback) = completed_rollback {
                        if let Err(error) = owned.journal.undo_snapshot(&rollback) {
                            compensation_error.get_or_insert(error);
                        }
                    }
                }
                match (inner_result, compensation_error) {
                    (Ok(()), None) => Ok(()),
                    (Ok(()), Some(error)) => Err(error),
                    (Err(error), Some(compensation)) => Err(Error::Process(format!(
                        "{error}; compensation also failed: {compensation}"
                    ))),
                    (Err(error), None) => Err(error),
                }
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::RedbStateBackend;

    fn backend() -> Arc<dyn StateBackend> {
        let dir = tempfile::tempdir().unwrap();
        let backend: Arc<dyn StateBackend> =
            Arc::new(RedbStateBackend::open(dir.path(), 1).unwrap());
        // Keep the tempdir alive for the test's duration; the OS reclaims it
        // after the test process exits.
        std::mem::forget(dir);
        backend
    }

    #[test]
    fn reads_see_applied_plus_staged_overlay() {
        let journal = StateJournal::new(backend());
        journal.backend().put("ns", b"k", b"1").unwrap();
        let txn = journal.begin().unwrap();
        assert_eq!(journal.update_i64(txn, "ns", b"k", 2, None).unwrap(), 3);
        // Overlay visible to readers, invisible to the backend.
        assert_eq!(journal.get("ns", b"k").unwrap(), Some(b"3".to_vec()));
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );
        journal.commit(txn).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"3".to_vec())
        );
        assert_eq!(journal.pending_transactions(), 0);
    }

    #[test]
    fn staged_increments_compose_across_pending_transactions_in_any_order() {
        let journal = StateJournal::new(backend());
        let first = journal.begin().unwrap();
        journal.update_i64(first, "ns", b"k", 1, None).unwrap();
        let second = journal.begin().unwrap();
        // The second batch sees the first batch's staged increment.
        assert_eq!(journal.update_i64(second, "ns", b"k", 1, None).unwrap(), 2);
        // Commits fire in acknowledgement order, not begin order.
        journal.commit(second).unwrap();
        journal.commit(first).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"2".to_vec())
        );
    }

    #[test]
    fn rollback_discards_staged_mutations() {
        let journal = StateJournal::new(backend());
        let txn = journal.begin().unwrap();
        journal.update_i64(txn, "ns", b"k", 5, None).unwrap();
        journal.rollback(txn);
        journal.rollback(txn); // idempotent
        assert!(journal.get("ns", b"k").unwrap().is_none());
        assert_eq!(journal.staged_bytes(), 0);
        assert_eq!(journal.pending_transactions(), 0);
    }

    #[test]
    fn retried_apply_does_not_overwrite_a_newer_committed_value() {
        let journal = StateJournal::new(backend());
        let first = journal.begin().unwrap();
        journal
            .put(first, "ns", b"k", b"stale".to_vec(), None)
            .unwrap();
        journal.apply(first).unwrap();
        // The wrapped acknowledgement failed: undo returns the transaction to
        // the staged state so the caller retries it.
        journal.undo(first).unwrap();
        // Meanwhile a later transaction commits the same key.
        let second = journal.begin().unwrap();
        journal
            .put(second, "ns", b"k", b"fresh".to_vec(), None)
            .unwrap();
        journal.commit(second).unwrap();
        // The retry must be fenced: applying the stale snapshot over the
        // newer commit would erase a valid value (the replay re-accumulates
        // the same rows into the newer transaction instead).
        journal.apply(first).unwrap();
        journal.complete(first);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"fresh".to_vec())
        );
    }

    /// Regression: the fence exempted `Delete`, so a compensated transaction
    /// that was retried replayed its stale delete over a value a later
    /// transaction had committed — and the replay that should have restored the
    /// window's rows had already been acknowledged.
    #[test]
    fn retried_delete_does_not_erase_a_newer_committed_value() {
        let journal = StateJournal::new(backend());
        let first = journal.begin().unwrap();
        journal.delete(first, "ns", b"k").unwrap();
        journal.apply(first).unwrap();
        // The wrapped acknowledgement failed: undo returns the transaction to
        // the staged state so the caller retries it.
        journal.undo(first).unwrap();
        // Meanwhile a later transaction commits a value for the same key.
        let second = journal.begin().unwrap();
        journal
            .put(second, "ns", b"k", b"fresh".to_vec(), None)
            .unwrap();
        journal.commit(second).unwrap();
        // The retry must not erase the newer commit; it reports the stale
        // mutation so the caller can compensate rather than silently corrupt.
        let error = journal.apply(first).unwrap_err().to_string();
        assert!(error.contains("stale delete"), "{error}");
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"fresh".to_vec())
        );
        journal.complete(first);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"fresh".to_vec())
        );
    }

    /// A stale `Increment` still applies: its delta composes with whatever the
    /// key holds now, which is the documented counter contract. Only the
    /// destructive kinds are fenced.
    #[test]
    fn increments_stay_exempt_from_the_version_fence() {
        let journal = StateJournal::new(backend());
        let first = journal.begin().unwrap();
        journal.update_i64(first, "ns", b"k", 1, None).unwrap();
        journal.apply(first).unwrap();
        journal.undo(first).unwrap();
        // A later transaction replaces the value outright.
        let second = journal.begin().unwrap();
        journal
            .put(second, "ns", b"k", b"5".to_vec(), None)
            .unwrap();
        journal.commit(second).unwrap();
        // The retry of the relative mutation still lands on the newer value.
        journal.apply(first).unwrap();
        journal.complete(first);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"6".to_vec())
        );
    }

    /// Regression: `undo` must write back the version it actually replaced. A
    /// compensation that stored the STAGE-time version wrote an older version
    /// into the map, so the transaction owning the newer value no longer
    /// recognized its own key and skipped its rollback — the mutation stayed
    /// applied while its source position was uncommitted, and the replay
    /// applied it twice.
    /// Regression: a mutation the fence SKIPPED records the newer version it
    /// observed while being skipped. Re-arming the fence with that value made
    /// the retry compare equal, so the stale snapshot the skip existed to
    /// prevent was written after all.
    #[test]
    fn a_restaged_transaction_keeps_skipping_the_mutation_it_was_fenced_on() {
        let journal = StateJournal::new(backend());
        // Transaction A stages a snapshot write for a key that does not exist.
        let first = journal.begin().unwrap();
        journal
            .put(first, "ns", b"k", b"old".to_vec(), None)
            .unwrap();
        // A later transaction commits a newer value for the same key first.
        let second = journal.begin().unwrap();
        journal
            .put(second, "ns", b"k", b"fresh".to_vec(), None)
            .unwrap();
        journal.commit(second).unwrap();

        // A sibling failure restages A before it ever applies: the transaction
        // returns to staged with the fence it staged at.
        // A's attempt is skipped by the fence.
        journal.apply(first).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"fresh".to_vec())
        );
        let rollback = journal
            .capture_applied(first)
            .expect("the skipped transaction still carries compensation data");
        assert_eq!(
            rollback.applied_versions,
            vec![None],
            "the mutation was skipped, not applied"
        );

        // The acknowledgement succeeded, so the transaction is completed; a
        // later sibling failure restages it from the retained rollback data.
        journal.complete(first);
        journal.restage_snapshot(&rollback).unwrap();
        assert_eq!(
            journal
                .fence_for_test(first)
                .expect("the restaged transaction is fenced"),
            vec![None],
            "the fence must keep the staged version, not the version seen while skipped"
        );

        // The retry must still be fenced: the skip was not a one-off.
        journal.apply(first).unwrap();
        journal.complete(first);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"fresh".to_vec()),
            "the restaged transaction must not write its stale snapshot over the newer commit"
        );
    }

    #[tokio::test]
    async fn undo_restores_the_version_it_replaced_so_the_owner_still_recognizes_it() {
        let journal = Arc::new(StateJournal::new(backend()));
        let failing = Arc::new(RecordingAck {
            acked: Mutex::new(false),
            fail: std::sync::atomic::AtomicBool::new(true),
        });
        let succeeding = Arc::new(RecordingAck {
            acked: Mutex::new(false),
            fail: std::sync::atomic::AtomicBool::new(false),
        });

        // Both transactions stage their increment before either applies.
        let first = journal.begin().unwrap();
        journal.update_i64(first, "ns", b"k", 1, None).unwrap();
        let second = journal.begin().unwrap();
        journal.update_i64(second, "ns", b"k", 1, None).unwrap();

        // The second transaction commits first, and its acknowledgement keeps
        // the compensation data for a later sibling failure.
        let second_ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(
            journal.clone(),
            second,
            succeeding.clone() as Arc<dyn Ack>,
        ));
        second_ack.ack().await.unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );

        // The first transaction applies over the newer value and then its
        // acknowledgement fails, so the journal compensates it.
        let first_ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(
            journal.clone(),
            first,
            failing.clone() as Arc<dyn Ack>,
        ));
        assert!(first_ack.ack().await.is_err());
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec()),
            "the compensation restores the value the first transaction replaced"
        );

        // A sibling failure now compensates the already-completed second
        // transaction. It must still recognize the key as its own: before the
        // fix the version written back by the first compensation was the one
        // observed at STAGE time, so the ownership check failed and the
        // increment survived.
        second_ack.undo().await.unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            None,
            "the owning transaction's rollback must still recognize its version"
        );
    }

    #[test]
    fn commit_is_idempotent() {
        let journal = StateJournal::new(backend());
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        journal.commit(txn).unwrap();
        journal.commit(txn).unwrap(); // second commit is a no-op
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"v".to_vec())
        );
    }

    #[test]
    fn undo_restores_the_pre_apply_state() {
        let journal = StateJournal::new(backend());
        journal.backend().put("ns", b"pre", b"old").unwrap();
        let txn = journal.begin().unwrap();
        journal
            .put(txn, "ns", b"pre", b"new".to_vec(), None)
            .unwrap();
        journal
            .put(txn, "ns", b"fresh", b"1".to_vec(), None)
            .unwrap();
        journal.update_i64(txn, "ns", b"counter", 7, None).unwrap();
        journal.apply(txn).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"counter").unwrap(),
            Some(b"7".to_vec())
        );
        journal.undo(txn).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"pre").unwrap(),
            Some(b"old".to_vec())
        );
        assert!(journal.backend().get("ns", b"fresh").unwrap().is_none());
        assert!(journal.backend().get("ns", b"counter").unwrap().is_none());
        // Undo keeps the transaction staged so the same acknowledgement can
        // retry after a transient wrapped-ack failure.
        assert_eq!(journal.pending_transactions(), 1);
    }

    #[test]
    fn skipped_increment_compensation_does_not_double_count_on_retry() {
        let journal = StateJournal::new(backend());
        // A applies +1.
        let a = journal.begin().unwrap();
        journal.update_i64(a, "ns", b"k", 1, None).unwrap();
        journal.apply(a).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );
        // B commits +1 while A is applied: the committed value now embeds
        // A's delta.
        let b = journal.begin().unwrap();
        journal.update_i64(b, "ns", b"k", 1, None).unwrap();
        journal.apply(b).unwrap();
        journal.complete(b);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"2".to_vec())
        );
        // A's wrapped acknowledgement fails: the compensation is skipped
        // because B's commit owns the key.
        journal.undo(a).unwrap();
        // The overlay must not count A's staged delta either: the value is
        // B's committed 2, not 3.
        assert_eq!(
            journal.get("ns", b"k").unwrap(),
            Some(b"2".to_vec()),
            "the overlay excludes a replay-applied increment whose compensation was skipped"
        );
        // A retries and must NOT apply its delta again: the correct final
        // value stays B's 2.
        journal.apply(a).unwrap();
        journal.complete(a);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"2".to_vec()),
            "a retried increment whose compensation was skipped must not double-count"
        );
    }

    #[test]
    fn undo_skipped_compensation_still_restores_when_the_key_is_owned() {
        // Control: an increment whose compensation is NOT skipped keeps the
        // old retry semantics — undo restores, retry re-applies exactly once.
        let journal = StateJournal::new(backend());
        let a = journal.begin().unwrap();
        journal.update_i64(a, "ns", b"k", 1, None).unwrap();
        journal.apply(a).unwrap();
        journal.undo(a).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            None,
            "an owned compensation still restores the pre-apply value"
        );
        journal.apply(a).unwrap();
        journal.complete(a);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec()),
            "the retried increment applies exactly once when the key was never taken over"
        );
    }

    #[test]
    fn delete_completion_keeps_fences_referenced_by_pending_transactions() {
        let journal = StateJournal::new(backend());
        journal.backend().put("ns", b"k", b"old").unwrap();
        // A deletes the key and applies; its wrapped ack is still pending.
        let a = journal.begin().unwrap();
        journal.delete(a, "ns", b"k").unwrap();
        journal.apply(a).unwrap();
        assert!(journal.backend().get("ns", b"k").unwrap().is_none());
        // B stages a Put AFTER the delete applied: it captures A's fence.
        let b = journal.begin().unwrap();
        journal.put(b, "ns", b"k", b"new".to_vec(), None).unwrap();
        // A's completion must not reclaim the fence B captured, or B's Put
        // would look stale and be silently skipped.
        journal.complete(a);
        journal.apply(b).unwrap();
        journal.complete(b);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"new".to_vec()),
            "a Put staged after a completed delete must not be fenced out"
        );
    }

    #[test]
    fn delete_completion_reclaims_an_unreferenced_fence() {
        let journal = StateJournal::new(backend());
        journal.backend().put("ns", b"k", b"old").unwrap();
        let a = journal.begin().unwrap();
        journal.delete(a, "ns", b"k").unwrap();
        journal.apply(a).unwrap();
        journal.complete(a);
        let inner = journal.inner.lock().unwrap();
        assert!(
            !inner
                .key_versions
                .contains_key(&("ns".to_string(), b"k".to_vec())),
            "a completed delete with no pending stager reclaims its fence"
        );
    }

    #[test]
    fn staging_bounds_are_enforced() {
        let journal = StateJournal::with_limits(
            backend(),
            JournalLimits {
                max_pending_transactions: 1,
                max_staged_bytes: 4,
            },
        );
        let txn = journal.begin().unwrap();
        assert!(journal.begin().is_err());
        assert!(journal.put(txn, "ns", b"k", vec![0; 8], None).is_err());
    }

    struct FailingBackend {
        inner: Arc<dyn StateBackend>,
        fail_next: Mutex<bool>,
    }

    impl StateBackend for FailingBackend {
        fn format_version(&self) -> u32 {
            self.inner.format_version()
        }
        fn get(&self, namespace: &str, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
            self.inner.get(namespace, key)
        }
        fn put_with_ttl(
            &self,
            namespace: &str,
            key: &[u8],
            value: &[u8],
            ttl_ms: Option<u64>,
            now_ms: u64,
        ) -> Result<(), Error> {
            if *self.fail_next.lock().unwrap() {
                return Err(Error::Process("injected put failure".into()));
            }
            self.inner
                .put_with_ttl(namespace, key, value, ttl_ms, now_ms)
        }
        fn update_i64(&self, namespace: &str, key: &[u8], delta: i64) -> Result<i64, Error> {
            self.inner.update_i64(namespace, key, delta)
        }
        fn delete(&self, namespace: &str, key: &[u8]) -> Result<bool, Error> {
            self.inner.delete(namespace, key)
        }
        fn purge_expired(&self, now_ms: u64) -> Result<u64, Error> {
            self.inner.purge_expired(now_ms)
        }
        fn scan(&self, namespace: &str) -> Result<Vec<crate::state::StateEntry>, Error> {
            self.inner.scan(namespace)
        }
        fn snapshot_at(&self, now_ms: u64) -> Result<crate::state::StateSnapshot, Error> {
            self.inner.snapshot_at(now_ms)
        }
        fn restore(&self, snapshot: &crate::state::StateSnapshot) -> Result<(), Error> {
            self.inner.restore(snapshot)
        }
        fn metrics(&self) -> Result<crate::state::StateMetrics, Error> {
            self.inner.metrics()
        }
        fn close(&self) -> Result<(), Error> {
            self.inner.close()
        }
    }

    #[test]
    fn failed_apply_compensates_and_stays_staged() {
        let inner = backend();
        let failing = Arc::new(FailingBackend {
            inner: inner.clone(),
            fail_next: Mutex::new(true),
        });
        let journal = StateJournal::new(failing.clone() as Arc<dyn StateBackend>);
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"a", b"1".to_vec(), None).unwrap();
        journal.put(txn, "ns", b"b", b"2".to_vec(), None).unwrap();
        assert!(journal.commit(txn).is_err());
        // Nothing from the failed transaction reached the backend.
        assert!(inner.get("ns", b"a").unwrap().is_none());
        assert!(inner.get("ns", b"b").unwrap().is_none());
        // The transaction stays staged: a retry after the transient failure
        // applies it exactly once.
        *failing.fail_next.lock().unwrap() = false;
        journal.commit(txn).unwrap();
        assert_eq!(inner.get("ns", b"a").unwrap(), Some(b"1".to_vec()));
        assert_eq!(inner.get("ns", b"b").unwrap(), Some(b"2".to_vec()));
    }

    struct RecordingAck {
        acked: Mutex<bool>,
        fail: std::sync::atomic::AtomicBool,
    }

    #[async_trait]
    impl Ack for RecordingAck {
        async fn ack(&self) -> Result<(), Error> {
            if self.fail.load(std::sync::atomic::Ordering::Acquire) {
                return Err(Error::Process("downstream ack failed".into()));
            }
            *self.acked.lock().unwrap() = true;
            Ok(())
        }
    }

    struct UndoOrderSpy {
        journal: Arc<StateJournal>,
        called: std::sync::atomic::AtomicBool,
        state_at_source_undo: Mutex<Option<Option<Vec<u8>>>>,
    }

    #[async_trait]
    impl Ack for UndoOrderSpy {
        async fn ack(&self) -> Result<(), Error> {
            Ok(())
        }

        async fn undo(&self) -> Result<(), Error> {
            self.called
                .store(true, std::sync::atomic::Ordering::Release);
            *self.state_at_source_undo.lock().unwrap() =
                Some(self.journal.backend().get("ns", b"k").unwrap());
            Ok(())
        }
    }

    #[tokio::test]
    async fn undo_compensates_state_before_rewinding_the_source_cursor() {
        let journal = Arc::new(StateJournal::new(backend()));
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"1".to_vec(), None).unwrap();
        journal.apply(txn).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );
        let spy = Arc::new(UndoOrderSpy {
            journal: journal.clone(),
            called: std::sync::atomic::AtomicBool::new(false),
            state_at_source_undo: Mutex::new(None),
        });
        let ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(
            journal.clone(),
            txn,
            spy.clone() as Arc<dyn Ack>,
        ));
        ack.undo().await.unwrap();
        assert!(
            spy.called.load(std::sync::atomic::Ordering::Acquire),
            "the source cursor rewind must still run after state compensation"
        );
        let seen = spy.state_at_source_undo.lock().unwrap().take();
        assert_eq!(
            seen,
            Some(None),
            "the journal state must already be compensated when the source cursor is rewound"
        );
    }

    #[tokio::test]
    async fn commit_on_ack_applies_before_the_wrapped_ack() {
        let journal = Arc::new(StateJournal::new(backend()));
        let inner = Arc::new(RecordingAck {
            acked: Mutex::new(false),
            fail: std::sync::atomic::AtomicBool::new(false),
        });
        let txn = journal.begin().unwrap();
        journal.update_i64(txn, "ns", b"k", 1, None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(
            journal.clone(),
            txn,
            inner.clone() as Arc<dyn Ack>,
        ));
        ack.ack().await.unwrap();
        assert!(*inner.acked.lock().unwrap());
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(journal.pending_transactions(), 0);
    }

    #[tokio::test]
    async fn commit_on_ack_wrapped_failure_undoes_the_apply() {
        // Output succeeded but the source-side commit failed: the applied
        // state must be compensated so the at-least-once replay of the same
        // record applies the mutation exactly once.
        let journal = Arc::new(StateJournal::new(backend()));
        let inner = Arc::new(RecordingAck {
            acked: Mutex::new(false),
            fail: std::sync::atomic::AtomicBool::new(true),
        });
        let txn = journal.begin().unwrap();
        journal.update_i64(txn, "ns", b"k", 1, None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(
            journal.clone(),
            txn,
            inner.clone() as Arc<dyn Ack>,
        ));
        assert!(ack.ack().await.is_err());
        assert_eq!(journal.pending_transactions(), 1);
        assert!(journal.backend().get("ns", b"k").unwrap().is_none());
        // The fan-out/ack retry reuses the same CommitOnAck and therefore the
        // same staged transaction. It must apply the mutation once, rather
        // than observing a removed transaction and acknowledging the source
        // without restoring state.
        inner
            .fail
            .store(false, std::sync::atomic::Ordering::Release);
        ack.ack().await.unwrap();
        assert_eq!(journal.pending_transactions(), 0);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );
    }

    #[tokio::test]
    async fn commit_group_on_ack_rolls_back_all_transactions_and_retries() {
        let journal = Arc::new(StateJournal::new(backend()));
        let inner = Arc::new(RecordingAck {
            acked: Mutex::new(false),
            fail: std::sync::atomic::AtomicBool::new(true),
        });
        let first = journal.begin().unwrap();
        journal.update_i64(first, "ns", b"first", 1, None).unwrap();
        let second = journal.begin().unwrap();
        journal
            .update_i64(second, "ns", b"second", 2, None)
            .unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![first, second],
            inner.clone() as Arc<dyn Ack>,
        ));

        // A source-side failure must undo every applied window transaction,
        // rather than leaving a partially finalized aggregate behind.
        assert!(ack.ack().await.is_err());
        assert!(journal.backend().get("ns", b"first").unwrap().is_none());
        assert!(journal.backend().get("ns", b"second").unwrap().is_none());
        assert_eq!(journal.pending_transactions(), 2);

        // Retrying the same composite re-stages/applies both transactions and
        // completes them exactly once after the wrapped source ack succeeds.
        inner
            .fail
            .store(false, std::sync::atomic::Ordering::Release);
        ack.ack().await.unwrap();
        assert_eq!(
            journal.backend().get("ns", b"first").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            journal.backend().get("ns", b"second").unwrap(),
            Some(b"2".to_vec())
        );
        assert_eq!(journal.pending_transactions(), 0);
    }

    #[tokio::test]
    async fn completed_state_can_be_compensated_and_retried() {
        let journal = Arc::new(StateJournal::new(backend()));
        let inner = Arc::new(RecordingAck {
            acked: Mutex::new(false),
            fail: std::sync::atomic::AtomicBool::new(false),
        });
        let txn = journal.begin().unwrap();
        journal.update_i64(txn, "ns", b"k", 1, None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(
            journal.clone(),
            txn,
            inner.clone() as Arc<dyn Ack>,
        ));

        ack.ack().await.unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );

        // A sibling acknowledgement failure may compensate a state child
        // after its transaction has already completed. The next retry must
        // re-stage the mutation, not merely re-ack the source.
        ack.undo().await.unwrap();
        assert!(journal.backend().get("ns", b"k").unwrap().is_none());
        assert_eq!(journal.pending_transactions(), 1);

        ack.ack().await.unwrap();
        assert_eq!(journal.pending_transactions(), 0);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );
    }

    #[tokio::test]
    async fn nested_same_journal_ack_does_not_deadlock() {
        let journal = Arc::new(StateJournal::new(backend()));
        let source = Arc::new(RecordingAck {
            acked: Mutex::new(false),
            fail: std::sync::atomic::AtomicBool::new(false),
        });
        let window_txn = journal.begin().unwrap();
        journal
            .update_i64(window_txn, "window", b"k", 1, None)
            .unwrap();
        let processor_txn = journal.begin().unwrap();
        journal
            .update_i64(processor_txn, "processor", b"k", 1, None)
            .unwrap();
        let processor_ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(
            journal.clone(),
            processor_txn,
            source.clone() as Arc<dyn Ack>,
        ));
        let group: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![window_txn],
            processor_ack,
        ));

        tokio::time::timeout(std::time::Duration::from_secs(1), group.ack())
            .await
            .expect("nested journal acknowledgements must not deadlock")
            .unwrap();
        assert_eq!(
            journal.backend().get("window", b"k").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(
            journal.backend().get("processor", b"k").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(journal.pending_transactions(), 0);
    }

    fn memory_journal() -> Arc<StateJournal> {
        Arc::new(StateJournal::new(Arc::new(
            crate::state::InMemoryStateBackend::new(1).unwrap(),
        )))
    }

    fn counter_ack(journal: &Arc<StateJournal>, ns: &str, inner: Arc<dyn Ack>) -> Arc<dyn Ack> {
        let txn = journal.begin().unwrap();
        journal.update_i64(txn, ns, b"k", 1, None).unwrap();
        Arc::new(CommitOnAck::new(journal.clone(), txn, inner))
    }

    fn nested_fanout(
        outer: &Arc<StateJournal>,
        inner: &Arc<StateJournal>,
        source: Arc<dyn Ack>,
        fail_last: bool,
        concurrent: bool,
    ) -> Arc<dyn Ack> {
        use crate::executor::commit::{AckTracker, TrackingAck};
        let window_txn = outer.begin().unwrap();
        outer
            .update_i64(window_txn, "window", b"k", 1, None)
            .unwrap();
        let processor = counter_ack(inner, "processor", source);
        let tracked = TrackingAck::new(Arc::new(AckTracker::new()), processor);
        let mut children = crate::input::fanout_ack(tracked, 2);
        if fail_last {
            children.push(Arc::new(FailingJournalSource));
        }
        let composite: Arc<dyn Ack> = if concurrent {
            Arc::new(crate::input::ConcurrentAck(children))
        } else {
            Arc::new(crate::input::VecAck(children))
        };
        Arc::new(CommitGroupOnAck::new(
            outer.clone(),
            vec![window_txn],
            composite,
        ))
    }

    struct FailingJournalSource;

    #[async_trait]
    impl Ack for FailingJournalSource {
        async fn ack(&self) -> Result<(), Error> {
            Err(Error::Process("injected source failure".into()))
        }
    }

    async fn bounded<F: Future>(future: F) -> F::Output {
        tokio::time::timeout(std::time::Duration::from_secs(1), future)
            .await
            .expect("nested journal compensation must not deadlock")
    }

    #[tokio::test]
    async fn nested_fanout_journal_undo_reopens_same_and_different_journal() {
        for same_journal in [true, false] {
            let outer = memory_journal();
            let inner = if same_journal {
                outer.clone()
            } else {
                memory_journal()
            };
            let group = nested_fanout(
                &outer,
                &inner,
                Arc::new(crate::input::NoopAck),
                false,
                false,
            );
            bounded(group.ack()).await.unwrap();
            bounded(group.undo()).await.unwrap();
            assert!(outer.backend().get("window", b"k").unwrap().is_none());
            assert!(inner.backend().get("processor", b"k").unwrap().is_none());
            bounded(group.ack()).await.unwrap();
            assert_eq!(
                outer.backend().get("window", b"k").unwrap(),
                Some(b"1".to_vec())
            );
            assert_eq!(
                inner.backend().get("processor", b"k").unwrap(),
                Some(b"1".to_vec())
            );
            assert_eq!(outer.pending_transactions(), 0);
            assert_eq!(inner.pending_transactions(), 0);
        }
    }

    #[tokio::test]
    async fn nested_fanout_journal_abort_before_ack_discards_both_transactions() {
        let journal = memory_journal();
        let group = nested_fanout(
            &journal,
            &journal,
            Arc::new(crate::input::NoopAck),
            false,
            false,
        );
        assert_eq!(journal.pending_transactions(), 2);
        bounded(group.abort()).await.unwrap();
        assert_eq!(journal.pending_transactions(), 0);
        assert!(journal.backend().get("window", b"k").unwrap().is_none());
        assert!(journal.backend().get("processor", b"k").unwrap().is_none());
    }

    #[tokio::test]
    async fn nested_fanout_journal_ack_failure_compensates_under_held_scope() {
        for concurrent in [false, true] {
            let journal = memory_journal();
            let group = nested_fanout(
                &journal,
                &journal,
                Arc::new(crate::input::NoopAck),
                true,
                concurrent,
            );
            assert!(bounded(group.ack()).await.is_err());
            assert!(journal.backend().get("window", b"k").unwrap().is_none());
            assert!(journal.backend().get("processor", b"k").unwrap().is_none());
        }
    }

    #[derive(Default)]
    struct GatedJournalSource {
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    #[async_trait]
    impl Ack for GatedJournalSource {
        async fn ack(&self) -> Result<(), Error> {
            Ok(())
        }
        async fn undo(&self) -> Result<(), Error> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(())
        }
    }

    #[tokio::test]
    async fn cancelled_nested_fanout_journal_abort_retains_scope_and_finishes_cleanup() {
        let journal = memory_journal();
        let source = Arc::new(GatedJournalSource::default());
        let group = nested_fanout(&journal, &journal, source.clone(), false, false);
        let waiter = tokio::spawn({
            let group = group.clone();
            async move { group.abort().await }
        });
        bounded(source.entered.notified()).await;
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());

        // A different journal is independent. A new acknowledgement sharing
        // this journal, however, cannot enter while detached abort is active.
        let unrelated = memory_journal();
        bounded(counter_ack(&unrelated, "independent", Arc::new(crate::input::NoopAck)).ack())
            .await
            .unwrap();
        let competing = counter_ack(&journal, "competing", Arc::new(crate::input::NoopAck));
        let mut ack = competing.ack();
        let pending = futures::poll!(ack.as_mut());
        assert!(pending.is_pending());
        source.release.notify_one();
        bounded(ack).await.unwrap();
        assert_eq!(
            journal.pending_transactions(),
            0,
            "outer abort cleanup survived cancellation"
        );
        assert!(journal.backend().get("window", b"k").unwrap().is_none());
        assert!(journal.backend().get("processor", b"k").unwrap().is_none());
        assert_eq!(
            journal.backend().get("competing", b"k").unwrap(),
            Some(b"1".to_vec())
        );
    }

    #[test]
    fn undo_preserves_ttl_metadata() {
        let backend = Arc::new(crate::state::InMemoryStateBackend::new(1).unwrap());
        let backend_dyn: Arc<dyn StateBackend> = backend.clone();
        let now = crate::state::now_ms();
        backend_dyn
            .put_with_ttl("ns", b"k", b"old", Some(60_000), now)
            .unwrap();
        let before = backend_dyn.get_entry("ns", b"k").unwrap().unwrap();

        let journal = StateJournal::new(backend_dyn.clone());
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"new".to_vec(), None).unwrap();
        journal.apply(txn).unwrap();
        journal.undo(txn).unwrap();

        let after = backend_dyn.get_entry("ns", b"k").unwrap().unwrap();
        assert_eq!(after.value, before.value);
        assert_eq!(after.expires_at_ms, before.expires_at_ms);
    }

    #[test]
    fn older_undo_does_not_restore_over_a_later_commit() {
        let journal = StateJournal::new(backend());
        journal.backend().put("ns", b"k", b"0").unwrap();

        let first = journal.begin().unwrap();
        journal.update_i64(first, "ns", b"k", 1, None).unwrap();
        journal.apply(first).unwrap();

        let second = journal.begin().unwrap();
        journal.update_i64(second, "ns", b"k", 1, None).unwrap();
        journal.apply(second).unwrap();
        journal.complete(second);

        // The first transaction's compensation must not erase the second
        // transaction's already committed increment.
        journal.undo(first).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"2".to_vec())
        );
    }

    /// The failure-injecting backend delegates every other surface to the
    /// real backend; pin each delegation so the wrapper stays honest.
    #[test]
    fn failing_backend_delegates_every_surface() {
        let inner = backend();
        let failing = FailingBackend {
            inner: inner.clone(),
            fail_next: Mutex::new(false),
        };
        assert_eq!(failing.format_version(), inner.format_version());
        failing.put_with_ttl("ns", b"k", b"1", None, 0).unwrap();
        assert_eq!(failing.get("ns", b"k").unwrap(), Some(b"1".to_vec()));
        assert_eq!(failing.update_i64("ns", b"k", 1).unwrap(), 2);
        assert!(failing.delete("ns", b"k").unwrap());
        failing.put_with_ttl("ns", b"k", b"3", None, 0).unwrap();
        assert_eq!(failing.purge_expired(0).unwrap(), 0);
        assert_eq!(failing.scan("ns").unwrap().len(), 1);
        let snapshot = failing.snapshot_at(0).unwrap();
        failing.restore(&snapshot).unwrap();
        let metrics = failing.metrics().unwrap();
        assert!(metrics.keys >= 1);
        failing.close().unwrap();
    }

    /// The undo spy's forward acknowledgement is exercised whenever the
    /// wrapped delivery is acknowledged rather than compensated.
    #[tokio::test]
    async fn undo_order_spy_acknowledges_normally() {
        let journal = Arc::new(StateJournal::new(backend()));
        let spy = Arc::new(UndoOrderSpy {
            journal: journal.clone(),
            called: std::sync::atomic::AtomicBool::new(false),
            state_at_source_undo: Mutex::new(None),
        });
        spy.ack().await.unwrap();
        assert!(!spy.called.load(std::sync::atomic::Ordering::Acquire));
    }
}

#[cfg(test)]
mod coverage_tests {
    use super::*;
    use crate::executor::commit::{AckTracker, TrackingAck};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn backend() -> Arc<dyn StateBackend> {
        let dir = tempfile::tempdir().unwrap();
        let backend: Arc<dyn StateBackend> =
            Arc::new(crate::state::RedbStateBackend::open(dir.path(), 1).unwrap());
        std::mem::forget(dir);
        backend
    }

    /// Backend wrapper with independently switchable failure injection for
    /// `put_with_ttl` (fails after N successful puts) and `restore_entry`.
    struct FlakyBackend {
        inner: Arc<dyn StateBackend>,
        fail_restore: AtomicBool,
        successful_puts: AtomicUsize,
        fail_put_after: AtomicUsize,
    }

    impl FlakyBackend {
        fn new(inner: Arc<dyn StateBackend>) -> Self {
            Self {
                inner,
                fail_restore: AtomicBool::new(false),
                successful_puts: AtomicUsize::new(0),
                fail_put_after: AtomicUsize::new(usize::MAX),
            }
        }
    }

    impl StateBackend for FlakyBackend {
        fn format_version(&self) -> u32 {
            self.inner.format_version()
        }
        fn get(&self, namespace: &str, key: &[u8]) -> Result<Option<Vec<u8>>, Error> {
            self.inner.get(namespace, key)
        }
        fn put_with_ttl(
            &self,
            namespace: &str,
            key: &[u8],
            value: &[u8],
            ttl_ms: Option<u64>,
            now_ms: u64,
        ) -> Result<(), Error> {
            let puts = self.successful_puts.fetch_add(1, Ordering::SeqCst) + 1;
            if puts > self.fail_put_after.load(Ordering::SeqCst) {
                return Err(Error::Process("injected put failure".into()));
            }
            self.inner
                .put_with_ttl(namespace, key, value, ttl_ms, now_ms)
        }
        fn update_i64(&self, namespace: &str, key: &[u8], delta: i64) -> Result<i64, Error> {
            self.inner.update_i64(namespace, key, delta)
        }
        fn delete(&self, namespace: &str, key: &[u8]) -> Result<bool, Error> {
            self.inner.delete(namespace, key)
        }
        fn purge_expired(&self, now_ms: u64) -> Result<u64, Error> {
            self.inner.purge_expired(now_ms)
        }
        fn scan(&self, namespace: &str) -> Result<Vec<crate::state::StateEntry>, Error> {
            self.inner.scan(namespace)
        }
        fn snapshot_at(&self, now_ms: u64) -> Result<crate::state::StateSnapshot, Error> {
            self.inner.snapshot_at(now_ms)
        }
        fn restore(&self, snapshot: &crate::state::StateSnapshot) -> Result<(), Error> {
            self.inner.restore(snapshot)
        }
        fn metrics(&self) -> Result<crate::state::StateMetrics, Error> {
            self.inner.metrics()
        }
        fn close(&self) -> Result<(), Error> {
            self.inner.close()
        }
        fn restore_entry(
            &self,
            namespace: &str,
            key: &[u8],
            entry: Option<&crate::state::StateEntry>,
        ) -> Result<(), Error> {
            if self.fail_restore.load(Ordering::SeqCst) {
                return Err(Error::Process("injected restore failure".into()));
            }
            self.inner.restore_entry(namespace, key, entry)
        }
    }

    /// Plain acknowledgement recording every settlement kind.
    struct RecordingAck {
        acked: AtomicBool,
        undone: AtomicBool,
        aborted: AtomicBool,
        held: AtomicBool,
        released: AtomicBool,
        fail: AtomicBool,
    }

    impl RecordingAck {
        fn succeeding() -> Arc<Self> {
            Arc::new(Self {
                acked: AtomicBool::new(false),
                undone: AtomicBool::new(false),
                aborted: AtomicBool::new(false),
                held: AtomicBool::new(false),
                released: AtomicBool::new(false),
                fail: AtomicBool::new(false),
            })
        }
        fn failing() -> Arc<Self> {
            Arc::new(Self {
                acked: AtomicBool::new(false),
                undone: AtomicBool::new(false),
                aborted: AtomicBool::new(false),
                held: AtomicBool::new(false),
                released: AtomicBool::new(false),
                fail: AtomicBool::new(true),
            })
        }
    }

    #[async_trait]
    impl Ack for RecordingAck {
        async fn ack(&self) -> Result<(), Error> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(Error::Process("downstream ack failed".into()));
            }
            self.acked.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn undo(&self) -> Result<(), Error> {
            self.undone.store(true, Ordering::SeqCst);
            Ok(())
        }
        async fn abort(&self) -> Result<(), Error> {
            self.aborted.store(true, Ordering::SeqCst);
            Ok(())
        }
        fn mark_held(&self) {
            self.held.store(true, Ordering::SeqCst);
        }
        fn release_held(&self) {
            self.released.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn flaky_backend_delegates_every_surface() {
        let flaky = FlakyBackend::new(backend());
        flaky.put_with_ttl("ns", b"k", b"1", None, 0).unwrap();
        assert_eq!(flaky.format_version(), 1);
        assert_eq!(flaky.get("ns", b"k").unwrap(), Some(b"1".to_vec()));
        assert!(flaky.get_entry("ns", b"k").unwrap().is_some());
        assert_eq!(flaky.update_i64("ns", b"k", 1).unwrap(), 2);
        assert!(flaky.delete("ns", b"k").unwrap());
        flaky.put_with_ttl("ns", b"k", b"3", None, 0).unwrap();
        assert_eq!(flaky.purge_expired(0).unwrap(), 0);
        assert_eq!(flaky.scan("ns").unwrap().len(), 1);
        let snapshot = flaky.snapshot_at(0).unwrap();
        flaky.restore(&snapshot).unwrap();
        assert!(flaky.metrics().unwrap().keys >= 1);
        flaky.close().unwrap();
    }

    #[test]
    fn undo_snapshot_surfaces_a_failing_restoration() {
        let flaky = Arc::new(FlakyBackend::new(backend()));
        let journal = StateJournal::new(flaky.clone() as Arc<dyn StateBackend>);
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        journal.apply(txn).unwrap();
        let rollback = journal.capture_applied(txn).unwrap();
        journal.complete(txn);

        flaky.fail_restore.store(true, Ordering::SeqCst);
        let error = journal.undo_snapshot(&rollback).unwrap_err().to_string();
        assert!(error.contains("injected restore failure"), "{error}");
    }

    #[test]
    fn overlay_applies_staged_puts_and_deletes() {
        let journal = StateJournal::new(backend());
        journal.backend().put("ns", b"replaced", b"old").unwrap();
        journal.backend().put("ns", b"gone", b"x").unwrap();
        let txn = journal.begin().unwrap();
        journal
            .put(txn, "ns", b"replaced", b"new".to_vec(), None)
            .unwrap();
        journal.delete(txn, "ns", b"gone").unwrap();
        // Reads see the staged put and the staged delete, while the backend
        // still holds the committed values.
        assert_eq!(
            journal.get("ns", b"replaced").unwrap(),
            Some(b"new".to_vec())
        );
        assert!(journal.get("ns", b"gone").unwrap().is_none());
        assert_eq!(
            journal.backend().get("ns", b"replaced").unwrap(),
            Some(b"old".to_vec())
        );
        assert_eq!(
            journal.backend().get("ns", b"gone").unwrap(),
            Some(b"x".to_vec())
        );
    }

    #[test]
    fn capture_applied_ignores_staged_transactions() {
        let journal = StateJournal::new(backend());
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        assert!(journal.capture_applied(txn).is_none());
    }

    #[test]
    fn undo_snapshot_skipped_by_ownership_blocks_the_retry() {
        let journal = StateJournal::new(backend());
        let a = journal.begin().unwrap();
        journal.update_i64(a, "ns", b"k", 1, None).unwrap();
        journal.apply(a).unwrap();
        let b = journal.begin().unwrap();
        journal.update_i64(b, "ns", b"k", 1, None).unwrap();
        journal.commit(b).unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"2".to_vec())
        );

        let rollback = journal.capture_applied(a).expect("applied transaction");
        journal.complete(a);
        // A sibling failure compensates the already-completed transaction:
        // the restore is skipped because B's commit owns the key, so the
        // skipped increment must not be replayed by a retried apply.
        journal.undo_snapshot(&rollback).unwrap();
        journal.restage_snapshot(&rollback).unwrap();
        journal.apply(a).unwrap();
        journal.complete(a);
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"2".to_vec()),
            "the retried increment must not double-count"
        );
        assert_eq!(journal.pending_transactions(), 0);
    }

    #[test]
    fn restage_snapshot_is_idempotent_while_registered() {
        let journal = StateJournal::new(backend());
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        journal.apply(txn).unwrap();
        let rollback = journal.capture_applied(txn).unwrap();
        journal.complete(txn);
        journal.restage_snapshot(&rollback).unwrap();
        // A second restage of a still-registered transaction is a no-op.
        journal.restage_snapshot(&rollback).unwrap();
        assert_eq!(journal.pending_transactions(), 1);
    }

    #[test]
    fn restage_snapshot_enforces_the_pending_and_byte_bounds() {
        // Pending-transaction bound: one staged sibling blocks the restage.
        let journal = StateJournal::with_limits(
            backend(),
            JournalLimits {
                max_pending_transactions: 1,
                max_staged_bytes: 1024,
            },
        );
        let a = journal.begin().unwrap();
        journal.put(a, "ns", b"k", b"v".to_vec(), None).unwrap();
        journal.apply(a).unwrap();
        let rollback = journal.capture_applied(a).unwrap();
        journal.complete(a);
        let b = journal.begin().unwrap();
        journal.put(b, "ns", b"j", b"w".to_vec(), None).unwrap();
        let error = journal.restage_snapshot(&rollback).unwrap_err().to_string();
        assert!(error.contains("pending bound"), "{error}");

        // Staged-byte bound: restaging would exceed the byte budget.
        let journal = StateJournal::with_limits(
            backend(),
            JournalLimits {
                max_pending_transactions: 4_096,
                max_staged_bytes: 16,
            },
        );
        let a = journal.begin().unwrap();
        journal.put(a, "ns", b"k", vec![0; 8], None).unwrap();
        journal.apply(a).unwrap();
        let rollback = journal.capture_applied(a).unwrap();
        journal.complete(a);
        let b = journal.begin().unwrap();
        journal.put(b, "ns", b"j", vec![0; 8], None).unwrap();
        let error = journal.restage_snapshot(&rollback).unwrap_err().to_string();
        assert!(error.contains("staging bound"), "{error}");
    }

    #[test]
    fn put_compact_validates_staging_state_and_bounds() {
        // Compaction replaces the previous snapshot for the same key.
        let journal = StateJournal::new(backend());
        let txn = journal.begin().unwrap();
        journal
            .put_compact(txn, "ns", b"k", b"x".to_vec(), None)
            .unwrap();
        journal
            .put_compact(txn, "ns", b"k", b"yy".to_vec(), None)
            .unwrap();
        assert_eq!(journal.get("ns", b"k").unwrap(), Some(b"yy".to_vec()));
        assert_eq!(
            journal.staged_bytes(),
            3,
            "only the latest snapshot stays staged (key + value)"
        );

        // A completed transaction can no longer be compacted.
        journal.commit(txn).unwrap();
        let error = journal
            .put_compact(txn, "ns", b"k", b"z".to_vec(), None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("no longer staged"), "{error}");

        // The staging-byte bound still applies to compaction.
        let journal = StateJournal::with_limits(
            backend(),
            JournalLimits {
                max_pending_transactions: 4_096,
                max_staged_bytes: 8,
            },
        );
        let txn = journal.begin().unwrap();
        journal
            .put_compact(txn, "ns", b"k", vec![0; 7], None)
            .unwrap();
        let error = journal
            .put_compact(txn, "ns", b"k", vec![0; 9], None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("staging bound"), "{error}");
    }

    #[test]
    fn update_i64_rejects_non_numeric_backend_state() {
        let journal = StateJournal::new(backend());
        journal.backend().put("ns", b"k", b"not-a-number").unwrap();
        let txn = journal.begin().unwrap();
        assert!(journal.update_i64(txn, "ns", b"k", 1, None).is_err());
    }

    #[test]
    fn staging_rejects_finalized_transactions() {
        let journal = StateJournal::new(backend());
        let txn = journal.begin().unwrap();
        journal.commit(txn).unwrap();
        let error = journal
            .put(txn, "ns", b"k", b"v".to_vec(), None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("no longer staged"), "{error}");
        assert!(journal.delete(txn, "ns", b"k").is_err());
    }

    #[test]
    fn stale_delete_with_a_failing_rollback_reports_both_errors() {
        let inner = backend();
        let flaky = Arc::new(FlakyBackend::new(inner.clone()));
        let journal = StateJournal::new(flaky.clone() as Arc<dyn StateBackend>);
        // A stages a put (still on time) and a delete whose key a later
        // transaction commits first, making the delete stale.
        let a = journal.begin().unwrap();
        journal.put(a, "ns", b"owned", b"v".to_vec(), None).unwrap();
        journal.delete(a, "ns", b"contested").unwrap();
        let b = journal.begin().unwrap();
        journal
            .put(b, "ns", b"contested", b"fresh".to_vec(), None)
            .unwrap();
        journal.commit(b).unwrap();

        flaky.fail_restore.store(true, Ordering::SeqCst);
        // The stale delete refuses the apply and rolls the applied put back;
        // the rollback itself fails, which must surface as a combined error.
        let error = journal.apply(a).unwrap_err().to_string();
        assert!(
            error.contains("refused a stale mutation") && error.contains("rollback also failed"),
            "{error}"
        );
        assert_eq!(
            inner.get("ns", b"contested").unwrap(),
            Some(b"fresh".to_vec()),
            "the newer commit survives"
        );
    }

    #[test]
    fn failed_apply_with_a_failing_rollback_reports_both_errors() {
        let inner = backend();
        let flaky = Arc::new(FlakyBackend::new(inner));
        flaky.fail_put_after.store(1, Ordering::SeqCst);
        flaky.fail_restore.store(true, Ordering::SeqCst);
        let journal = StateJournal::new(flaky as Arc<dyn StateBackend>);
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"a", b"1".to_vec(), None).unwrap();
        journal.put(txn, "ns", b"b", b"2".to_vec(), None).unwrap();
        let error = journal.commit(txn).unwrap_err().to_string();
        assert!(
            error.contains("apply failed") && error.contains("rollback also failed"),
            "{error}"
        );
        // A retried apply must not re-execute the increment/put that is still
        // in the backend while the compensating restore is incomplete.
        let retry = journal.commit(txn).unwrap_err().to_string();
        assert!(
            retry.contains("already failed to compensate"),
            "retry must be refused after a failed compensation: {retry}"
        );
    }

    #[tokio::test]
    async fn group_ack_undoes_the_applied_prefix_when_a_later_transaction_fails() {
        let inner = backend();
        let flaky = Arc::new(FlakyBackend::new(inner.clone()));
        flaky.fail_put_after.store(1, Ordering::SeqCst);
        let journal = Arc::new(StateJournal::new(flaky as Arc<dyn StateBackend>));
        let first = journal.begin().unwrap();
        journal
            .put(first, "ns", b"first", b"1".to_vec(), None)
            .unwrap();
        let second = journal.begin().unwrap();
        journal
            .put(second, "ns", b"second", b"2".to_vec(), None)
            .unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![first, second],
            RecordingAck::succeeding(),
        ));
        let error = ack.ack().await.unwrap_err().to_string();
        assert!(error.contains("injected put failure"), "{error}");
        // The applied prefix was compensated and both transactions returned
        // to the staged state.
        assert!(inner.get("ns", b"first").unwrap().is_none());
        assert!(inner.get("ns", b"second").unwrap().is_none());
        assert_eq!(journal.pending_transactions(), 2);
    }

    #[tokio::test]
    async fn group_ack_source_failure_with_a_failing_undo_reports_both_errors() {
        let flaky = Arc::new(FlakyBackend::new(backend()));
        flaky.fail_restore.store(true, Ordering::SeqCst);
        let journal = Arc::new(StateJournal::new(flaky as Arc<dyn StateBackend>));
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![txn],
            RecordingAck::failing(),
        ));
        let error = ack.ack().await.unwrap_err().to_string();
        assert!(
            error.contains("source acknowledgement failed")
                && error.contains("state rollback also failed"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn group_ack_retry_after_success_keeps_the_previous_rollback_token() {
        let journal = Arc::new(StateJournal::new(backend()));
        let txn = journal.begin().unwrap();
        journal.update_i64(txn, "ns", b"k", 1, None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![txn],
            RecordingAck::succeeding(),
        ));
        ack.ack().await.unwrap();
        // A retried composite acknowledgement must remain idempotent and
        // must not discard the retained rollback token.
        ack.ack().await.unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"1".to_vec())
        );
        assert_eq!(journal.pending_transactions(), 0);
    }

    #[tokio::test]
    async fn group_undo_surfaces_registered_and_completed_state_errors() {
        // (a) A registered transaction whose undo fails surfaces the error
        // without rewinding the source cursor.
        let flaky = Arc::new(FlakyBackend::new(backend()));
        flaky.fail_restore.store(true, Ordering::SeqCst);
        let journal = Arc::new(StateJournal::new(flaky as Arc<dyn StateBackend>));
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        journal.apply(txn).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![txn],
            RecordingAck::succeeding(),
        ));
        let error = ack.undo().await.unwrap_err().to_string();
        assert!(error.contains("injected restore failure"), "{error}");

        // (b) A completed transaction's snapshot undo succeeds and restages
        // the transaction for a retry.
        let journal = Arc::new(StateJournal::new(backend()));
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![txn],
            RecordingAck::succeeding(),
        ));
        ack.ack().await.unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"v".to_vec())
        );
        ack.undo().await.unwrap();
        assert!(
            journal.backend().get("ns", b"k").unwrap().is_none(),
            "the completed snapshot is compensated"
        );
        assert_eq!(journal.pending_transactions(), 1);
    }

    #[tokio::test]
    async fn group_undo_surfaces_a_failing_completed_snapshot_restoration() {
        let flaky = Arc::new(FlakyBackend::new(backend()));
        let journal = Arc::new(StateJournal::new(flaky.clone() as Arc<dyn StateBackend>));
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![txn],
            RecordingAck::succeeding(),
        ));
        ack.ack().await.unwrap();
        // The completed transaction's snapshot undo fails: the error must
        // surface without rewinding the source cursor.
        flaky.fail_restore.store(true, Ordering::SeqCst);
        let error = ack.undo().await.unwrap_err().to_string();
        assert!(error.contains("injected restore failure"), "{error}");
    }

    #[tokio::test]
    async fn group_undo_surfaces_a_restage_bound_failure() {
        let journal = Arc::new(StateJournal::with_limits(
            backend(),
            JournalLimits {
                max_pending_transactions: 1,
                max_staged_bytes: 1024,
            },
        ));
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![txn],
            RecordingAck::succeeding(),
        ));
        ack.ack().await.unwrap();
        // A staged sibling exhausts the pending bound, so the undo's
        // restage of the completed transaction fails and surfaces.
        let sibling = journal.begin().unwrap();
        journal
            .put(sibling, "ns", b"j", b"w".to_vec(), None)
            .unwrap();
        let error = ack.undo().await.unwrap_err().to_string();
        assert!(error.contains("pending bound"), "{error}");
    }

    #[tokio::test]
    async fn group_abort_settles_staged_and_completed_transactions() {
        let journal = Arc::new(StateJournal::new(backend()));
        // Staged: the transaction is discarded without ever applying.
        let staged = journal.begin().unwrap();
        journal
            .put(staged, "ns", b"staged", b"1".to_vec(), None)
            .unwrap();
        let inner = RecordingAck::succeeding();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![staged],
            inner.clone(),
        ));
        ack.abort().await.unwrap();
        assert!(inner.aborted.load(Ordering::SeqCst));
        assert_eq!(journal.pending_transactions(), 0);
        assert!(journal.backend().get("ns", b"staged").unwrap().is_none());

        // Completed: the retained rollback snapshot is compensated.
        let completed = journal.begin().unwrap();
        journal
            .put(completed, "ns", b"done", b"2".to_vec(), None)
            .unwrap();
        let inner = RecordingAck::succeeding();
        let ack: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![completed],
            inner.clone(),
        ));
        ack.ack().await.unwrap();
        assert_eq!(
            journal.backend().get("ns", b"done").unwrap(),
            Some(b"2".to_vec())
        );
        ack.abort().await.unwrap();
        assert!(journal.backend().get("ns", b"done").unwrap().is_none());
    }

    #[tokio::test]
    async fn commit_on_ack_failure_with_a_failing_undo_reports_both_errors() {
        let flaky = Arc::new(FlakyBackend::new(backend()));
        flaky.fail_restore.store(true, Ordering::SeqCst);
        let journal = Arc::new(StateJournal::new(flaky as Arc<dyn StateBackend>));
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        journal.apply(txn).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(
            journal.clone(),
            txn,
            RecordingAck::failing(),
        ));
        let error = ack.ack().await.unwrap_err().to_string();
        assert!(
            error.contains("source acknowledgement failed")
                && error.contains("state rollback also failed"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn held_and_release_hooks_delegate_to_the_wrapped_acknowledgement() {
        let journal = Arc::new(StateJournal::new(backend()));
        let single_inner = RecordingAck::succeeding();
        let txn = journal.begin().unwrap();
        let single: Arc<dyn Ack> =
            Arc::new(CommitOnAck::new(journal.clone(), txn, single_inner.clone()));
        single.mark_held();
        single.release_held();
        assert!(single_inner.held.load(Ordering::SeqCst));
        assert!(single_inner.released.load(Ordering::SeqCst));

        let group_inner = RecordingAck::succeeding();
        let group_txn = journal.begin().unwrap();
        let group: Arc<dyn Ack> = Arc::new(CommitGroupOnAck::new(
            journal.clone(),
            vec![group_txn],
            group_inner.clone(),
        ));
        group.mark_held();
        group.release_held();
        assert!(group_inner.held.load(Ordering::SeqCst));
        assert!(group_inner.released.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn commit_on_ack_undo_after_abort_is_a_noop() {
        let journal = Arc::new(StateJournal::new(backend()));
        let inner = RecordingAck::succeeding();
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(journal.clone(), txn, inner.clone()));
        ack.abort().await.unwrap();
        // Neither registered nor carrying a completed rollback: a no-op undo
        // that still rewinds the wrapped acknowledgement.
        ack.undo().await.unwrap();
        assert!(inner.undone.load(Ordering::SeqCst));

        // Tracker level — the exact regression trigger of fix-ack-stall-modes:
        // a `TrackingAck` around this `CommitOnAck`, the error path aborts
        // the delivery, and the buffering operator's compensation chain
        // (held release / ConcurrentAck / CommitGroupOnAck undo chain) calls
        // undo one step late. Before the terminal guard that late undo
        // swapped `completed` back to false and decremented the tracker
        // count, re-adding a terminally settled delivery to the barrier
        // blocking count — every later checkpoint round then waited (and
        // timed out) on a delivery that would never settle, while data kept
        // flowing. The journal-level assertions above alone missed this.
        let tracker = Arc::new(AckTracker::new());
        let tracked_inner = RecordingAck::succeeding();
        let tracked_txn = journal.begin().unwrap();
        journal
            .put(tracked_txn, "ns", b"k2", b"v".to_vec(), None)
            .unwrap();
        let tracked: Arc<dyn Ack> = TrackingAck::new(
            tracker.clone(),
            Arc::new(CommitOnAck::new(
                journal.clone(),
                tracked_txn,
                tracked_inner.clone(),
            )),
        );
        assert_eq!(tracker.blocking(), 1);
        tracked.abort().await.unwrap();
        assert_eq!(tracker.blocking(), 0);
        assert!(tracked_inner.aborted.load(Ordering::SeqCst));
        tracked.undo().await.unwrap();
        assert_eq!(
            tracker.blocking(),
            0,
            "a late undo after abort must not resurrect the barrier blocking count"
        );
    }

    #[tokio::test]
    async fn commit_on_ack_abort_compensates_a_completed_transaction() {
        let journal = Arc::new(StateJournal::new(backend()));
        let inner = RecordingAck::succeeding();
        let txn = journal.begin().unwrap();
        journal.put(txn, "ns", b"k", b"v".to_vec(), None).unwrap();
        let ack: Arc<dyn Ack> = Arc::new(CommitOnAck::new(journal.clone(), txn, inner.clone()));
        ack.ack().await.unwrap();
        assert_eq!(
            journal.backend().get("ns", b"k").unwrap(),
            Some(b"v".to_vec())
        );
        ack.abort().await.unwrap();
        assert!(inner.aborted.load(Ordering::SeqCst));
        assert!(
            journal.backend().get("ns", b"k").unwrap().is_none(),
            "the retained rollback snapshot compensates the completed state"
        );
        assert_eq!(journal.pending_transactions(), 0);
    }
}
