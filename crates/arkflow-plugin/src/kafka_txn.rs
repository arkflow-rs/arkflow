//! Process-level bridge for Kafka L3 exactly-once: the input side publishes
//! its live consumer-group metadata (and suppresses its own broker offset
//! stores) while the transactional output commits source offsets inside its
//! producer transaction via `send_offsets_to_transaction`.
//!
//! The registry is keyed by consumer group id: the output declares
//! `offset_commit_group` naming the input whose offsets ride its
//! transactions. Entries are weak so a dropped input's group metadata does
//! not leak.
//!
//! Each entry also carries the input's [`CommitFrontier`] — the SAME
//! instance its `KafkaAck::ack` advances — so the output can clamp its
//! transactional offset commits to the contiguous acknowledged frontier
//! (never skipping records still in flight elsewhere in the graph). An
//! exclusive, verified local edge can instead include the current delivery:
//! its source proof must match this registry and the oldest unsettled range.
//!
//! Pairing is validated fail-closed at startup: every group declared by an
//! input with `transactional_offsets` must be claimed by at least one
//! output's `offset_commit_group`, otherwise the misconfiguration would
//! silently leave the group's broker offsets uncommitted (a crash then
//! restarts per `auto.offset.reset`, skipping everything under `latest`).
use arkflow_core::executor::commit::CommitFrontier;
use arkflow_core::Error;
use rdkafka::consumer::ConsumerGroupMetadata;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock, Weak};
use tokio::sync::RwLock;

pub(crate) type SharedMetadata = Arc<RwLock<Option<Arc<ConsumerGroupMetadata>>>>;
pub(crate) type WeakShared = Weak<RwLock<Option<Arc<ConsumerGroupMetadata>>>>;

#[derive(Clone)]
pub(crate) struct GroupRegistration {
    pub(crate) metadata: WeakShared,
    /// Subscribed topics of the input; the transactional offset commit maps
    /// batch partitions back to topics through this list. L3 supports
    /// single-topic inputs: a partition alone cannot name its topic in the
    /// batch metadata.
    pub(crate) topics: Vec<String>,
    /// The paired input's acknowledged-position frontier — the same instance
    /// its acks advance. The output clamps every transactional offset commit
    /// to `min(batch max next, frontier next)` per partition. Weak: the
    /// frontier dies with its input.
    pub(crate) frontier: Weak<CommitFrontier>,
}

fn registry() -> &'static std::sync::Mutex<BTreeMap<String, Vec<GroupRegistration>>> {
    static REGISTRY: OnceLock<std::sync::Mutex<BTreeMap<String, Vec<GroupRegistration>>>> =
        OnceLock::new();
    REGISTRY.get_or_init(|| std::sync::Mutex::new(BTreeMap::new()))
}

/// All live claims, including concurrent readers of the same registry
/// during a configuration rebuild. Dry builds leave only expired weak refs.
fn committers() -> &'static std::sync::Mutex<BTreeMap<String, Vec<std::sync::Weak<()>>>> {
    static COMMITTERS: OnceLock<std::sync::Mutex<BTreeMap<String, Vec<std::sync::Weak<()>>>>> =
        OnceLock::new();
    COMMITTERS.get_or_init(|| std::sync::Mutex::new(BTreeMap::new()))
}

/// Lazily install the pairing validator in the core's startup validation
/// hook. Done from the declaration paths (`register_group`,
/// `declare_offset_committer`) rather than plugin `init()` so every entry
/// point that can build an L3 component (engine, server, tests) wires the
/// validation before the first graph connect.
fn ensure_pairing_validator_registered() {
    static VALIDATOR: OnceLock<Arc<dyn Fn() -> Result<(), Error> + Send + Sync>> = OnceLock::new();
    let validator = VALIDATOR.get_or_init(|| Arc::new(validate_pairings));
    arkflow_core::executor::resource_guard::register_startup_validator(validator.clone());
}

/// Register (or re-register after a rebuild) the handle slot for one
/// consumer group. `frontier` must be the SAME instance the input's acks
/// advance (the output clamps against it). Returns the shared slot the
/// input keeps filling with its live group metadata.
pub(crate) fn register_group(
    group_id: &str,
    topics: Vec<String>,
    frontier: Arc<CommitFrontier>,
) -> SharedMetadata {
    ensure_pairing_validator_registered();
    // Keep all live registrations: replacing an existing input could
    // make two owners look like an exclusive source→sink pair.
    let mut registry = registry().lock().expect("kafka txn registry lock");
    let inputs = registry.entry(group_id.to_owned()).or_default();
    inputs.retain(|input| input.frontier.strong_count() > 0);
    if !inputs.is_empty() {
        tracing::warn!(
            group = group_id,
            "multiple Kafka inputs registered for one consumer group"
        );
    }
    let slot = Arc::new(RwLock::new(None));
    inputs.push(GroupRegistration {
        metadata: Arc::downgrade(&slot),
        topics,
        frontier: Arc::downgrade(&frontier),
    });
    slot
}

/// Look up the live group metadata for a consumer group, if its input is
/// still running in this process.
pub(crate) async fn group_metadata(group_id: &str) -> Option<Arc<ConsumerGroupMetadata>> {
    let weak = registry()
        .lock()
        .expect("kafka txn registry lock")
        .get(group_id)?
        .last()?
        .metadata
        .clone();
    // Weak upgrade: a dropped input's registration dies with it — the
    // output then fails closed with the explicit "no live input" error
    // instead of committing against a dead consumer's group metadata.
    let shared = weak.upgrade()?;
    let metadata = shared.read().await.clone();
    metadata
}

/// The live frontier of a consumer group's paired input, if the input is
/// still running in this process. The transactional output snapshots the
/// contiguous acknowledged positions from this instance before every
/// offset-carrying commit.
pub(crate) fn group_frontier(group_id: &str) -> Option<Arc<CommitFrontier>> {
    let weak = registry()
        .lock()
        .expect("kafka txn registry lock")
        .get(group_id)?
        .last()?
        .frontier
        .clone();
    weak.upgrade()
}

/// The single subscribed topic of a group, when the input declares exactly
/// one. Transactional offset commits route partitions through it.
pub(crate) fn single_topic(group_id: &str) -> Option<String> {
    let registration = registry()
        .lock()
        .expect("kafka txn registry lock")
        .get(group_id)?
        .last()
        .cloned()?;
    match registration.topics.as_slice() {
        [topic] => Some(topic.clone()),
        _ => None,
    }
}

/// Declare that a Kafka output commits the source offsets of `group_id`
/// inside its producer transactions (`offset_commit_group`). The claim is
/// WEAK: the output instance owns `claim` for its whole lifetime, so a
/// removed/dropped output stops satisfying the pairing validation at the
/// next check instead of pinning the group for the rest of the process —
/// the previous strong set let a once-built-and-dropped output keep an
/// unpaired input permanently silent about its missing committer.
/// Validation runs at graph connect, where the graph still holds every
/// output instance, so live configurations never see a false negative.
pub(crate) fn declare_offset_committer(group_id: &str, claim: &Arc<()>) {
    ensure_pairing_validator_registered();
    // EVERY live claim is retained: two outputs configured with the same
    // group must not overwrite each other — dropping the newer one would
    // otherwise un-pair a group whose older output is still running.
    committers()
        .lock()
        .expect("kafka txn committers lock")
        .entry(group_id.to_owned())
        .or_default()
        .push(Arc::downgrade(claim));
}

/// The direct path can include an as-yet unacknowledged delivery only
/// for its actual unique live reader and writer. A *shared* pair uses
/// the legacy clamp; a missing or foreign owner must never be mistaken
/// for a shared pair. Dry builds do not count.
pub(crate) fn is_exclusive_pair(
    group: &str,
    frontier: &Arc<CommitFrontier>,
    claim: &Arc<()>,
) -> Result<bool, Error> {
    // None = not an owner, Some(false) = owner but not exclusive.
    fn exclusive<T>(mut live: impl Iterator<Item = Arc<T>>, owner: &Arc<T>) -> Option<bool> {
        let index = live.position(|item| Arc::ptr_eq(&item, owner))?;
        Some(index == 0 && live.next().is_none())
    }

    let inputs = registry().lock().expect("kafka txn registry lock");
    let outputs = committers().lock().expect("kafka txn committers lock");
    let readers = inputs
        .get(group)
        .into_iter()
        .flatten()
        .filter(|entry| entry.metadata.strong_count() > 0)
        .filter_map(|entry| entry.frontier.upgrade());
    let writers = outputs
        .get(group)
        .into_iter()
        .flatten()
        .filter_map(Weak::upgrade);
    match (exclusive(readers, frontier), exclusive(writers, claim)) {
        (Some(reader), Some(writer)) => Ok(reader && writer),
        _ => Err(Error::Process(format!(
            "Kafka group '{group}' does not own the direct delivery pair"
        ))),
    }
}

/// Live committer groups: claims whose owning output instance is gone
/// (dry builds, removed configs) are pruned before the decision.
fn live_committers() -> BTreeSet<String> {
    let mut committers = committers().lock().expect("kafka txn committers lock");
    committers.retain(|_, claims| {
        claims.retain(|claim| claim.strong_count() > 0);
        !claims.is_empty()
    });
    committers.keys().cloned().collect()
}

/// Startup pairing validation (fail-closed): every consumer group declared
/// by a Kafka input with `transactional_offsets: true` must be claimed by
/// at least one Kafka output's `offset_commit_group`. An unpaired input
/// suppresses its own `store_offset` from the first ack, so its group
/// offsets would never be committed by anyone — a crash then restarts the
/// group purely per `auto.offset.reset` (with `latest`: everything produced
/// during the outage is skipped). The error names the group and both
/// configuration keys so the operator can fix either side.
pub(crate) fn validate_pairings() -> Result<(), Error> {
    // Prune registrations whose input is gone before deciding: a dropped
    // input (config dry build, rejected job, deleted stream) leaves its
    // Weak frontier dead, and an immortal key would fail every later
    // `connect` in this process — including unrelated jobs' — until
    // restart. Liveness of an L3 input is exactly "its frontier still has
    // a strong reference" (the input's acks advance that instance).
    let groups = {
        let mut registry = registry().lock().expect("kafka txn registry lock");
        registry.retain(|_, inputs| {
            inputs.retain(|input| input.frontier.strong_count() > 0);
            !inputs.is_empty()
        });
        registry.keys().cloned().collect::<Vec<_>>()
    };
    if groups.is_empty() {
        return Ok(());
    }
    let committers = live_committers();
    let unpaired: Vec<String> = groups
        .into_iter()
        .filter(|group| !committers.contains(group))
        .collect();
    if unpaired.is_empty() {
        return Ok(());
    }
    // Report every unpaired group at once: the error names each group and
    // both configuration keys so the operator can fix either side.
    Err(Error::Config(format!(
        "Kafka input(s) declare `transactional_offsets: true` for consumer group(s) [{}], \
         but no Kafka output in this process declares the matching \
         `offset_commit_group`; those groups' broker offsets would never be \
         committed (a crash restarts per auto.offset.reset and can skip records). \
         Pair each input with a transactional Kafka output setting \
         `offset_commit_group: <consumer_group>`, or remove \
         `transactional_offsets` from the input. Distributed deployments pin \
         the pair onto one node; reaching this error there means the task map \
         bypassed affinity validation.",
        unpaired.join(", ")
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::checkpoint::SourcePosition;

    fn unique_group(prefix: &str) -> String {
        format!("{prefix}-{}", std::process::id())
    }

    #[test]
    fn direct_pair_requires_the_actual_exclusive_reader_and_writer() {
        let group = unique_group("ktx-direct");
        let frontier = Arc::new(CommitFrontier::new());
        let slot = register_group(&group, vec!["orders".into()], frontier.clone());
        let claim = Arc::new(());
        declare_offset_committer(&group, &claim);
        let valid = || is_exclusive_pair(&group, &frontier, &claim);
        assert!(valid().unwrap());
        assert!(is_exclusive_pair(&group, &frontier, &Arc::new(())).is_err());
        assert!(is_exclusive_pair(&group, &Arc::new(CommitFrontier::new()), &claim).is_err());
        let writer = Arc::new(());
        declare_offset_committer(&group, &writer);
        assert!(!valid().unwrap());
        assert!(!is_exclusive_pair(&group, &frontier, &writer).unwrap());
        drop(writer);
        assert!(valid().unwrap());
        let reader = Arc::new(CommitFrontier::new());
        let other = register_group(&group, vec!["orders".into()], reader.clone());
        assert!(!valid().unwrap());
        assert!(!is_exclusive_pair(&group, &reader, &claim).unwrap());
        drop(other);
        assert!(valid().unwrap());
        drop(slot);
        assert!(valid().is_err());
    }

    /// Registering a group exposes its frontier through the registry, and
    /// the exposed instance is the one that was registered (same Arc).
    #[tokio::test]
    async fn registry_exposes_the_registered_frontier_instance() {
        let group = unique_group("ktx-frontier");
        let frontier = Arc::new(CommitFrontier::new());
        let slot = register_group(&group, vec!["orders".into()], frontier.clone());
        let exposed = group_frontier(&group).expect("frontier registered");
        assert!(
            Arc::ptr_eq(&frontier, &exposed),
            "the registry must expose the same frontier instance the input's acks advance"
        );
        // The metadata slot is the one the input fills.
        *slot.write().await = None;
        assert!(group_metadata(&group).await.is_none());

        // A frontier snapshot reflects live acknowledgements made through
        // the input's own instance.
        exposed.acknowledge(&SourcePosition {
            topic: Some("orders".into()),
            partition: 2,
            offset: 7,
        });
        let positions = exposed.contiguous_positions();
        assert_eq!(positions.len(), 1);
        assert_eq!(positions[0].offset, 7);
    }

    /// A dropped input's registration dies with it: the frontier upgrade
    /// fails (the output's write-time check then fails closed).
    #[test]
    fn frontier_registration_dies_with_the_input() {
        let group = unique_group("ktx-dead");
        let frontier = Arc::new(CommitFrontier::new());
        let _slot = register_group(&group, vec!["orders".into()], frontier.clone());
        drop(frontier);
        assert!(
            group_frontier(&group).is_none(),
            "a dropped input's frontier must not stay reachable"
        );
    }

    /// Pairing validation: an unpaired `transactional_offsets` group fails
    /// with an error naming the group and both configuration keys; a
    /// declared `offset_commit_group` claim removes it from the reported
    /// set. (The registry is process-global and other tests register their
    /// own groups, so the accept side asserts the claim rather than a
    /// blanket Ok. The frontier must stay alive here — validation prunes
    /// registrations whose input is gone.)
    #[test]
    fn pairing_validation_rejects_unclaimed_groups() {
        let group = unique_group("ktx-unpaired");
        let frontier = Arc::new(CommitFrontier::new());
        let _keep_alive = frontier.clone();
        let _slot = register_group(&group, vec!["orders".into()], frontier);
        let err = validate_pairings().expect_err("an unpaired group must fail validation");
        let message = err.to_string();
        assert!(matches!(err, Error::Config(_)), "got: {err:?}");
        assert!(message.contains(&group), "names the group: {message}");
        assert!(
            message.contains("transactional_offsets"),
            "names the input key: {message}"
        );
        assert!(
            message.contains("offset_commit_group"),
            "names the output key: {message}"
        );
        // The distributed hint: under split placement the pair is pinned by
        // affinity, so reaching this error there means the task map bypassed
        // affinity validation (spec: L3 配对 SHALL 声明放置亲和).
        assert!(
            message.contains("affinity validation"),
            "explains the distributed-deployment meaning: {message}"
        );

        let claim = Arc::new(());
        declare_offset_committer(&group, &claim);
        match validate_pairings() {
            Ok(()) => {}
            Err(e) => assert!(
                !e.to_string().contains(&group),
                "the claim must remove the group from the reported set: {e}"
            ),
        }
    }

    /// A committer claim is WEAK: dropping the output instance must stop it
    /// from satisfying validation (the previous strong set pinned the group
    /// for the process lifetime, so a removed output left its paired input
    /// silently skipping offset storage).
    #[test]
    fn dropped_output_claim_no_longer_satisfies_pairing() {
        let group = unique_group("ktx-weak-claim");
        let frontier = Arc::new(CommitFrontier::new());
        let _slot = register_group(&group, vec!["orders".into()], frontier.clone());
        {
            let claim = Arc::new(());
            declare_offset_committer(&group, &claim);
            match validate_pairings() {
                Ok(()) => {}
                Err(e) => assert!(
                    !e.to_string().contains(&group),
                    "a live output claim satisfies the pairing: {e}"
                ),
            }
        }
        // The output instance is gone: the claim must no longer count.
        let err = validate_pairings().expect_err("a dropped claim must fail validation");
        assert!(
            err.to_string().contains(&group),
            "the unpaired group is reported again: {err}"
        );
        drop(frontier);
    }

    /// Two outputs may declare the same consumer group (a temporary/dry
    /// output next to the real one). Each claim is retained separately:
    /// dropping the newer claim must not un-pair a group whose older claim
    /// is still alive.
    #[test]
    fn multiple_live_claims_keep_the_group_paired() {
        let group = unique_group("ktx-multi-claim");
        let frontier = Arc::new(CommitFrontier::new());
        let _slot = register_group(&group, vec!["orders".into()], frontier.clone());
        let older = Arc::new(());
        declare_offset_committer(&group, &older);
        {
            let newer = Arc::new(());
            declare_offset_committer(&group, &newer);
        }
        // The newer claim is gone; the older claim still pairs the group.
        match validate_pairings() {
            Ok(()) => {}
            Err(e) => assert!(
                !e.to_string().contains(&group),
                "the older live claim keeps the group paired: {e}"
            ),
        }
        drop(older);
        let err = validate_pairings().expect_err("no live claim must fail validation");
        assert!(err.to_string().contains(&group), "{err}");
        drop(frontier);
    }

    /// CR follow-up: a dead registration (its input dropped without any
    /// output ever claiming the group) must be pruned by validation instead
    /// of poisoning every later `connect` in this process with the
    /// "unpaired" error.
    #[test]
    fn pairing_validation_prunes_dead_registrations() {
        let group = unique_group("ktx-dead-unclaimed");
        let frontier = Arc::new(CommitFrontier::new());
        let _slot = register_group(&group, vec!["orders".into()], frontier.clone());
        // Live registration: reachable through the registry.
        assert!(group_frontier(&group).is_some());

        // Drop the input's frontier — nothing strong references it anymore,
        // but the registry key survives until validation prunes it.
        drop(frontier);
        drop(_slot);

        // The dead, unclaimed key must NOT fail validation...
        validate_pairings()
            .unwrap_or_else(|e| assert!(!e.to_string().contains(&group), "dead key poisoned: {e}"));
        // ...and it must actually be gone from the registry.
        assert!(
            group_frontier(&group).is_none(),
            "validation must prune the dead registration"
        );
    }
}
