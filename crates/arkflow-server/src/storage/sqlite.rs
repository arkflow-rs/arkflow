//! SQLite backend for the Hub control-plane store.
//!
//! Bodies moved verbatim from the former `storage.rs` monolith; the
//! `StorageBackend` delegation below is a mechanical async shim so the FIFO
//! actor can drive either backend through one contract.
use super::*;
use async_trait::async_trait;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct SqliteBackend {
    /// Depth of open write-fence transactions (0 = autocommit). While a
    /// fence holds an ambient `BEGIN IMMEDIATE` open on the connection,
    /// `immediate_transaction` nests via SAVEPOINT instead of BEGIN. Shared
    /// across clones like the connection itself.
    fence_depth: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    connection: Arc<Mutex<Connection>>,
}

fn config_approval_from_row(row: &Row<'_>) -> rusqlite::Result<ConfigApprovalRequest> {
    let targets_json: String = row.get(2)?;
    let targets = serde_json::from_str(&targets_json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(2, rusqlite::types::Type::Text, Box::new(error))
    })?;
    let raw_status: String = row.get(5)?;
    let status = ConfigApprovalStatus::parse(&raw_status).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            5,
            rusqlite::types::Type::Text,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("unknown approval status: {raw_status}"),
            )),
        )
    })?;
    Ok(ConfigApprovalRequest {
        request_id: row.get(0)?,
        config_version_id: row.get(1)?,
        targets,
        batch_size: row.get(3)?,
        requester_id: row.get(4)?,
        status,
        approver_id: row.get(6)?,
        decided_at_ms: row.get(7)?,
        rollout_id: row.get(8)?,
        correlation_id: row.get(9)?,
        expires_at_ms: row.get(10)?,
        created_at_ms: row.get(11)?,
        updated_at_ms: row.get(12)?,
        failure_note: row.get(13)?,
    })
}

fn job_upgrade_from_row(row: &Row<'_>) -> rusqlite::Result<JobUpgradeRecord> {
    Ok(JobUpgradeRecord {
        upgrade_id: row.get(0)?,
        job_id: row.get(1)?,
        from_version: row.get(2)?,
        to_version: row.get(3)?,
        phase: row.get(4)?,
        savepoint_id: row.get(5)?,
        target_spec_json: row.get(6)?,
        phase_deadline_at_ms: row.get(7)?,
        savepoint_retries: row.get(8)?,
        verify_timeout_ms: row.get(9)?,
        actor: row.get(10)?,
        correlation_id: row.get(11)?,
        last_error: row.get(12)?,
        paused_from: row.get(13)?,
        created_at_ms: row.get(14)?,
        updated_at_ms: row.get(15)?,
    })
}

fn row_to_job(row: &Row<'_>) -> rusqlite::Result<JobRecord> {
    let node_ids_json: String = row.get(7)?;
    let node_ids = serde_json::from_str(&node_ids_json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(7, rusqlite::types::Type::Text, Box::new(error))
    })?;
    Ok(JobRecord {
        job_id: row.get(0)?,
        version: row.get(1)?,
        spec_json: row.get(2)?,
        desired_state: row.get(3)?,
        observed_state: row.get(4)?,
        convergence: row.get(5)?,
        generation: row.get(6)?,
        node_ids,
        checkpoint_id: row.get(8)?,
        last_error: row.get(9)?,
        updated_at_ms: row.get(10)?,
        pause_phase: row.get(11)?,
        pause_artifact_id: row.get(12)?,
        pause_prev_checkpoint_id: row.get(13)?,
        pause_retry_count: row.get(14)?,
        paused_at_ms: row.get(15)?,
        paused_by: row.get(16)?,
    })
}

fn row_to_user(row: &Row<'_>) -> rusqlite::Result<UserRecord> {
    Ok(UserRecord {
        user_id: row.get(0)?,
        display_name: row.get(1)?,
        role: row.get(2)?,
        scopes_json: row.get(3)?,
        disabled: row.get::<_, i64>(4)? != 0,
        oidc_subject: row.get(5)?,
        tokens_valid_after_ms: row.get(6)?,
        created_at_ms: row.get(7)?,
        updated_at_ms: row.get(8)?,
    })
}

fn row_to_credential(row: &Row<'_>) -> rusqlite::Result<CredentialRecord> {
    Ok(CredentialRecord {
        credential_id: row.get(0)?,
        user_id: row.get(1)?,
        secret_hash: row.get(2)?,
        label: row.get(3)?,
        created_at_ms: row.get(4)?,
        expires_at_ms: row.get(5)?,
        last_used_at_ms: row.get(6)?,
        revoked_at_ms: row.get(7)?,
    })
}

fn row_to_node_credential(row: &Row<'_>) -> rusqlite::Result<NodeCredentialRecord> {
    Ok(NodeCredentialRecord {
        credential_id: row.get(0)?,
        node_id: row.get(1)?,
        secret_hash: row.get(2)?,
        label: row.get(3)?,
        created_at_ms: row.get(4)?,
        expires_at_ms: row.get(5)?,
        last_used_at_ms: row.get(6)?,
        revoked_at_ms: row.get(7)?,
    })
}

fn row_to_job_edge_secret(row: &Row<'_>) -> rusqlite::Result<JobEdgeSecretRecord> {
    Ok(JobEdgeSecretRecord {
        job_id: row.get(0)?,
        generation: row.get(1)?,
        src_node: row.get(2)?,
        dst_node: row.get(3)?,
        secret_hex: row.get(4)?,
    })
}

fn row_to_session(row: &Row<'_>) -> rusqlite::Result<SessionRecord> {
    Ok(SessionRecord {
        session_hash: row.get(0)?,
        user_id: row.get(1)?,
        principal_json: row.get(2)?,
        created_at_ms: row.get(3)?,
        expires_at_ms: row.get(4)?,
        revoked_at_ms: row.get(5)?,
    })
}

impl SqliteBackend {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        let connection = Connection::open(path)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "synchronous", "NORMAL")?;
        connection.pragma_update(None, "foreign_keys", "ON")?;
        connection.busy_timeout(std::time::Duration::from_secs(5))?;
        let store = Self {
            fence_depth: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            connection: Arc::new(Mutex::new(connection)),
        };
        store.migrate()?;
        Ok(store)
    }

    pub fn in_memory() -> Result<Self, StorageError> {
        Self::open(":memory:")
    }

    pub fn with_connection<T>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, rusqlite::Error>,
    ) -> Result<T, StorageError> {
        let connection = self.connection.lock().map_err(|_| StorageError::Poisoned)?;
        Ok(operation(&connection)?)
    }

    /// Execute one short state transition under SQLite's single-writer lock.
    /// Callers must not perform network or other awaitable work in `operation`.
    pub fn immediate_transaction<T>(
        &self,
        operation: impl FnOnce(&Connection) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let mut connection = self.connection.lock().map_err(|_| StorageError::Poisoned)?;
        if self.fence_depth.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            // A write fence holds an ambient BEGIN IMMEDIATE open on this
            // connection: nest as a SAVEPOINT so the mutation commits with
            // the fence (and its takeover serialization). Both arms pass a
            // Connection-deref'd handle; the bodies only use that surface.
            let savepoint = connection.savepoint()?;
            let result = operation(&savepoint)?;
            savepoint.commit()?;
            return Ok(result);
        }
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let result = operation(&transaction)?;
        transaction.commit()?;
        Ok(result)
    }

    /// Open the write fence for `claimed_epoch`: take SQLite's write lock
    /// (BEGIN IMMEDIATE — a competing process's lease takeover blocks
    /// here), verify the claim inside it, and hold the transaction open
    /// across the fenced mutation.
    pub fn begin_write_fence(&self, claimed_epoch: u64) -> Result<WriteFence, StorageError> {
        let connection = self.connection.lock().map_err(|_| StorageError::Poisoned)?;
        connection.execute_batch("BEGIN IMMEDIATE")?;
        let epoch: Option<i64> = match connection
            .query_row("SELECT epoch FROM cp_hub_lease WHERE id = 1", [], |row| {
                row.get(0)
            })
            .optional()
        {
            Ok(epoch) => epoch,
            Err(error) => {
                // SQLite does not guarantee automatic rollback after an
                // error inside a transaction: roll back explicitly so the
                // shared connection does not strand the write lock with
                // `fence_depth` still reporting zero.
                let _ = connection.execute_batch("ROLLBACK");
                return Err(error.into());
            }
        };
        match epoch {
            None => {
                // No lease row (HA disabled at the row level): nothing to
                // fence against; release the write lock immediately and
                // report passthrough — no fence is held, no end pairs it.
                if let Err(error) = connection.execute_batch("ROLLBACK") {
                    let _ = connection.execute_batch("ROLLBACK");
                    return Err(error.into());
                }
                Ok(WriteFence::Passthrough)
            }
            Some(current) if (current.max(0) as u64) == claimed_epoch => {
                self.fence_depth
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(WriteFence::Held)
            }
            Some(current) => {
                if let Err(error) = connection.execute_batch("ROLLBACK") {
                    let _ = connection.execute_batch("ROLLBACK");
                    return Err(error.into());
                }
                Err(StorageError::StaleLeader {
                    claimed_epoch,
                    current_epoch: current.max(0) as u64,
                })
            }
        }
    }

    /// Commit the ambient fence transaction (releasing the write lock the
    /// mutation's takeover serialization depended on).
    pub fn end_write_fence(&self) -> Result<(), StorageError> {
        let connection = self.connection.lock().map_err(|_| StorageError::Poisoned)?;
        if self.fence_depth.load(std::sync::atomic::Ordering::SeqCst) != 1 {
            // Nested fence or an unpaired end: only the outermost commit.
            self.fence_depth
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            return Ok(());
        }
        // Decrement ONLY after a successful commit so `fence_depth` stays
        // consistent with the connection's transaction state. A failed
        // commit attempts an explicit rollback (again not automatic on
        // I/O errors); if that also fails, the depth stays > 0 and every
        // later use of this connection fails loudly instead of silently
        // running in the wrong transaction mode.
        match connection.execute_batch("COMMIT") {
            Ok(()) => {
                self.fence_depth
                    .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            }
            Err(error) => {
                let cleanup = connection.execute_batch("ROLLBACK");
                if cleanup.is_ok() {
                    self.fence_depth
                        .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                }
                Err(error.into())
            }
        }
    }

    /// Persist one desired-state mutation and its reconciliation wake-up as a
    /// single transaction. Dispatch is intentionally left to the reconciler.
    pub fn set_desired(&self, mutation: DesiredMutation) -> Result<IntentRecord, StorageError> {
        let now = now_ms();
        self.immediate_transaction(|transaction| {
            let intent_type = mutation.intent_type.as_deref().unwrap_or_else(|| {
                if mutation.action_id.is_some() {
                    "restart"
                } else {
                    "set_state"
                }
            });
            if let Some(idempotency_key) = mutation.idempotency_key.as_deref() {
                let existing: Option<(IntentRecord, Option<String>, Option<String>)> = transaction
                    .query_row(
                        "SELECT i.intent_id, i.node_id, i.stream_id, i.generation, i.state, i.desired_state, i.config_version_id, i.action_id, i.convergence_state, i.intent_type, i.payload_json, i.retry_count, i.next_retry_at_ms, i.last_failure_class, i.superseded_by_intent_id, i.created_at_ms, i.updated_at_ms, o.observed_generation, o.observed_state, (SELECT generation FROM cp_intents s WHERE s.intent_id = i.superseded_by_intent_id) FROM cp_intents i LEFT JOIN cp_stream_observed o ON o.node_id = i.node_id AND o.stream_id = i.stream_id WHERE i.node_id = ?1 AND i.stream_id = ?2 AND i.idempotency_key = ?3",
                        (&mutation.node_id, &mutation.stream_id, idempotency_key),
                        |row| {
                            Ok((
                                IntentRecord {
                                    intent_id: row.get(0)?,
                                    node_id: row.get(1)?,
                                    stream_id: row.get(2)?,
                                    generation: row.get(3)?,
                                    state: row.get(4)?,
                                    desired_state: row.get(5)?,
                                    config_version_id: row.get(6)?,
                                    action_id: row.get(7)?,
                                    convergence_state: row.get(8)?,
                                    retry_count: row.get(11)?,
                                    next_retry_at_ms: row.get(12)?,
                                    failure_class: row.get(13)?,
                                    superseded_by_intent_id: row.get(14)?,
                                    superseded_generation: row.get(19)?,
                                    created_at_ms: row.get(15)?,
                                    updated_at_ms: row.get(16)?,
                                    observed_generation: row.get(17)?,
                                    observed_state: row.get(18)?,
                                },
                                row.get(9)?,
                                row.get(10)?,
                            ))
                        },
                    )
                    .optional()?;
                if let Some((existing, stored_intent_type, payload_json)) = existing {
                    let requested_intent_type = Some(intent_type.to_owned());
                    if existing.desired_state != mutation.desired_state
                        || existing.config_version_id != mutation.config_version_id
                        || existing.action_id != mutation.action_id
                        || stored_intent_type != requested_intent_type
                        || payload_json != mutation.payload_json
                    {
                        return Err(StorageError::IdempotencyKeyReused);
                    }
                    return Ok(existing);
                }
            }
            let current: u64 = transaction
                .query_row(
                    "SELECT generation FROM cp_stream_desired WHERE node_id = ?1 AND stream_id = ?2",
                    (&mutation.node_id, &mutation.stream_id),
                    |row| row.get(0),
                )
                .optional()?
                .unwrap_or(0);
            if let Some(expected) = mutation.expected_generation {
                if expected != current {
                    return Err(StorageError::GenerationConflict { expected, current });
                }
            }
            let generation = current + 1;
            let intent_id = format!("intent-{generation}-{}", NEXT_ID.fetch_add(1, Ordering::Relaxed));
            transaction.execute(
                "INSERT INTO cp_stream_desired (node_id, stream_id, generation, desired_state, config_version_id, desired_action_id, updated_at_ms, updated_by, correlation_id) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) ON CONFLICT(node_id, stream_id) DO UPDATE SET generation = excluded.generation, desired_state = excluded.desired_state, config_version_id = excluded.config_version_id, desired_action_id = excluded.desired_action_id, updated_at_ms = excluded.updated_at_ms, updated_by = excluded.updated_by, correlation_id = excluded.correlation_id",
                rusqlite::params![
                    mutation.node_id,
                    mutation.stream_id,
                    generation,
                    mutation.desired_state,
                    mutation.config_version_id,
                    mutation.action_id,
                    now,
                    mutation.actor,
                    mutation.correlation_id,
                ],
            )?;
            if let (Some(config_version_id), Some(payload_json)) = (
                mutation.config_version_id.as_deref(),
                mutation.payload_json.as_deref(),
            ) {
                transaction.execute(
                    "INSERT OR IGNORE INTO cp_config_versions (config_version_id, content_digest, content_ref, format, created_at_ms, created_by, correlation_id) VALUES (?1, 'inline-json', ?2, 'json', ?3, ?4, ?5)",
                    rusqlite::params![
                        config_version_id,
                        payload_json,
                        now,
                        mutation.actor,
                        mutation.correlation_id,
                    ],
                )?;
            }
            transaction.execute(
                "INSERT INTO cp_intents (intent_id, node_id, stream_id, generation, intent_type, desired_state, config_version_id, action_id, payload_json, state, convergence_state, created_at_ms, updated_at_ms, actor, correlation_id, idempotency_key) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'accepted', 'pending', ?10, ?10, ?11, ?12, ?13)",
                rusqlite::params![
                    intent_id,
                    mutation.node_id,
                    mutation.stream_id,
                    generation,
                    intent_type,
                    mutation.desired_state,
                    mutation.config_version_id,
                    mutation.action_id,
                    mutation.payload_json,
                    now,
                    mutation.actor,
                    mutation.correlation_id,
                    mutation.idempotency_key,
                ],
            )?;
            transaction.execute(
                "UPDATE cp_intents SET state = 'superseded', convergence_state = 'pending', superseded_by_intent_id = ?1, updated_at_ms = ?2 WHERE node_id = ?3 AND stream_id = ?4 AND state IN ('accepted', 'converging', 'retrying') AND generation < ?5",
                (&intent_id, now, &mutation.node_id, &mutation.stream_id, generation),
            )?;
            let event_key = format!("reconcile:{intent_id}:{generation}");
            transaction.execute(
                "INSERT INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) VALUES (?1, 'reconcile_intent', ?2, ?3, ?4, ?5, ?5)",
                (&event_key, &mutation.node_id, &mutation.stream_id, &intent_id, now),
            )?;
            transaction.execute(
                "INSERT INTO cp_events (node_id, stream_id, intent_id, event_type, outcome, generation, correlation_id, occurred_at_ms) VALUES (?1, ?2, ?3, 'intent_created', 'accepted', ?4, ?5, ?6)",
                (&mutation.node_id, &mutation.stream_id, &intent_id, generation, &mutation.correlation_id, now),
            )?;
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, stream_id, correlation_id, outcome, occurred_at_ms) VALUES (?1, ?2, 'stream', ?3, ?4, ?5, ?6, 'accepted', ?7)",
                rusqlite::params![
                    mutation.actor,
                    intent_type,
                    format!("{}:{}", mutation.node_id, mutation.stream_id),
                    mutation.node_id,
                    mutation.stream_id,
                    mutation.correlation_id,
                    now,
                ],
            )?;
            Ok(IntentRecord {
                intent_id,
                node_id: mutation.node_id,
                stream_id: mutation.stream_id,
                generation,
                state: "accepted".into(),
                desired_state: mutation.desired_state,
                config_version_id: mutation.config_version_id,
                action_id: mutation.action_id,
                convergence_state: "pending".into(),
                retry_count: 0,
                next_retry_at_ms: None,
                failure_class: None,
                superseded_by_intent_id: None,
                superseded_generation: None,
                created_at_ms: now,
                updated_at_ms: now,
                observed_generation: None,
                observed_state: None,
            })
        })
    }

    pub fn upsert_node(&self, mutation: NodeMutation) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "INSERT INTO cp_nodes (node_id, role, protocol_version, node_version, state, capabilities_json, boot_id, last_report_seq, last_seen_at_ms, lease_expires_at_ms, maintenance_state, maintenance_updated_at_ms, created_at_ms, updated_at_ms) VALUES (?1, 'compute', 'v1', ?2, ?3, ?4, ?5, ?6, ?7, ?8, COALESCE(?9, 'active'), ?10, ?7, ?7) ON CONFLICT(node_id) DO UPDATE SET node_version = excluded.node_version, state = excluded.state, capabilities_json = excluded.capabilities_json, boot_id = excluded.boot_id, last_report_seq = excluded.last_report_seq, last_seen_at_ms = excluded.last_seen_at_ms, lease_expires_at_ms = excluded.lease_expires_at_ms, updated_at_ms = excluded.updated_at_ms",
                rusqlite::params![
                    mutation.node_id,
                    mutation.version,
                    mutation.state,
                    mutation.capabilities_json,
                    mutation.boot_id,
                    mutation.report_seq,
                    mutation.last_seen_at_ms,
                    mutation.lease_expires_at_ms,
                    mutation.maintenance_state,
                    mutation.maintenance_updated_at_ms,
                ],
            )?;
            Ok(())
        })
    }

    /// Reset every per-stream report cursor for a node. The Agent restarts
    /// `report_seq` from 1 on each session rebuild (register), so a cursor
    /// left at the previous session's high-water mark would silently drop
    /// every new report until the node caught up to it — blinding stream
    /// convergence, configuration rollout, and reconcile for the whole
    /// previous session's duration.
    pub fn reset_observed_cursors(&self, node_id: &str) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "UPDATE cp_stream_observed SET report_seq = 0 WHERE node_id = ?1",
                rusqlite::params![node_id],
            )?;
            Ok(())
        })
    }

    pub fn set_node_maintenance(
        &self,
        mutation: NodeMaintenanceMutation,
        now_ms: u64,
    ) -> Result<bool, StorageError> {
        let state = mutation.state.as_str();
        if !matches!(state, "active" | "draining" | "maintenance") {
            return Ok(false);
        }
        self.immediate_transaction(|transaction| {
            let previous: Option<String> = transaction
                .query_row(
                    "SELECT COALESCE(maintenance_state, 'active') FROM cp_nodes WHERE node_id = ?1",
                    [&mutation.node_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(previous) = previous else { return Ok(false) };
            if previous != state {
                transaction.execute(
                    "UPDATE cp_nodes SET maintenance_state = ?1, maintenance_updated_at_ms = ?2, updated_at_ms = ?2 WHERE node_id = ?3",
                    rusqlite::params![state, now_ms, mutation.node_id],
                )?;
                transaction.execute(
                    "INSERT INTO cp_events (node_id, event_type, outcome, message, correlation_id, actor, occurred_at_ms) VALUES (?1, 'node_maintenance_changed', 'succeeded', ?2, ?3, ?4, ?5)",
                    rusqlite::params![mutation.node_id, format!("{previous}->{state}"), mutation.correlation_id, mutation.actor, now_ms],
                )?;
                transaction.execute(
                    "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, correlation_id, outcome, message, occurred_at_ms) VALUES (?1, 'node.maintenance', 'node', ?2, ?2, ?3, 'accepted', ?4, ?5)",
                    rusqlite::params![mutation.actor, mutation.node_id, mutation.correlation_id, format!("{previous}->{state}"), now_ms],
                )?;
            }
            Ok(true)
        })
    }

    pub fn get_node_maintenance(&self, node_id: &str) -> Result<Option<String>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT COALESCE(maintenance_state, 'active') FROM cp_nodes WHERE node_id = ?1",
                    [node_id],
                    |row| row.get(0),
                )
                .optional()
        })
    }

    /// Full replacement of a node's label map, audited in the same
    /// transaction. Returns the previous labels for an existing node.
    pub fn replace_node_labels(
        &self,
        mutation: super::NodeLabelsMutation,
        now_ms: u64,
    ) -> Result<Option<std::collections::BTreeMap<String, String>>, StorageError> {
        let encoded = serde_json::to_string(&mutation.labels)
            .map_err(|error| StorageError::Encoding(format!("encode node labels: {error}")))?;
        self.immediate_transaction(|transaction| {
            let previous_json: Option<String> = transaction
                .query_row(
                    "SELECT labels_json FROM cp_nodes WHERE node_id = ?1",
                    [&mutation.node_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(previous_json) = previous_json else {
                return Ok(None);
            };
            let previous = super::decode_node_labels(&previous_json)?;
            let summary = format!("{}->{} labels", previous.len(), mutation.labels.len());
            transaction.execute(
                "UPDATE cp_nodes SET labels_json = ?2, updated_at_ms = ?3 WHERE node_id = ?1",
                rusqlite::params![mutation.node_id, encoded, now_ms],
            )?;
            transaction.execute(
                "INSERT INTO cp_events (node_id, event_type, outcome, message, correlation_id, actor, occurred_at_ms) VALUES (?1, 'node_labels_changed', 'succeeded', ?2, ?3, ?4, ?5)",
                rusqlite::params![mutation.node_id, summary, mutation.correlation_id, mutation.actor, now_ms],
            )?;
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, correlation_id, outcome, message, occurred_at_ms) VALUES (?1, 'node.labels', 'node', ?2, ?2, ?3, 'accepted', ?4, ?5)",
                rusqlite::params![mutation.actor, mutation.node_id, mutation.correlation_id, summary, now_ms],
            )?;
            Ok(Some(previous))
        })
    }

    pub fn list_node_labels(&self) -> Result<Vec<super::NodeLabels>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare("SELECT node_id, labels_json FROM cp_nodes")?;
            let rows = statement.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            rows.collect::<Result<Vec<_>, _>>()
        })?
        .into_iter()
        .map(|(node_id, json)| Ok((node_id, super::decode_node_labels(&json)?)))
        .collect()
    }

    pub fn get_node_labels(
        &self,
        node_id: &str,
    ) -> Result<Option<std::collections::BTreeMap<String, String>>, StorageError> {
        let json: Option<String> = self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT labels_json FROM cp_nodes WHERE node_id = ?1",
                    [node_id],
                    |row| row.get(0),
                )
                .optional()
        })?;
        json.map(|json| super::decode_node_labels(&json))
            .transpose()
    }

    /// Full replacement of the webhook subscription set, audited in the same
    /// transaction. Returns the ids that transitioned disabled→enabled,
    /// each already persisted as a `webhook.resumed` event.
    pub fn replace_webhooks(
        &self,
        mutation: super::WebhookSetMutation,
        now_ms: u64,
    ) -> Result<Vec<String>, StorageError> {
        self.immediate_transaction(|transaction| {
            let mut previous: std::collections::BTreeMap<String, bool> =
                std::collections::BTreeMap::new();
            {
                let mut statement =
                    transaction.prepare("SELECT webhook_id, enabled FROM cp_webhooks")?;
                let rows = statement.query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
                })?;
                for row in rows {
                    let (id, enabled) = row?;
                    previous.insert(id, enabled);
                }
            }
            transaction.execute("DELETE FROM cp_webhooks", [])?;
            for subscription in &mutation.subscriptions {
                let event_types = serde_json::to_string(&subscription.event_types)
                    .map_err(|error| StorageError::Encoding(format!("encode webhook event types: {error}")))?;
                transaction.execute(
                    "INSERT INTO cp_webhooks (webhook_id, url, event_types_json, enabled, secret, created_by, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    rusqlite::params![
                        subscription.id,
                        subscription.url,
                        event_types,
                        subscription.enabled,
                        subscription.secret,
                        subscription.created_by,
                        subscription.created_at_ms,
                    ],
                )?;
            }
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, correlation_id, outcome, message, occurred_at_ms) VALUES (?1, 'webhook.replace', 'webhook', NULL, NULL, ?2, 'accepted', ?3, ?4)",
                rusqlite::params![
                    mutation.actor,
                    mutation.correlation_id,
                    format!("{} webhooks", mutation.subscriptions.len()),
                    now_ms,
                ],
            )?;
            let resumed = mutation
                .subscriptions
                .iter()
                .filter(|subscription| {
                    subscription.enabled && previous.get(&subscription.id) == Some(&false)
                })
                .map(|subscription| subscription.id.clone())
                .collect::<Vec<_>>();
            for id in &resumed {
                transaction.execute(
                    "INSERT INTO cp_events (node_id, event_type, outcome, message, correlation_id, actor, occurred_at_ms) VALUES ('hub', 'webhook.resumed', 'succeeded', ?1, ?2, ?3, ?4)",
                    rusqlite::params![
                        format!("webhook {id} resumed"),
                        mutation.correlation_id,
                        mutation.actor,
                        now_ms,
                    ],
                )?;
            }
            Ok(resumed)
        })
    }

    pub fn list_webhooks(&self) -> Result<Vec<super::WebhookSubscription>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection
                .prepare("SELECT webhook_id, url, event_types_json, enabled, secret, created_by, created_at_ms FROM cp_webhooks ORDER BY webhook_id")?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, bool>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, i64>(6)? as u64,
                ))
            })?;
            rows.collect::<Result<Vec<_>, _>>()
        })?
        .into_iter()
        .map(|(id, url, event_types, enabled, secret, created_by, created_at_ms)| {
            Ok(super::WebhookSubscription {
                id,
                url,
                event_types: super::decode_webhook_event_types(&event_types)?,
                enabled,
                secret,
                created_by,
                created_at_ms,
            })
        })
        .collect()
    }

    /// Auto-pause after sustained delivery failure: flips `enabled` to
    /// false and persists a `webhook.paused` event plus a system-actor
    /// audit row in the same transaction. Returns whether the subscription
    /// transitioned (an already-paused or unknown id returns false).
    pub fn pause_webhook(
        &self,
        webhook_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<bool, StorageError> {
        self.immediate_transaction(|transaction| {
            let changed = transaction.execute(
                "UPDATE cp_webhooks SET enabled = 0 WHERE webhook_id = ?1 AND enabled = 1",
                [webhook_id],
            )?;
            if changed == 0 {
                return Ok(false);
            }
            transaction.execute(
                "INSERT INTO cp_events (node_id, event_type, outcome, message, correlation_id, actor, occurred_at_ms) VALUES ('hub', 'webhook.paused', 'failed', ?1, NULL, 'system', ?2)",
                rusqlite::params![format!("webhook {webhook_id} paused: {reason}"), now_ms],
            )?;
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, correlation_id, outcome, message, occurred_at_ms) VALUES ('system', 'webhook.pause', 'webhook', ?1, NULL, NULL, 'accepted', ?2, ?3)",
                rusqlite::params![webhook_id, reason, now_ms],
            )?;
            Ok(true)
        })
    }

    pub fn operational_aggregates(
        &self,
        now_ms: u64,
    ) -> Result<OperationalAggregates, StorageError> {
        self.with_connection(|connection| {
            let grouped = |sql: &str| -> Result<Vec<(String, u64)>, rusqlite::Error> {
                let mut statement = connection.prepare(sql)?;
                let rows = statement.query_map([], |row| Ok((row.get(0)?, row.get::<_, i64>(1)? as u64)))?;
                rows.collect()
            };
            let scalar = |sql: &str| -> Result<u64, rusqlite::Error> {
                connection.query_row(sql, [], |row| row.get::<_, i64>(0)).map(|v| v as u64)
            };
            let oldest: Option<i64> = connection.query_row(
                "SELECT MIN(created_at_ms) FROM cp_outbox WHERE processed_at_ms IS NULL", [], |row| row.get(0)
            ).optional()?.flatten();
            Ok(OperationalAggregates {
                node_states: grouped("SELECT state, COUNT(*) FROM cp_nodes GROUP BY state")?,
                maintenance_states: grouped("SELECT COALESCE(maintenance_state, 'active'), COUNT(*) FROM cp_nodes GROUP BY COALESCE(maintenance_state, 'active')")?,
                intent_states: grouped("SELECT state, COUNT(*) FROM cp_intents GROUP BY state")?,
                convergence_states: grouped("SELECT convergence_state, COUNT(*) FROM cp_intents GROUP BY convergence_state")?,
                attempt_states: grouped("SELECT state, COUNT(*) FROM cp_attempts GROUP BY state")?,
                failure_classes: grouped("SELECT COALESCE(last_failure_class, 'none'), COUNT(*) FROM cp_intents GROUP BY COALESCE(last_failure_class, 'none')")?,
                outbox_pending: scalar("SELECT COUNT(*) FROM cp_outbox WHERE processed_at_ms IS NULL")?,
                outbox_claimed: scalar("SELECT COUNT(*) FROM cp_outbox WHERE processed_at_ms IS NULL AND claimed_at_ms IS NOT NULL")?,
                stale_nodes: connection.query_row("SELECT COUNT(*) FROM cp_nodes WHERE state = 'stale' OR lease_expires_at_ms <= ?1", [now_ms], |row| row.get::<_, i64>(0)).map(|v| v as u64)?,
                active_attempts: scalar("SELECT COUNT(*) FROM cp_attempts WHERE state IN ('queued','dispatched','acknowledged','running')")?,
                non_terminal_intents: scalar("SELECT COUNT(*) FROM cp_intents WHERE state IN ('accepted','converging','retrying')")?,
                oldest_pending_age_seconds: oldest.map(|created| now_ms.saturating_sub(created as u64) / 1000),
            })
        })
    }

    #[allow(clippy::type_complexity)]
    pub fn claim_outbox(
        &self,
        worker_id: &str,
        now_ms: u64,
    ) -> Result<Option<OutboxRecord>, StorageError> {
        const CLAIM_LEASE_MS: u64 = 30_000;
        self.immediate_transaction(|transaction| {
            let candidate: Option<(i64, String, String, String, Option<String>, Option<String>)> =
                transaction
                    .query_row(
                        "SELECT o.outbox_id, o.event_key, o.event_type, o.node_id, o.stream_id, o.intent_id FROM cp_outbox o LEFT JOIN cp_nodes n ON n.node_id = o.node_id WHERE o.processed_at_ms IS NULL AND o.available_at_ms <= ?1 AND (o.claimed_at_ms IS NULL OR o.claimed_at_ms < ?2) AND (n.node_id IS NULL OR (n.state = 'online' AND n.lease_expires_at_ms > ?1)) ORDER BY o.outbox_id LIMIT 1",
                        rusqlite::params![now_ms, now_ms.saturating_sub(CLAIM_LEASE_MS)],
                        |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                                row.get(5)?,
                            ))
                        },
                    )
                    .optional()?;
            let Some((outbox_id, event_key, event_type, node_id, stream_id, intent_id)) = candidate
            else {
                return Ok(None);
            };
            let updated = transaction.execute(
                "UPDATE cp_outbox SET claimed_at_ms = ?1, worker_id = ?2 WHERE outbox_id = ?3 AND processed_at_ms IS NULL AND (claimed_at_ms IS NULL OR claimed_at_ms < ?4)",
                rusqlite::params![now_ms, worker_id, outbox_id, now_ms.saturating_sub(CLAIM_LEASE_MS)],
            )?;
            if updated != 1 {
                return Ok(None);
            }
            Ok(Some(OutboxRecord {
                outbox_id,
                event_key,
                event_type,
                node_id,
                stream_id,
                intent_id,
            }))
        })
    }

    pub fn get_desired(
        &self,
        node_id: &str,
        stream_id: &str,
    ) -> Result<Option<DesiredRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT node_id, stream_id, generation, desired_state, config_version_id, desired_action_id, correlation_id FROM cp_stream_desired WHERE node_id = ?1 AND stream_id = ?2",
                    (node_id, stream_id),
                    |row| {
                        Ok(DesiredRecord {
                            node_id: row.get(0)?,
                            stream_id: row.get(1)?,
                            generation: row.get(2)?,
                            desired_state: row.get(3)?,
                            config_version_id: row.get(4)?,
                            action_id: row.get(5)?,
                            correlation_id: row.get(6)?,
                        })
                    },
                )
                .optional()
        })
    }

    pub fn get_intent(&self, intent_id: &str) -> Result<Option<IntentRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT i.intent_id, i.node_id, i.stream_id, i.generation, i.state, i.desired_state, i.config_version_id, i.action_id, i.convergence_state, i.retry_count, i.next_retry_at_ms, i.last_failure_class, i.superseded_by_intent_id, i.created_at_ms, i.updated_at_ms, o.observed_generation, o.observed_state, (SELECT generation FROM cp_intents s WHERE s.intent_id = i.superseded_by_intent_id) FROM cp_intents i LEFT JOIN cp_stream_observed o ON o.node_id = i.node_id AND o.stream_id = i.stream_id WHERE i.intent_id = ?1",
                    [intent_id],
                    |row| {
                        Ok(IntentRecord {
                            intent_id: row.get(0)?,
                            node_id: row.get(1)?,
                            stream_id: row.get(2)?,
                            generation: row.get(3)?,
                            state: row.get(4)?,
                            desired_state: row.get(5)?,
                            config_version_id: row.get(6)?,
                            action_id: row.get(7)?,
                            convergence_state: row.get(8)?,
                            retry_count: row.get(9)?,
                            next_retry_at_ms: row.get(10)?,
                            failure_class: row.get(11)?,
                            superseded_by_intent_id: row.get(12)?,
                            superseded_generation: row.get(17)?,
                            created_at_ms: row.get(13)?,
                            updated_at_ms: row.get(14)?,
                            observed_generation: row.get(15)?,
                            observed_state: row.get(16)?,
                        })
                    },
                )
                .optional()
        })
    }

    pub fn list_intents(&self, node_id: Option<&str>) -> Result<Vec<IntentRecord>, StorageError> {
        let ids = self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT intent_id FROM cp_intents WHERE (?1 IS NULL OR node_id = ?1) ORDER BY created_at_ms DESC, intent_id DESC LIMIT 4096",
            )?;
            let rows = statement.query_map([node_id], |row| row.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()
        })?;
        let mut intents = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(intent) = self.get_intent(&id)? {
                intents.push(intent);
            }
        }
        Ok(intents)
    }

    pub fn recover_reconciliation(&self, now_ms: u64) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "INSERT INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) SELECT 'reconcile:recovery:' || i.intent_id || ':' || ?1, 'reconcile_intent', i.node_id, i.stream_id, i.intent_id, ?1, ?1 FROM cp_intents i WHERE i.state IN ('accepted', 'converging', 'retrying') AND (i.last_failure_class IS NULL OR i.last_failure_class <> 'ambiguous') AND NOT EXISTS (SELECT 1 FROM cp_outbox o WHERE o.intent_id = i.intent_id AND o.processed_at_ms IS NULL)",
                [now_ms],
            )?;
            Ok(())
        })
    }

    pub fn wake_node(&self, node_id: &str, now_ms: u64) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "INSERT OR IGNORE INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) SELECT 'reconcile:register:' || i.intent_id, 'reconcile_intent', i.node_id, i.stream_id, i.intent_id, ?1, ?1 FROM cp_intents i WHERE i.node_id = ?2 AND i.state IN ('accepted', 'converging', 'retrying') AND (i.last_failure_class IS NULL OR i.last_failure_class <> 'ambiguous') AND NOT EXISTS (SELECT 1 FROM cp_outbox o WHERE o.intent_id = i.intent_id AND o.processed_at_ms IS NULL)",
                rusqlite::params![now_ms, node_id],
            )?;
            Ok(())
        })
    }

    pub fn list_events(&self, node_id: Option<&str>) -> Result<Vec<StoredEvent>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT event_id, node_id, stream_id, intent_id, attempt_id, event_type, outcome, failure_class, message, generation, correlation_id, occurred_at_ms, actor FROM cp_events WHERE (?1 IS NULL OR node_id = ?1) ORDER BY event_id DESC LIMIT 2048",
            )?;
            let rows = statement.query_map([node_id], |row| {
                Ok(StoredEvent {
                    event_id: row.get(0)?,
                    node_id: row.get(1)?,
                    stream_id: row.get(2)?,
                    intent_id: row.get(3)?,
                    attempt_id: row.get(4)?,
                    event_type: row.get(5)?,
                    outcome: row.get(6)?,
                    failure_class: row.get(7)?,
                    message: row.get(8)?,
                    generation: row.get(9)?,
                    correlation_id: row.get(10)?,
                    occurred_at_ms: row.get(11)?,
                    actor: row.get(12)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn prune_events(&self, retain: usize) -> Result<usize, StorageError> {
        self.immediate_transaction(|transaction| {
            let deleted = transaction.execute(
                "DELETE FROM cp_events WHERE event_id NOT IN (SELECT event_id FROM cp_events ORDER BY event_id DESC LIMIT ?1)",
                [retain as i64],
            )?;
            Ok(deleted)
        })
    }

    pub fn prune_operation_history(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.immediate_transaction(|transaction| {
            let protected = super::protected_job_starts_sql();
            let mut deleted = transaction.execute(
                &format!(
                    "DELETE FROM cp_operations WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') AND updated_at_ms < ?1 AND NOT ({protected})"
                ),
                [older_than_ms],
            )?;
            // Count bound: keep the newest `max_retained` terminal rows when
            // long-lived deployments accumulate faster than the age window
            // reclaims them.
            deleted += transaction.execute(
                &format!(
                    "DELETE FROM cp_operations WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') AND operation_id NOT IN (SELECT operation_id FROM cp_operations WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') ORDER BY updated_at_ms DESC, operation_id DESC LIMIT ?1) AND NOT ({protected})"
                ),
                [max_retained],
            )?;
            Ok(deleted)
        })
    }

    pub fn prune_job_checkpoint_records(&self, older_than_ms: i64) -> Result<usize, StorageError> {
        self.immediate_transaction(|transaction| {
            let deleted = transaction.execute(
                "DELETE FROM cp_job_checkpoints WHERE status IN ('pending', 'failed') AND updated_at_ms < ?1",
                [older_than_ms],
            )?;
            Ok(deleted)
        })
    }

    /// Reclaim audit history by age and count bound. Recent records within
    /// both bounds always survive; the trail stays queryable but bounded.
    pub fn prune_audit_events(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.immediate_transaction(|transaction| {
            let mut deleted = transaction.execute(
                "DELETE FROM cp_audit_events WHERE occurred_at_ms < ?1",
                [older_than_ms],
            )?;
            deleted += transaction.execute(
                "DELETE FROM cp_audit_events WHERE event_id NOT IN (SELECT event_id FROM cp_audit_events ORDER BY event_id DESC LIMIT ?1)",
                [max_retained],
            )?;
            Ok(deleted)
        })
    }

    /// Reclaim processed outbox rows by age and count bound. Rows still
    /// awaiting processing (pending or claimed) are never reclaimed.
    pub fn prune_processed_outbox(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.immediate_transaction(|transaction| {
            let mut deleted = transaction.execute(
                "DELETE FROM cp_outbox WHERE processed_at_ms IS NOT NULL AND processed_at_ms < ?1",
                [older_than_ms],
            )?;
            deleted += transaction.execute(
                "DELETE FROM cp_outbox WHERE processed_at_ms IS NOT NULL AND outbox_id NOT IN (SELECT outbox_id FROM cp_outbox WHERE processed_at_ms IS NOT NULL ORDER BY processed_at_ms DESC, outbox_id DESC LIMIT ?1)",
                [max_retained],
            )?;
            Ok(deleted)
        })
    }

    /// Reclaim terminal Attempt records by age and count bound. Active
    /// attempts are protected by both the state predicate and the
    /// `cp_one_active_attempt` unique index.
    pub fn prune_terminal_attempts(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.immediate_transaction(|transaction| {
            let mut deleted = transaction.execute(
                "DELETE FROM cp_attempts WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') AND COALESCE(finished_at_ms, created_at_ms) < ?1",
                [older_than_ms],
            )?;
            deleted += transaction.execute(
                "DELETE FROM cp_attempts WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') AND attempt_id NOT IN (SELECT attempt_id FROM cp_attempts WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') ORDER BY COALESCE(finished_at_ms, created_at_ms) DESC, attempt_id DESC LIMIT ?1)",
                [max_retained],
            )?;
            Ok(deleted)
        })
    }

    #[allow(clippy::type_complexity)]
    pub fn claim_attempt(&self, intent_id: &str) -> Result<Option<AttemptRecord>, StorageError> {
        self.immediate_transaction(|transaction| {
            if let Some(attempt) = transaction
                .query_row(
                    "SELECT a.attempt_id, a.intent_id, a.command_id, a.state, a.failure_class, a.node_id, a.stream_id, a.generation, a.operation, i.action_id, i.config_version_id, i.intent_type, COALESCE(i.payload_json, cv.content_ref) FROM cp_attempts a JOIN cp_intents i ON i.intent_id = a.intent_id LEFT JOIN cp_config_versions cv ON cv.config_version_id = i.config_version_id WHERE a.intent_id = ?1 AND a.state IN ('queued', 'dispatched', 'acknowledged', 'running') ORDER BY a.created_at_ms DESC LIMIT 1",
                    [intent_id],
                    |row| {
                        Ok(AttemptRecord {
                            attempt_id: row.get(0)?,
                            intent_id: row.get(1)?,
                            command_id: row.get(2)?,
                            state: row.get(3)?,
                            failure_class: row.get(4)?,
                            node_id: row.get(5)?,
                            stream_id: row.get(6)?,
                            generation: row.get(7)?,
                            operation: row.get(8)?,
                            action_id: row.get(9)?,
                            config_version_id: row.get(10)?,
                            payload_json: row.get(12)?,
                        })
                    },
                )
                .optional()?
            {
                return Ok(Some(attempt));
            }
            let target: Option<(
                String,
                String,
                u64,
                String,
                Option<String>,
                Option<String>,
                String,
                Option<String>,
            )> = transaction
                .query_row(
                    "SELECT i.node_id, i.stream_id, i.generation, COALESCE(i.desired_state, ''), i.action_id, i.config_version_id, i.intent_type, COALESCE(i.payload_json, cv.content_ref) FROM cp_intents i LEFT JOIN cp_config_versions cv ON cv.config_version_id = i.config_version_id WHERE i.intent_id = ?1 AND i.state IN ('accepted', 'converging', 'retrying')",
                    [intent_id],
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                            row.get(5)?,
                            row.get(6)?,
                            row.get(7)?,
                        ))
                    },
                )
                .optional()?;
            let Some((
                node_id,
                stream_id,
                generation,
                desired_state,
                action_id,
                config_version_id,
                intent_type,
                payload_json,
            )) = target
            else {
                return Ok(None);
            };
            let operation = if intent_type == "apply_configuration" {
                "apply_configuration"
            } else if action_id.is_some() {
                "restart"
            } else if desired_state == "running" {
                "start"
            } else {
                "stop"
            };
            let attempt_id = crate::hub::next_control_plane_id("attempt");
            let command_id = crate::hub::next_control_plane_id("cmd");
            let now = now_ms();
            transaction.execute(
                "INSERT INTO cp_attempts (attempt_id, intent_id, command_id, node_id, stream_id, generation, operation, state, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'queued', ?8)",
                rusqlite::params![
                    attempt_id,
                    intent_id,
                    command_id,
                    node_id,
                    stream_id,
                    generation,
                    operation,
                    now,
                ],
            )?;
            Ok(Some(AttemptRecord {
                attempt_id,
                intent_id: intent_id.into(),
                command_id,
                state: "queued".into(),
                failure_class: None,
                node_id,
                stream_id,
                generation,
                operation: operation.into(),
                action_id,
                config_version_id,
                payload_json,
            }))
        })
    }

    pub fn complete_attempt(
        &self,
        attempt_id: &str,
        state: &str,
        failure_class: Option<&str>,
    ) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            let attempt: Option<(String, String, String, u64)> = transaction
                .query_row(
                    "SELECT intent_id, node_id, stream_id, generation FROM cp_attempts WHERE attempt_id = ?1",
                    [attempt_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            let Some((intent_id, node_id, stream_id, _generation)) = attempt else {
                return Ok(());
            };
            let ambiguous = state == "ambiguous" || failure_class == Some("ambiguous");
            let terminal = ambiguous || matches!(
                state,
                "succeeded"
                    | "failed"
                    | "timed_out"
                    | "node_unavailable"
                    | "cancelled"
                    | "superseded"
            );
            let attempt_updated = transaction.execute(
                "UPDATE cp_attempts SET state = ?1, failure_class = ?2, finished_at_ms = CASE WHEN ?3 THEN ?4 ELSE finished_at_ms END WHERE attempt_id = ?5 AND state NOT IN ('succeeded', 'failed', 'timed_out', 'node_unavailable', 'cancelled', 'superseded')",
                rusqlite::params![state, failure_class, terminal, now_ms(), attempt_id],
            )?;
            // A duplicate terminal report must not re-run the accounting
            // below (retry counter increments / duplicate outbox rows).
            if attempt_updated == 0 {
                return Ok(());
            }
            if terminal {
                match failure_class {
                    Some("temporary_execution") | Some("transport") | Some("node_unavailable") => {
                        let retry_at = now_ms() + 1_000;
                        let intent_updated = transaction.execute(
                            "UPDATE cp_intents SET state = 'retrying', convergence_state = 'degraded', retry_count = retry_count + 1, next_retry_at_ms = ?1, last_failure_class = ?2, updated_at_ms = ?1 WHERE intent_id = ?3 AND state IN ('accepted', 'converging', 'retrying')",
                            rusqlite::params![retry_at, failure_class, intent_id],
                        )?;
                        // A superseded/terminal intent updates zero rows: do
                        // not enqueue a retry for a state that can never run.
                        if intent_updated == 1 {
                            let event_key = format!("reconcile:retry:{attempt_id}");
                            transaction.execute(
                                "INSERT OR IGNORE INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) VALUES (?1, 'retry_intent', ?2, ?3, ?4, ?5, ?5)",
                                rusqlite::params![event_key, node_id, stream_id, intent_id, retry_at],
                            )?;
                        }
                    }
                    Some("stale_generation") => {
                        transaction.execute(
                            "UPDATE cp_intents SET state = 'superseded', convergence_state = 'degraded', last_failure_class = ?1, updated_at_ms = ?2 WHERE intent_id = ?3 AND state IN ('accepted', 'converging', 'retrying')",
                            rusqlite::params![failure_class, now_ms(), intent_id],
                        )?;
                    }
                    Some("ambiguous") => {
                        transaction.execute(
                            "UPDATE cp_intents SET state = 'converging', convergence_state = 'degraded', next_retry_at_ms = NULL, last_failure_class = ?1, updated_at_ms = ?2 WHERE intent_id = ?3 AND state IN ('accepted', 'converging', 'retrying')",
                            rusqlite::params![failure_class, now_ms(), intent_id],
                        )?;
                    }
                    Some(_) if state != "succeeded" => {
                        transaction.execute(
                            "UPDATE cp_intents SET state = 'blocked', convergence_state = 'blocked', last_failure_class = ?1, updated_at_ms = ?2 WHERE intent_id = ?3 AND state IN ('accepted', 'converging', 'retrying')",
                            rusqlite::params![failure_class, now_ms(), intent_id],
                        )?;
                    }
                    None if state != "succeeded" => {
                        transaction.execute(
                            "UPDATE cp_intents SET state = 'blocked', convergence_state = 'blocked', updated_at_ms = ?1 WHERE intent_id = ?2 AND state IN ('accepted', 'converging', 'retrying')",
                            rusqlite::params![now_ms(), intent_id],
                        )?;
                    }
                    _ => {}
                }
            }
            transaction.execute(
                "INSERT INTO cp_events (node_id, stream_id, intent_id, attempt_id, event_type, outcome, failure_class, generation, occurred_at_ms) VALUES (?1, ?2, ?3, ?4, 'attempt_completed', ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    node_id,
                    stream_id,
                    intent_id,
                    attempt_id,
                    state,
                    failure_class,
                    _generation,
                    now_ms(),
                ],
            )?;
            Ok(())
        })
    }

    pub fn mark_attempt_dispatched(
        &self,
        attempt_id: &str,
        expires_at_ms: u64,
    ) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "UPDATE cp_attempts SET state = 'dispatched', dispatched_at_ms = ?1, expires_at_ms = ?2 WHERE attempt_id = ?3 AND state = 'queued'",
                rusqlite::params![now_ms(), expires_at_ms, attempt_id],
            )?;
            Ok(())
        })
    }

    pub fn expire_attempts(&self, now_ms: u64) -> Result<usize, StorageError> {
        self.immediate_transaction(|transaction| {
            let expired: Vec<(String, String, String, String)> = transaction
                .prepare(
                    "SELECT attempt_id, intent_id, node_id, stream_id FROM cp_attempts WHERE state IN ('queued', 'dispatched', 'acknowledged', 'running') AND expires_at_ms IS NOT NULL AND expires_at_ms <= ?1",
                )?
                .query_map([now_ms], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (attempt_id, intent_id, node_id, stream_id) in &expired {
                transaction.execute(
                    "UPDATE cp_attempts SET state = 'ambiguous', failure_class = 'ambiguous', finished_at_ms = ?1 WHERE attempt_id = ?2 AND state IN ('queued', 'dispatched', 'acknowledged', 'running')",
                    rusqlite::params![now_ms, attempt_id],
                )?;
                transaction.execute(
                    "UPDATE cp_intents SET state = 'converging', convergence_state = 'degraded', next_retry_at_ms = NULL, last_failure_class = 'ambiguous', updated_at_ms = ?1 WHERE intent_id = ?2 AND state IN ('accepted', 'converging', 'retrying')",
                    rusqlite::params![now_ms, intent_id],
                )?;
                transaction.execute(
                    "INSERT INTO cp_events (node_id, stream_id, intent_id, event_type, outcome, failure_class, message, occurred_at_ms) VALUES (?1, ?2, ?3, 'attempt_expired', 'ambiguous', 'ambiguous', 'Attempt lease expired; waiting for a fresh observed report', ?4)",
                    rusqlite::params![node_id, stream_id, intent_id, now_ms],
                )?;
            }
            Ok(expired.len())
        })
    }

    pub fn record_observed(&self, mutation: ObservedMutation) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            let current: Option<(Option<String>, u64)> = transaction
                .query_row(
                    "SELECT boot_id, COALESCE(report_seq, 0) FROM cp_stream_observed WHERE node_id = ?1 AND stream_id = ?2",
                    (&mutation.node_id, &mutation.stream_id),
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if let Some((boot_id, report_seq)) = current {
                match (boot_id.as_deref(), mutation.boot_id.as_deref()) {
                    // Same fencible session: the sequence cursor rejects
                    // replays (every report of a session carries a strictly
                    // increasing seq).
                    (Some(stored), Some(incoming)) if stored == incoming => {
                        if mutation.report_seq <= report_seq {
                            return Ok(());
                        }
                    }
                    // No fencible identity on either side: boot-less agents
                    // report seq 0 forever, so a seq gate here would freeze
                    // the observed state at the first report. Accept the
                    // report; convergence runs on its content.
                    (None, None) => {}
                    // The session identity changed (an agent re-registered
                    // with or without a boot id): the incoming report
                    // supersedes the stored session.
                    _ => {}
                }
            }
            let now = now_ms();
            transaction.execute(
                "INSERT INTO cp_stream_observed (node_id, stream_id, boot_id, report_seq, observed_generation, observed_state, applied_config_version, last_action_id, last_error_code, last_error_message, snapshot_json, observed_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12) ON CONFLICT(node_id, stream_id) DO UPDATE SET boot_id = excluded.boot_id, report_seq = excluded.report_seq, observed_generation = excluded.observed_generation, observed_state = excluded.observed_state, applied_config_version = excluded.applied_config_version, last_action_id = excluded.last_action_id, last_error_code = excluded.last_error_code, last_error_message = excluded.last_error_message, snapshot_json = excluded.snapshot_json, observed_at_ms = excluded.observed_at_ms",
                rusqlite::params![
                    mutation.node_id,
                    mutation.stream_id,
                    mutation.boot_id,
                    mutation.report_seq,
                    mutation.observed_generation,
                    mutation.observed_state,
                    mutation.config_version_id,
                    mutation.action_id,
                    mutation.last_error_code,
                    mutation.last_error_message,
                    mutation.snapshot_json,
                    now,
                ],
            )?;
            transaction.execute(
                "INSERT INTO cp_events (node_id, stream_id, event_type, outcome, message, generation, occurred_at_ms) VALUES (?1, ?2, 'observed_report', ?3, ?4, ?5, ?6)",
                rusqlite::params![
                    mutation.node_id,
                    mutation.stream_id,
                    mutation.observed_state,
                    mutation.last_error_message,
                    mutation.observed_generation,
                    now,
                ],
            )?;
            let desired: Option<(u64, String, Option<String>, Option<String>)> = transaction
                .query_row(
                    "SELECT generation, desired_state, config_version_id, desired_action_id FROM cp_stream_desired WHERE node_id = ?1 AND stream_id = ?2",
                    (&mutation.node_id, &mutation.stream_id),
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .optional()?;
            if let Some((generation, desired_state, desired_config, desired_action_id)) = desired {
                let config_matches = desired_config
                    .as_deref()
                    .is_none_or(|version| Some(version) == mutation.config_version_id.as_deref());
                let action_matches = desired_action_id
                    .as_deref()
                    .is_none_or(|action_id| Some(action_id) == mutation.action_id.as_deref());
                let affected_streams_converged = if mutation.stream_id == "__configuration__" {
                    let blockers: i64 = transaction.query_row(
                        super::CONFIGURATION_BLOCKERS_SQL,
                        rusqlite::params![mutation.node_id, mutation.config_version_id, mutation.boot_id, mutation.report_seq],
                        |row| row.get(0),
                    )?;
                    blockers == 0
                } else {
                    true
                };
                if mutation.observed_generation == Some(generation)
                    && desired_state == mutation.observed_state
                    && config_matches
                    && action_matches
                    && affected_streams_converged
                {
                    transaction.execute(
                        "UPDATE cp_intents SET state = 'converged', convergence_state = 'in_sync', converged_at_ms = ?1, updated_at_ms = ?1 WHERE node_id = ?2 AND stream_id = ?3 AND generation = ?4 AND state IN ('accepted', 'converging', 'retrying')",
                        rusqlite::params![now, mutation.node_id, mutation.stream_id, generation],
                    )?;
                    transaction.execute(
                        "UPDATE cp_attempts SET state = 'succeeded', finished_at_ms = ?1 WHERE node_id = ?2 AND stream_id = ?3 AND generation = ?4 AND state IN ('queued', 'dispatched', 'acknowledged', 'running')",
                        rusqlite::params![now, mutation.node_id, mutation.stream_id, generation],
                    )?;
                    let intent_id: Option<String> = transaction
                        .query_row(
                            "SELECT intent_id FROM cp_intents WHERE node_id = ?1 AND stream_id = ?2 AND generation = ?3 ORDER BY created_at_ms DESC LIMIT 1",
                            rusqlite::params![mutation.node_id, mutation.stream_id, generation],
                            |row| row.get(0),
                        )
                        .optional()?;
                    transaction.execute(
                        "INSERT INTO cp_events (node_id, stream_id, intent_id, event_type, outcome, generation, occurred_at_ms) VALUES (?1, ?2, ?3, 'intent_converged', 'converged', ?4, ?5)",
                        rusqlite::params![mutation.node_id, mutation.stream_id, intent_id, generation, now],
                    )?;
                } else if mutation.stream_id == "__configuration__"
                    && mutation.observed_generation == Some(generation)
                    && desired_state == mutation.observed_state
                    && config_matches
                    && action_matches
                {
                    transaction.execute(
                        "UPDATE cp_intents SET state = 'converging', convergence_state = 'applying', updated_at_ms = ?1 WHERE node_id = ?2 AND stream_id = ?3 AND generation = ?4 AND state IN ('accepted', 'converging', 'retrying')",
                        rusqlite::params![now, mutation.node_id, mutation.stream_id, generation],
                    )?;
                }
            }
            let wake_key = format!(
                "reconcile:observed:{}:{}:{}:{}",
                mutation.node_id,
                mutation.stream_id,
                mutation.boot_id.as_deref().unwrap_or("unknown"),
                mutation.report_seq
            );
            transaction.execute(
                "INSERT OR IGNORE INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) SELECT ?1, 'reconcile_intent', d.node_id, d.stream_id, i.intent_id, ?2, ?2 FROM cp_stream_desired d JOIN cp_intents i ON i.node_id = d.node_id AND i.stream_id = d.stream_id AND i.generation = d.generation WHERE d.node_id = ?3 AND d.stream_id = ?4 AND i.state IN ('accepted', 'converging', 'retrying') AND NOT EXISTS (SELECT 1 FROM cp_outbox o WHERE o.intent_id = i.intent_id AND o.processed_at_ms IS NULL)",
                rusqlite::params![wake_key, now, mutation.node_id, mutation.stream_id],
            )?;
            Ok(())
        })
    }

    pub fn mark_outbox_processed(&self, outbox_id: i64, now_ms: u64) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "UPDATE cp_outbox SET processed_at_ms = ?1 WHERE outbox_id = ?2 AND processed_at_ms IS NULL",
                rusqlite::params![now_ms, outbox_id],
            )?;
            Ok(())
        })
    }

    pub fn record_audit(&self, record: AuditRecord) -> Result<i64, StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, stream_id, correlation_id, outcome, failure_code, message, occurred_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                rusqlite::params![
                    record.actor,
                    record.action,
                    record.resource_type,
                    record.resource_id,
                    record.node_id,
                    record.stream_id,
                    record.correlation_id,
                    record.outcome,
                    record.failure_code,
                    record.message,
                    record.occurred_at_ms,
                ],
            )?;
            Ok(transaction.last_insert_rowid())
        })
    }

    pub fn list_audit(&self, resource_id: Option<&str>) -> Result<Vec<AuditRecord>, StorageError> {
        self.list_audit_filtered(AuditFilter {
            resource_id: resource_id.map(str::to_owned),
            ..Default::default()
        })
    }

    pub fn list_audit_filtered(
        &self,
        filter: AuditFilter,
    ) -> Result<Vec<AuditRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT event_id, actor, action, resource_type, resource_id, node_id, stream_id, correlation_id, outcome, failure_code, message, occurred_at_ms FROM cp_audit_events WHERE (?1 IS NULL OR resource_id = ?1) AND (?2 IS NULL OR actor = ?2) AND (?3 IS NULL OR action = ?3) AND (?4 IS NULL OR occurred_at_ms >= ?4) AND (?5 IS NULL OR occurred_at_ms <= ?5) ORDER BY event_id DESC LIMIT 1024",
            )?;
            let rows = statement.query_map(rusqlite::params![
                filter.resource_id.as_deref(),
                filter.actor.as_deref(),
                filter.action.as_deref(),
                filter.from_ms,
                filter.to_ms,
            ], |row| {
                Ok(AuditRecord {
                    event_id: row.get(0)?,
                    actor: row.get(1)?,
                    action: row.get(2)?,
                    resource_type: row.get(3)?,
                    resource_id: row.get(4)?,
                    node_id: row.get(5)?,
                    stream_id: row.get(6)?,
                    correlation_id: row.get(7)?,
                    outcome: row.get(8)?,
                    failure_code: row.get(9)?,
                    message: row.get(10)?,
                    occurred_at_ms: row.get(11)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn create_rollout(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
    ) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "INSERT INTO cp_rollouts (rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                rusqlite::params![
                    rollout.rollout_id,
                    rollout.config_version_id,
                    rollout.state,
                    rollout.batch_size,
                    rollout.current_batch,
                    rollout.total_targets,
                    rollout.actor,
                    rollout.correlation_id,
                    rollout.created_at_ms,
                    rollout.updated_at_ms,
                ],
            )?;
            for target in targets {
                transaction.execute(
                    "INSERT INTO cp_rollout_targets (rollout_id, node_id, ordinal, state, attempt_id, error, observed_config_version, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    rusqlite::params![
                        target.rollout_id,
                        target.node_id,
                        target.ordinal,
                        target.state,
                        target.attempt_id,
                        target.error,
                        target.observed_config_version,
                        target.updated_at_ms,
                    ],
                )?;
            }
            Ok(())
        })
    }

    pub fn create_rollout_with_content(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
        content: &str,
        created_by: Option<&str>,
    ) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "INSERT OR IGNORE INTO cp_config_versions (config_version_id, content_digest, content_ref, format, created_at_ms, created_by) VALUES (?1, 'inline-json', ?2, 'json', ?3, ?4)",
                rusqlite::params![
                    rollout.config_version_id,
                    content,
                    rollout.created_at_ms,
                    created_by,
                ],
            )?;
            transaction.execute(
                "INSERT INTO cp_rollouts (rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                rusqlite::params![
                    rollout.rollout_id,
                    rollout.config_version_id,
                    rollout.state,
                    rollout.batch_size,
                    rollout.current_batch,
                    rollout.total_targets,
                    rollout.actor,
                    rollout.correlation_id,
                    rollout.created_at_ms,
                    rollout.updated_at_ms,
                ],
            )?;
            for target in targets {
                transaction.execute(
                    "INSERT INTO cp_rollout_targets (rollout_id, node_id, ordinal, state, attempt_id, error, observed_config_version, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    rusqlite::params![
                        target.rollout_id,
                        target.node_id,
                        target.ordinal,
                        target.state,
                        target.attempt_id,
                        target.error,
                        target.observed_config_version,
                        target.updated_at_ms,
                    ],
                )?;
            }
            Ok(())
        })
    }

    pub fn get_rollout(&self, rollout_id: &str) -> Result<Option<RolloutRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms, CAST(revision AS TEXT) FROM cp_rollouts WHERE rollout_id = ?1",
                    [rollout_id],
                    |row| {
                        Ok(RolloutRecord {
                            rollout_id: row.get(0)?,
                            config_version_id: row.get(1)?,
                            state: row.get(2)?,
                            batch_size: row.get(3)?,
                            current_batch: row.get(4)?,
                            total_targets: row.get(5)?,
                            actor: row.get(6)?,
                            correlation_id: row.get(7)?,
                            created_at_ms: row.get(8)?,
                            updated_at_ms: row.get(9)?,
                            revision: row.get(10)?,
                        })
                    },
                )
                .optional()
        })
    }

    pub fn get_rollout_snapshot(
        &self,
        rollout_id: &str,
    ) -> Result<Option<RolloutSnapshot>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(READ_ROLLOUT_SNAPSHOT)?;
            let rows = statement
                .query_map([rollout_id], |row| {
                    let rollout = RolloutRecord {
                        rollout_id: row.get(0)?,
                        config_version_id: row.get(1)?,
                        state: row.get(2)?,
                        batch_size: row.get(3)?,
                        current_batch: row.get(4)?,
                        total_targets: row.get(5)?,
                        actor: row.get(6)?,
                        correlation_id: row.get(7)?,
                        created_at_ms: row.get(8)?,
                        updated_at_ms: row.get(9)?,
                        revision: row.get(10)?,
                    };
                    let node: Option<String> = row.get(11)?;
                    let target = if let Some(node_id) = node {
                        Some(RolloutTargetRecord {
                            rollout_id: rollout.rollout_id.clone(),
                            node_id,
                            ordinal: row.get(12)?,
                            state: row.get(13)?,
                            attempt_id: row.get(14)?,
                            error: row.get(15)?,
                            observed_config_version: row.get(16)?,
                            updated_at_ms: row.get(17)?,
                        })
                    } else {
                        None
                    };
                    Ok((rollout, target))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(collect_rollout_snapshot(rows))
        })
    }

    pub fn list_rollout_targets(
        &self,
        rollout_id: &str,
    ) -> Result<Vec<RolloutTargetRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT rollout_id, node_id, ordinal, state, attempt_id, error, observed_config_version, updated_at_ms FROM cp_rollout_targets WHERE rollout_id = ?1 ORDER BY ordinal, node_id",
            )?;
            let rows = statement.query_map([rollout_id], |row| {
                Ok(RolloutTargetRecord {
                    rollout_id: row.get(0)?,
                    node_id: row.get(1)?,
                    ordinal: row.get(2)?,
                    state: row.get(3)?,
                    attempt_id: row.get(4)?,
                    error: row.get(5)?,
                    observed_config_version: row.get(6)?,
                    updated_at_ms: row.get(7)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn update_rollout(
        &self,
        rollout_id: &str,
        state: &str,
        current_batch: u32,
        updated_at_ms: u64,
    ) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "UPDATE cp_rollouts SET revision = revision + 1, state = ?1, current_batch = ?2, updated_at_ms = ?3 WHERE rollout_id = ?4",
                rusqlite::params![state, current_batch, updated_at_ms, rollout_id],
            )?;
            Ok(())
        })
    }

    pub fn update_rollout_target(&self, update: RolloutTargetUpdate) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                ADVANCE_ROLLOUT_TARGET_REVISION,
                rusqlite::params![update.rollout_id, update.node_id],
            )?;
            transaction.execute(
                "UPDATE cp_rollout_targets SET state = ?1, attempt_id = ?2, error = ?3, observed_config_version = ?4, updated_at_ms = ?5 WHERE rollout_id = ?6 AND node_id = ?7",
                rusqlite::params![
                    update.state,
                    update.attempt_id,
                    update.error,
                    update.observed_config_version,
                    update.updated_at_ms,
                    update.rollout_id,
                    update.node_id,
                ],
            )?;
            Ok(())
        })
    }

    pub fn get_config_version_content(
        &self,
        config_version_id: &str,
    ) -> Result<Option<String>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT content_ref FROM cp_config_versions WHERE config_version_id = ?1",
                    [config_version_id],
                    |row| row.get(0),
                )
                .optional()
        })
    }

    pub fn recover_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms, CAST(revision AS TEXT) FROM cp_rollouts WHERE state NOT IN ('converged', 'cancelled', 'rolled_back') ORDER BY created_at_ms",
            )?;
            let rows = statement.query_map([], |row| {
                Ok(RolloutRecord {
                    rollout_id: row.get(0)?,
                    config_version_id: row.get(1)?,
                    state: row.get(2)?,
                    batch_size: row.get(3)?,
                    current_batch: row.get(4)?,
                    total_targets: row.get(5)?,
                    actor: row.get(6)?,
                    correlation_id: row.get(7)?,
                    created_at_ms: row.get(8)?,
                    updated_at_ms: row.get(9)?,
                    revision: row.get(10)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn list_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms, CAST(revision AS TEXT) FROM cp_rollouts ORDER BY created_at_ms DESC, rollout_id DESC LIMIT 1024",
            )?;
            let rows = statement.query_map([], |row| {
                Ok(RolloutRecord {
                    rollout_id: row.get(0)?,
                    config_version_id: row.get(1)?,
                    state: row.get(2)?,
                    batch_size: row.get(3)?,
                    current_batch: row.get(4)?,
                    total_targets: row.get(5)?,
                    actor: row.get(6)?,
                    correlation_id: row.get(7)?,
                    created_at_ms: row.get(8)?,
                    updated_at_ms: row.get(9)?,
                    revision: row.get(10)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn create_config_approval_request(
        &self,
        request: ConfigApprovalRequest,
    ) -> Result<(), StorageError> {
        let targets = serde_json::to_string(&request.targets)
            .map_err(|error| StorageError::Encoding(error.to_string()))?;
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "INSERT INTO cp_config_approval_requests (request_id, config_version_id, targets_json, batch_size, requester_id, status, approver_id, decided_at_ms, rollout_id, correlation_id, expires_at_ms, created_at_ms, updated_at_ms, failure_note) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                rusqlite::params![
                    request.request_id,
                    request.config_version_id,
                    targets,
                    request.batch_size,
                    request.requester_id,
                    request.status.as_str(),
                    request.approver_id,
                    request.decided_at_ms,
                    request.rollout_id,
                    request.correlation_id,
                    request.expires_at_ms,
                    request.created_at_ms,
                    request.updated_at_ms,
                    request.failure_note,
                ],
            )?;
            Ok(())
        })
    }

    pub fn get_config_approval_request(
        &self,
        request_id: &str,
    ) -> Result<Option<ConfigApprovalRequest>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT request_id, config_version_id, targets_json, batch_size, requester_id, status, approver_id, decided_at_ms, rollout_id, correlation_id, expires_at_ms, created_at_ms, updated_at_ms, failure_note FROM cp_config_approval_requests WHERE request_id = ?1",
                    [request_id],
                    config_approval_from_row,
                )
                .optional()
        })
    }

    pub fn list_config_approval_requests(
        &self,
        status: Option<&str>,
    ) -> Result<Vec<ConfigApprovalRequest>, StorageError> {
        self.with_connection(|connection| match status {
            Some(status) => {
                let mut statement = connection.prepare(
                    "SELECT request_id, config_version_id, targets_json, batch_size, requester_id, status, approver_id, decided_at_ms, rollout_id, correlation_id, expires_at_ms, created_at_ms, updated_at_ms, failure_note FROM cp_config_approval_requests WHERE status = ?1 ORDER BY created_at_ms DESC, request_id DESC LIMIT 1024",
                )?;
                let rows = statement.query_map([status], config_approval_from_row)?;
                rows.collect()
            }
            None => {
                let mut statement = connection.prepare(
                    "SELECT request_id, config_version_id, targets_json, batch_size, requester_id, status, approver_id, decided_at_ms, rollout_id, correlation_id, expires_at_ms, created_at_ms, updated_at_ms, failure_note FROM cp_config_approval_requests ORDER BY created_at_ms DESC, request_id DESC LIMIT 1024",
                )?;
                let rows = statement.query_map([], config_approval_from_row)?;
                rows.collect()
            }
        })
    }

    pub fn begin_decide_config_approval_request(
        &self,
        request_id: &str,
        status: &str,
        approver_id: &str,
        decided_at_ms: u64,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.immediate_transaction(|transaction| {
            let updated = transaction.execute(
                "UPDATE cp_config_approval_requests SET status = ?2, approver_id = ?3, decided_at_ms = ?4, updated_at_ms = ?5 WHERE request_id = ?1 AND status = 'pending'",
                rusqlite::params![request_id, status, approver_id, decided_at_ms, updated_at_ms],
            )?;
            Ok(updated == 1)
        })
    }

    pub fn complete_config_approval_request(
        &self,
        request_id: &str,
        rollout_id: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.immediate_transaction(|transaction| {
            let updated = transaction.execute(
                "UPDATE cp_config_approval_requests SET status = 'approved', rollout_id = ?2, updated_at_ms = ?3 WHERE request_id = ?1 AND status = 'approving'",
                rusqlite::params![request_id, rollout_id, updated_at_ms],
            )?;
            Ok(updated == 1)
        })
    }

    pub fn reset_config_approval_request(
        &self,
        request_id: &str,
        failure_note: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.immediate_transaction(|transaction| {
            let updated = transaction.execute(
                "UPDATE cp_config_approval_requests SET status = 'pending', failure_note = ?2, updated_at_ms = ?3 WHERE request_id = ?1 AND status = 'approving'",
                rusqlite::params![request_id, failure_note, updated_at_ms],
            )?;
            Ok(updated == 1)
        })
    }

    pub fn find_rollout_by_correlation(
        &self,
        correlation_id: &str,
    ) -> Result<Option<RolloutRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms, CAST(revision AS TEXT) FROM cp_rollouts WHERE correlation_id = ?1 ORDER BY created_at_ms LIMIT 1",
                    [correlation_id],
                    |row| {
                        Ok(RolloutRecord {
                            rollout_id: row.get(0)?,
                            config_version_id: row.get(1)?,
                            state: row.get(2)?,
                            batch_size: row.get(3)?,
                            current_batch: row.get(4)?,
                            total_targets: row.get(5)?,
                            actor: row.get(6)?,
                            correlation_id: row.get(7)?,
                            created_at_ms: row.get(8)?,
                            updated_at_ms: row.get(9)?,
                            revision: row.get(10)?,
                        })
                    },
                )
                .optional()
        })
    }

    pub fn sweep_config_approval_requests(
        &self,
        now_ms: u64,
        terminal_older_than_ms: u64,
        max_retained: usize,
    ) -> Result<usize, StorageError> {
        let cutoff_ms = now_ms.saturating_sub(terminal_older_than_ms);
        // An approving row without a rollout is only reset once it stopped
        // changing for a full maintenance tick, so a sweep never races an
        // approval that is still creating its rollout.
        let stalled_before_ms = now_ms.saturating_sub(APPROVING_STALL_MS);
        self.immediate_transaction(|transaction| {
            let mut written = 0usize;
            written += transaction.execute(
                "UPDATE cp_config_approval_requests SET status = 'expired', updated_at_ms = ?2 WHERE status = 'pending' AND expires_at_ms <= ?1",
                rusqlite::params![now_ms, now_ms],
            )?;
            // Adoption: a rollout already carries the request's correlation id,
            // so the approval created it and only the marking was lost.
            written += transaction.execute(
                "UPDATE cp_config_approval_requests SET status = 'approved', rollout_id = (SELECT rollout_id FROM cp_rollouts WHERE correlation_id = cp_config_approval_requests.correlation_id ORDER BY created_at_ms LIMIT 1), updated_at_ms = ?1 WHERE status = 'approving' AND EXISTS (SELECT 1 FROM cp_rollouts WHERE correlation_id = cp_config_approval_requests.correlation_id)",
                rusqlite::params![now_ms],
            )?;
            written += transaction.execute(
                "UPDATE cp_config_approval_requests SET status = 'pending', failure_note = COALESCE(failure_note, 'approval did not complete; retry the decision'), updated_at_ms = ?1 WHERE status = 'approving' AND updated_at_ms <= ?2 AND NOT EXISTS (SELECT 1 FROM cp_rollouts WHERE correlation_id = cp_config_approval_requests.correlation_id)",
                rusqlite::params![now_ms, stalled_before_ms],
            )?;
            written += transaction.execute(
                "DELETE FROM cp_config_approval_requests WHERE status IN ('approved', 'rejected', 'expired') AND updated_at_ms < ?1",
                rusqlite::params![cutoff_ms],
            )?;
            written += transaction.execute(
                "DELETE FROM cp_config_approval_requests WHERE status IN ('approved', 'rejected', 'expired') AND request_id NOT IN (SELECT request_id FROM cp_config_approval_requests WHERE status IN ('approved', 'rejected', 'expired') ORDER BY updated_at_ms DESC, request_id DESC LIMIT ?1)",
                rusqlite::params![max_retained],
            )?;
            Ok(written)
        })
    }

    pub fn count_config_approval_requests(&self, status: &str) -> Result<usize, StorageError> {
        self.with_connection(|connection| {
            let count: i64 = connection.query_row(
                "SELECT COUNT(*) FROM cp_config_approval_requests WHERE status = ?1",
                [status],
                |row| row.get(0),
            )?;
            Ok(count as usize)
        })
    }

    pub fn upsert_job_upgrade(&self, record: JobUpgradeRecord) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            transaction
                .execute(
                    "INSERT INTO cp_job_upgrades (upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16) ON CONFLICT(upgrade_id) DO UPDATE SET phase = excluded.phase, savepoint_id = excluded.savepoint_id, phase_deadline_at_ms = excluded.phase_deadline_at_ms, savepoint_retries = excluded.savepoint_retries, verify_timeout_ms = excluded.verify_timeout_ms, last_error = excluded.last_error, paused_from = excluded.paused_from, updated_at_ms = excluded.updated_at_ms",
                    rusqlite::params![
                        record.upgrade_id,
                        record.job_id,
                        record.from_version,
                        record.to_version,
                        record.phase,
                        record.savepoint_id,
                        record.target_spec_json,
                        record.phase_deadline_at_ms,
                        record.savepoint_retries,
                        record.verify_timeout_ms,
                        record.actor,
                        record.correlation_id,
                        record.last_error,
                        record.paused_from,
                        record.created_at_ms,
                        record.updated_at_ms,
                    ],
                )
                .map_err(|error| {
                    // The partial unique index `cp_job_upgrades_active_job`
                    // is the exclusivity guard: a racing initiate that
                    // slipped past the read check loses here with a hard
                    // conflict instead of silently creating a second
                    // orchestration for the same Job. SQLite's message for a
                    // partial-index violation names only the indexed columns
                    // ("UNIQUE constraint failed: cp_job_upgrades.job_id")
                    // — never the index name — and the upgrade_id conflict
                    // cannot reach this branch (the ON CONFLICT(upgrade_id)
                    // clause upserts it), so the job_id column marker IS the
                    // exclusivity violation.
                    match &error {
                        rusqlite::Error::SqliteFailure(failure, message)
                            if failure.extended_code
                                == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
                                && message.as_deref().is_some_and(|message| {
                                    message.contains("cp_job_upgrades.job_id")
                                }) =>
                        {
                            StorageError::JobUpgradeActiveConflict {
                                job_id: record.job_id.clone(),
                            }
                        }
                        _ => StorageError::Sqlite(error),
                    }
                })?;
            Ok(())
        })
    }

    /// Phase-guarded mutation (see the trait contract).
    pub fn transition_job_upgrade(
        &self,
        record: JobUpgradeRecord,
        expected_phase: &str,
    ) -> Result<bool, StorageError> {
        self.immediate_transaction(|transaction| {
            let changed = transaction.execute(
                "UPDATE cp_job_upgrades SET phase = ?1, savepoint_id = ?2, phase_deadline_at_ms = ?3, savepoint_retries = ?4, verify_timeout_ms = ?5, last_error = ?6, paused_from = ?7, updated_at_ms = ?8 WHERE upgrade_id = ?9 AND phase = ?10",
                rusqlite::params![
                    record.phase,
                    record.savepoint_id,
                    record.phase_deadline_at_ms,
                    record.savepoint_retries,
                    record.verify_timeout_ms,
                    record.last_error,
                    record.paused_from,
                    record.updated_at_ms,
                    record.upgrade_id,
                    expected_phase,
                ],
            )?;
            Ok(changed > 0)
        })
    }

    pub fn get_job_upgrade(
        &self,
        upgrade_id: &str,
    ) -> Result<Option<JobUpgradeRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms FROM cp_job_upgrades WHERE upgrade_id = ?1",
                    [upgrade_id],
                    job_upgrade_from_row,
                )
                .optional()
        })
    }

    pub fn recover_job_upgrades(&self) -> Result<Vec<JobUpgradeRecord>, StorageError> {
        let sql = format!(
            "SELECT upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms FROM cp_job_upgrades WHERE phase NOT IN {} ORDER BY created_at_ms",
            TERMINAL_JOB_UPGRADE_PHASES_SQL
        );
        self.with_connection(|connection| {
            let mut statement = connection.prepare(sql.as_str())?;
            let rows = statement.query_map([], job_upgrade_from_row)?;
            rows.collect()
        })
    }

    pub fn list_job_upgrades(&self, job_id: &str) -> Result<Vec<JobUpgradeRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms FROM cp_job_upgrades WHERE job_id = ?1 ORDER BY created_at_ms DESC, upgrade_id DESC LIMIT 256",
            )?;
            let rows = statement.query_map([job_id], job_upgrade_from_row)?;
            rows.collect()
        })
    }

    /// Reclaim terminal upgrade rows beyond the retention window/count.
    /// Non-terminal rows are never reclaimed: they own the reconciler fence.
    pub fn prune_job_upgrades(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        let sql = format!(
            "DELETE FROM cp_job_upgrades WHERE phase IN {t} AND updated_at_ms < ?1 AND upgrade_id NOT IN (SELECT upgrade_id FROM cp_job_upgrades WHERE phase IN {t} ORDER BY updated_at_ms DESC LIMIT ?2)",
            t = TERMINAL_JOB_UPGRADE_PHASES_SQL
        );
        self.immediate_transaction(|transaction| {
            let removed = transaction
                .execute(sql.as_str(), rusqlite::params![older_than_ms, max_retained])?;
            Ok(removed)
        })
    }

    /// Take over the singleton control-plane lease when it is expired (or
    /// already ours). A takeover bumps the fencing epoch; a self-acquire only
    /// extends the TTL. Runs under BEGIN IMMEDIATE so the read-then-write is
    /// one atomic writer transition.
    pub fn try_acquire_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseAcquire, StorageError> {
        self.immediate_transaction(|transaction| {
            transaction.execute(
                "INSERT INTO cp_hub_lease (id, holder, epoch, expires_at_ms, updated_at_ms) \
                 VALUES (1, '', 0, 0, ?1) ON CONFLICT(id) DO NOTHING",
                rusqlite::params![now_ms as i64],
            )?;
            let current = transaction.query_row(
                "SELECT holder, epoch, expires_at_ms FROM cp_hub_lease WHERE id = 1",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )?;
            if current.0 == holder {
                transaction.execute(
                    "UPDATE cp_hub_lease SET expires_at_ms = ?1, updated_at_ms = ?2, \
                     advertise_url = ?3 WHERE id = 1 AND holder = ?4",
                    rusqlite::params![
                        (now_ms + ttl_ms) as i64,
                        now_ms as i64,
                        advertise_url,
                        holder
                    ],
                )?;
                return Ok(HubLeaseAcquire::Acquired {
                    epoch: current.1.max(0) as u64,
                });
            }
            if current.2 <= now_ms as i64 {
                let updated = transaction.execute(
                    "UPDATE cp_hub_lease SET holder = ?1, epoch = epoch + 1, expires_at_ms = ?2, \
                     updated_at_ms = ?3, advertise_url = ?4 WHERE id = 1 AND expires_at_ms <= ?5",
                    rusqlite::params![
                        holder,
                        (now_ms + ttl_ms) as i64,
                        now_ms as i64,
                        advertise_url,
                        now_ms as i64
                    ],
                )?;
                if updated == 1 {
                    return Ok(HubLeaseAcquire::Acquired {
                        epoch: (current.1 + 1).max(0) as u64,
                    });
                }
            }
            let snapshot = transaction.query_row(
                "SELECT holder, epoch, expires_at_ms, advertise_url FROM cp_hub_lease WHERE id = 1",
                [],
                |row| {
                    Ok(HubLeaseSnapshot {
                        holder: row.get(0)?,
                        epoch: row.get::<_, i64>(1)?.max(0) as u64,
                        expires_at_ms: row.get::<_, i64>(2)?.max(0) as u64,
                        advertise_url: row.get(3)?,
                    })
                },
            )?;
            Ok(HubLeaseAcquire::HeldByOther(snapshot))
        })
    }

    /// Extend the caller's unexpired lease; `Lost` leaves the row untouched.
    pub fn renew_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseRenew, StorageError> {
        self.immediate_transaction(|transaction| {
            let epoch = transaction
                .query_row(
                    "SELECT epoch FROM cp_hub_lease WHERE id = 1 AND holder = ?1 AND expires_at_ms > ?2",
                    rusqlite::params![holder, now_ms as i64],
                    |row| row.get::<_, i64>(0),
                )
                .optional()?;
            let Some(epoch) = epoch else {
                return Ok(HubLeaseRenew::Lost);
            };
            transaction.execute(
                "UPDATE cp_hub_lease SET expires_at_ms = ?1, updated_at_ms = ?2, \
                 advertise_url = ?3 WHERE id = 1 AND holder = ?4 AND expires_at_ms > ?5",
                rusqlite::params![
                    (now_ms + ttl_ms) as i64,
                    now_ms as i64,
                    advertise_url,
                    holder,
                    now_ms as i64
                ],
            )?;
            Ok(HubLeaseRenew::Renewed {
                epoch: epoch.max(0) as u64,
            })
        })
    }

    /// Full lease row for the standby `leader_url` hint; `None` when the
    /// table has no row (HA disabled).
    pub fn hub_lease_snapshot(&self) -> Result<Option<HubLeaseSnapshot>, StorageError> {
        self.with_connection(|connection| {
            use rusqlite::OptionalExtension;
            connection
                .query_row(
                    "SELECT holder, epoch, expires_at_ms, advertise_url FROM cp_hub_lease WHERE id = 1",
                    [],
                    |row| {
                        Ok(HubLeaseSnapshot {
                            holder: row.get(0)?,
                            epoch: row.get::<_, i64>(1)?.max(0) as u64,
                            expires_at_ms: row.get::<_, i64>(2)?.max(0) as u64,
                            advertise_url: row.get(3)?,
                        })
                    },
                )
                .optional()
        })
    }

    /// Expire the caller's unexpired lease immediately (graceful shutdown).
    /// Returns whether this caller held a live lease.
    pub fn release_hub_lease(&self, holder: &str, now_ms: u64) -> Result<bool, StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "UPDATE cp_hub_lease SET expires_at_ms = ?1, updated_at_ms = ?1 \
                 WHERE id = 1 AND holder = ?2 AND expires_at_ms > ?1",
                rusqlite::params![now_ms as i64, holder],
            )
        })
        .map(|updated| updated == 1)
    }

    /// The current lease epoch for write fencing: `None` when no lease row
    /// exists (HA disabled) — fenced commands pass through unchanged.
    pub fn current_lease_epoch(&self) -> Result<Option<u64>, StorageError> {
        self.with_connection(|connection| {
            use rusqlite::OptionalExtension;
            connection
                .query_row("SELECT epoch FROM cp_hub_lease WHERE id = 1", [], |row| {
                    row.get::<_, i64>(0)
                })
                .optional()
        })
        .map(|epoch| epoch.map(|value| value.max(0) as u64))
    }

    pub fn upsert_operation(&self, operation: PersistedOperation) -> Result<(), StorageError> {
        self.immediate_transaction(|transaction| {
            let changed = transaction.execute(
                super::UPSERT_OPERATION,
                rusqlite::params![
                    operation.operation_id,
                    operation.node_id,
                    operation.resource_id,
                    operation.operation,
                    operation.state,
                    operation.created_at_ms,
                    operation.updated_at_ms,
                    operation.operation_json,
                ],
            )?;
            if changed == 0 {
                return Err(StorageError::OperationIdCollision(operation.operation_id));
            }
            Ok(())
        })
    }

    pub fn get_operation(
        &self,
        operation_id: &str,
    ) -> Result<Option<PersistedOperation>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT operation_id, node_id, resource_id, operation, state, created_at_ms, updated_at_ms, operation_json FROM cp_operations WHERE operation_id = ?1",
                    [operation_id],
                    |row| {
                        Ok(PersistedOperation {
                            operation_id: row.get(0)?,
                            node_id: row.get(1)?,
                            resource_id: row.get(2)?,
                            operation: row.get(3)?,
                            state: row.get(4)?,
                            created_at_ms: row.get(5)?,
                            updated_at_ms: row.get(6)?,
                            operation_json: row.get(7)?,
                        })
                    },
                )
                .optional()
        })
    }

    pub fn list_operations(
        &self,
        node_id: Option<&str>,
    ) -> Result<Vec<PersistedOperation>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT operation_id, node_id, resource_id, operation, state, created_at_ms, updated_at_ms, operation_json FROM cp_operations WHERE (?1 IS NULL OR node_id = ?1) ORDER BY created_at_ms DESC, operation_id DESC LIMIT 1024",
            )?;
            let rows = statement.query_map([node_id], |row| {
                Ok(PersistedOperation {
                    operation_id: row.get(0)?,
                    node_id: row.get(1)?,
                    resource_id: row.get(2)?,
                    operation: row.get(3)?,
                    state: row.get(4)?,
                    created_at_ms: row.get(5)?,
                    updated_at_ms: row.get(6)?,
                    operation_json: row.get(7)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn list_job_start_operations(
        &self,
        resource_id: &str,
    ) -> Result<Vec<PersistedOperation>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(&super::job_start_history_sql())?;
            let rows = statement.query_map([resource_id], |row| {
                Ok(PersistedOperation {
                    operation_id: row.get(0)?,
                    node_id: row.get(1)?,
                    resource_id: row.get(2)?,
                    operation: row.get(3)?,
                    state: row.get(4)?,
                    created_at_ms: row.get(5)?,
                    updated_at_ms: row.get(6)?,
                    operation_json: row.get(7)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn upsert_job(&self, job: JobRecord) -> Result<JobRecord, StorageError> {
        self.upsert_job_attributed(job, None)
    }

    pub fn upsert_job_attributed(
        &self,
        mut job: JobRecord,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError> {
        self.immediate_transaction(|connection| {
            let current_generation = connection
                .query_row(
                    "SELECT generation FROM cp_jobs WHERE job_id = ?1",
                    [&job.job_id],
                    |row| row.get::<_, u64>(0),
                )
                .optional()?;
            job.generation = current_generation
                .map(|generation| generation.saturating_add(1))
                .unwrap_or_else(|| job.generation.max(1));
            let node_ids = serde_json::to_string(&job.node_ids).map_err(|error| {
                StorageError::Sqlite(rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
            })?;
            let changed = connection.execute(
                UPSERT_JOB_WITH_STOP_FENCE,
                rusqlite::params![
                    job.job_id,
                    job.version,
                    job.spec_json,
                    job.desired_state,
                    job.observed_state,
                    job.convergence,
                    job.generation,
                    node_ids,
                    job.checkpoint_id,
                    job.last_error,
                    job.updated_at_ms,
                    job.pause_phase,
                    job.pause_artifact_id,
                    job.pause_prev_checkpoint_id,
                    job.pause_retry_count,
                    job.paused_at_ms,
                    job.paused_by,
                    requested_by,
                ],
            )?;
            if changed == 0 {
                return Err(StorageError::JobStopUnconfirmed);
            }
            Ok(job)
        })
    }

    /// Replace a Job record only when its stored generation still matches
    /// `expected_generation`, bumping the generation on success. The
    /// upgrade/rollback handlers read the Job, await several round trips and
    /// then write: without this CAS a concurrent desired-state change that
    /// bumps the generation can be silently overwritten by the older read.
    ///
    /// The recovery pointer is not written: it belongs to the checkpoint path,
    /// which moves it without bumping the generation, so a rollback copying its
    /// earlier read back would regress recovery to a checkpoint retention may
    /// already have deleted.
    pub fn update_job_with_expected_generation(
        &self,
        job: JobRecord,
        expected_generation: u64,
    ) -> Result<JobRecord, StorageError> {
        self.update_job_with_expected_generation_attributed(job, expected_generation, None)
    }

    pub fn update_job_with_expected_generation_attributed(
        &self,
        mut job: JobRecord,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError> {
        self.immediate_transaction(|connection| {
            job.generation = expected_generation.saturating_add(1);
            let node_ids = serde_json::to_string(&job.node_ids).map_err(|error| {
                StorageError::Sqlite(rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
            })?;
            // The recovery pointer is fenced by PRESERVATION: a checkpoint
            // that lands between the caller's read and this write updated the
            // `checkpoint_id` is deliberately NOT in the SET list: the
            // recovery pointer is owned by the checkpoint path, which updates
            // it without bumping the generation (see `update_job`). A
            // conditional write that copied the caller's older read back would
            // regress recovery to a pointer retention may already have deleted.
            // The version/spec change from a rollback does not need to re-point
            // recovery: selection filters artifacts by job version and state
            // format, so preserving the newest pointer is both safe and the
            // only choice that cannot regress.
            let changed = connection.execute(
                UPDATE_JOB_VERSION_WITH_STOP_FENCE,
                rusqlite::params![
                    job.version,
                    job.spec_json,
                    job.desired_state,
                    job.observed_state,
                    job.convergence,
                    job.generation,
                    node_ids,
                    job.last_error,
                    job.updated_at_ms,
                    job.job_id,
                    expected_generation,
                    requested_by,
                ],
            )?;
            if changed == 0 {
                let current = connection
                    .query_row(
                        "SELECT generation FROM cp_jobs WHERE job_id = ?1",
                        [&job.job_id],
                        |row| row.get::<_, u64>(0),
                    )
                    .optional()?;
                if current == Some(expected_generation) {
                    return Err(StorageError::JobStopUnconfirmed);
                }
                return Err(StorageError::GenerationConflict {
                    expected: expected_generation,
                    current: current.unwrap_or(0),
                });
            }
            // Report the row as stored: the recovery pointer may have been
            // preserved from a concurrent checkpoint rather than taken from the
            // request, and the caller caches this record.
            let stored = connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    [&job.job_id],
                    row_to_job,
                )
                .optional()?;
            Ok(stored.unwrap_or(job))
        })
    }

    pub fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    [job_id],
                    row_to_job,
                )
                .optional()
        })
    }

    pub fn job_requested_by(&self, job_id: &str) -> Result<Option<String>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT requested_by FROM cp_jobs WHERE job_id = ?1",
                    [job_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()
                .map(Option::flatten)
        })
    }

    pub fn job_dispatch_snapshot(
        &self,
        job_id: &str,
    ) -> Result<Option<(JobRecord, Option<String>)>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by, requested_by FROM cp_jobs WHERE job_id = ?1",
                    [job_id],
                    |row| Ok((row_to_job(row)?, row.get::<_, Option<String>>(17)?)),
                )
                .optional()
        })
    }

    pub fn upsert_job_version(&self, record: JobVersionRecord) -> Result<(), StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "INSERT INTO cp_job_versions (job_id, version, spec_json, plan_json, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(job_id, version) DO UPDATE SET spec_json=excluded.spec_json, plan_json=excluded.plan_json",
                rusqlite::params![
                    record.job_id,
                    record.version,
                    record.spec_json,
                    record.plan_json,
                    record.created_at_ms,
                ],
            )?;
            Ok(())
        })
    }

    pub fn list_job_versions(&self, job_id: &str) -> Result<Vec<JobVersionRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT job_id, version, spec_json, plan_json, created_at_ms FROM cp_job_versions WHERE job_id = ?1 ORDER BY version DESC",
            )?;
            let rows = statement.query_map([job_id], |row| {
                Ok(JobVersionRecord {
                    job_id: row.get(0)?,
                    version: row.get(1)?,
                    spec_json: row.get(2)?,
                    plan_json: row.get(3)?,
                    created_at_ms: row.get(4)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn list_jobs(&self) -> Result<Vec<JobRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs ORDER BY updated_at_ms DESC, job_id LIMIT 4096",
            )?;
            let rows = statement.query_map([], row_to_job)?;
            rows.collect()
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn update_job(
        &self,
        job_id: &str,
        desired_state: Option<&str>,
        observed_state: Option<&str>,
        convergence: Option<&str>,
        generation: Option<u64>,
        checkpoint_id: Option<&str>,
        last_error: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "UPDATE cp_jobs SET desired_state=COALESCE(?2, desired_state), observed_state=COALESCE(?3, observed_state), convergence=COALESCE(?4, convergence), generation=COALESCE(?5, generation), checkpoint_id=COALESCE(?6, checkpoint_id), last_error=COALESCE(?7, last_error), updated_at_ms=?8 WHERE job_id=?1",
                rusqlite::params![job_id, desired_state, observed_state, convergence, generation, checkpoint_id, last_error, now_ms()],
            )?;
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    [job_id],
                    row_to_job,
                )
                .optional()
        })
    }

    /// CAS observation update: applies the observed state only while the
    /// Job's generation still equals `expected_generation`. A concurrent
    /// desired-state change or placement move must never be rolled back by a
    /// stale report — that would fence every newer observation and pin the
    /// Job in a reconciling loop.
    #[allow(clippy::too_many_arguments)]
    pub fn update_job_observation(
        &self,
        job_id: &str,
        observed_state: &str,
        convergence: &str,
        generation: u64,
        expected_generation: u64,
        checkpoint_id: Option<&str>,
        last_error: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.immediate_transaction(|connection| {
            let changed = connection.execute(
                UPDATE_JOB_OBSERVATION,
                rusqlite::params![
                    job_id,
                    observed_state,
                    convergence,
                    generation,
                    checkpoint_id,
                    last_error,
                    now_ms(),
                    expected_generation,
                ],
            )?;
            if changed == 0 {
                let current = connection
                    .query_row(
                        "SELECT generation FROM cp_jobs WHERE job_id = ?1",
                        [job_id],
                        |row| row.get::<_, u64>(0),
                    )
                    .optional()?;
                return match current {
                    Some(current) => Err(StorageError::GenerationConflict {
                        expected: expected_generation,
                        current,
                    }),
                    None => Ok(None),
                };
            }
            Ok(connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    [job_id],
                    row_to_job,
                )
                .optional()?)
        })
    }

    pub fn update_job_desired_state(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.update_job_desired_state_attributed(job_id, desired_state, expected_generation, None)
    }

    pub fn update_job_desired_state_attributed(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.immediate_transaction(|connection| {
            // `pause_phase IS NULL` fences the generic desired-state write
            // against an in-progress pause: pausing does not bump the
            // generation, so a generation-only guard would let a request that
            // read the Job before the pause began overwrite the pause intent
            // and leave the bookkeeping stale.
            let changed = connection.execute(
                UPDATE_JOB_DESIRED_STATE,
                rusqlite::params![
                    job_id,
                    desired_state,
                    expected_generation.saturating_add(1),
                    now_ms(),
                    expected_generation,
                    requested_by,
                ],
            )?;
            if changed == 0 {
                let current = connection
                    .query_row(SELECT_JOB_FOR_DESIRED_STATE, [job_id], row_to_job)
                    .optional()?;
                return resolve_unchanged_job_desired_state(
                    current,
                    desired_state,
                    expected_generation,
                );
            }
            Ok(connection
                .query_row(SELECT_JOB_FOR_DESIRED_STATE, [job_id], row_to_job)
                .optional()?)
        })
    }

    /// CAS-guarded durable pause state mutation. The guard is
    /// `(generation, pause_phase)`; see [`JobPauseUpdate`] for the field
    /// semantics. A generation bump is opt-in so that beginning a pause does
    /// not disturb the running kernel's generation (an abort then leaves the
    /// Job untouched).
    pub fn update_job_pause(
        &self,
        job_id: &str,
        update: JobPauseUpdate,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.immediate_transaction(|connection| {
            let changed = connection.execute(
                "UPDATE cp_jobs SET \
                    desired_state = COALESCE(?2, desired_state), \
                    pause_phase = CASE WHEN ?3 THEN NULL ELSE COALESCE(?4, pause_phase) END, \
                    pause_artifact_id = CASE WHEN ?3 THEN NULL ELSE COALESCE(?5, pause_artifact_id) END, \
                    pause_prev_checkpoint_id = CASE WHEN ?3 THEN NULL ELSE COALESCE(?6, pause_prev_checkpoint_id) END, \
                    pause_retry_count = CASE WHEN ?3 THEN 0 ELSE COALESCE(?7, pause_retry_count) END, \
                    paused_at_ms = CASE WHEN ?3 THEN NULL ELSE COALESCE(?8, paused_at_ms) END, \
                    paused_by = CASE WHEN ?3 THEN NULL ELSE COALESCE(?9, paused_by) END, \
                    checkpoint_id = CASE WHEN ?10 THEN ?11 ELSE checkpoint_id END, \
                    convergence = 'reconciling', \
                    generation = CASE WHEN ?12 THEN generation + 1 ELSE generation END, \
                    last_error = COALESCE(?13, last_error), \
                    requested_by = COALESCE(?17, requested_by), \
                    updated_at_ms = ?14 \
                 WHERE job_id = ?1 AND generation = ?15 AND pause_phase IS ?16 \
                   AND (?18 IS NULL OR pause_retry_count = ?18)",
                rusqlite::params![
                    job_id,
                    update.desired_state,
                    update.clear_pause,
                    update.phase,
                    update.artifact_id,
                    update.prev_checkpoint_id,
                    update.retry_count,
                    update.paused_at_ms,
                    update.paused_by,
                    update.restore_pointer,
                    update.restore_checkpoint_id,
                    update.bump_generation,
                    update.last_error,
                    now_ms(),
                    update.expected_generation,
                    update.expected_phase,
                    update.requested_by,
                    update.expected_retry_count,
                ],
            )?;
            if changed == 0 {
                let current = connection
                    .query_row(
                        "SELECT generation, pause_phase FROM cp_jobs WHERE job_id = ?1",
                        [job_id],
                        |row| Ok((row.get::<_, u64>(0)?, row.get::<_, Option<String>>(1)?)),
                    )
                    .optional()?;
                return match current {
                    None => Ok(None),
                    Some((generation, _)) if generation != update.expected_generation => {
                        Err(StorageError::GenerationConflict {
                            expected: update.expected_generation,
                            current: generation,
                        })
                    }
                    Some((_, phase)) => Err(StorageError::JobPauseConflict {
                        job_id: job_id.to_owned(),
                        expected: update.expected_phase,
                        current: phase,
                    }),
                };
            }
            Ok(connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    [job_id],
                    row_to_job,
                )
                .optional()?)
        })
    }

    pub fn upsert_job_checkpoint(&self, record: JobCheckpointRecord) -> Result<(), StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "INSERT INTO cp_job_checkpoints (job_id, job_version, checkpoint_id, kind, status, manifest_uri, format_version, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) ON CONFLICT(job_id, checkpoint_id) DO UPDATE SET job_version=excluded.job_version, status=excluded.status, manifest_uri=excluded.manifest_uri, format_version=excluded.format_version, updated_at_ms=excluded.updated_at_ms",
                rusqlite::params![
                    record.job_id,
                    record.job_version,
                    record.checkpoint_id,
                    record.kind,
                    record.status,
                    record.manifest_uri,
                    record.format_version,
                    record.created_at_ms,
                    record.updated_at_ms,
                ],
            )?;
            Ok(())
        })
    }

    pub(super) fn job_overview_commands(
        &self,
        job_id: &str,
    ) -> Result<Vec<(String, String)>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(JOB_OVERVIEW_COMMANDS_SQL)?;
            let rows = statement.query_map(
                rusqlite::params![job_id, (JOB_OVERVIEW_LIMIT + 1) as u64],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            rows.collect()
        })
    }

    pub(super) fn job_overview_cuts(
        &self,
        job_id: &str,
        version: u64,
        format: u32,
        pin: Option<&str>,
        policy_kind: &str,
        restore: Option<&str>,
    ) -> Result<Vec<JobCheckpointRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(JOB_OVERVIEW_CUTS_SQL)?;
            let rows = statement.query_map(
                rusqlite::params![
                    job_id,
                    version,
                    format,
                    (JOB_OVERVIEW_LIMIT + 1) as u64,
                    pin,
                    policy_kind,
                    restore
                ],
                |row| {
                    Ok(JobCheckpointRecord {
                        job_id: job_id.to_owned(),
                        job_version: row.get(0)?,
                        checkpoint_id: row.get(1)?,
                        kind: row.get(2)?,
                        status: row.get(3)?,
                        manifest_uri: None,
                        format_version: row.get(4)?,
                        created_at_ms: row.get(5)?,
                        updated_at_ms: row.get(6)?,
                    })
                },
            )?;
            rows.collect::<Result<Vec<_>, _>>()
        })
    }

    pub fn list_job_checkpoints(
        &self,
        job_id: &str,
    ) -> Result<Vec<JobCheckpointRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT job_id, job_version, checkpoint_id, kind, status, manifest_uri, format_version, created_at_ms, updated_at_ms FROM cp_job_checkpoints WHERE job_id = ?1 ORDER BY created_at_ms DESC, checkpoint_id DESC",
            )?;
            let rows = statement.query_map([job_id], |row| {
                Ok(JobCheckpointRecord {
                    job_id: row.get(0)?,
                    job_version: row.get(1)?,
                    checkpoint_id: row.get(2)?,
                    kind: row.get(3)?,
                    status: row.get(4)?,
                    manifest_uri: row.get(5)?,
                    format_version: row.get(6)?,
                    created_at_ms: row.get(7)?,
                    updated_at_ms: row.get(8)?,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()
        })
    }

    pub fn delete_job_checkpoint(
        &self,
        job_id: &str,
        checkpoint_id: &str,
    ) -> Result<(), StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "DELETE FROM cp_job_checkpoints WHERE job_id = ?1 AND checkpoint_id = ?2",
                rusqlite::params![job_id, checkpoint_id],
            )?;
            Ok(())
        })
    }

    fn migrate(&self) -> Result<(), StorageError> {
        let mut connection = self.connection.lock().map_err(|_| StorageError::Poisoned)?;
        connection.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS cp_nodes (
                node_id TEXT PRIMARY KEY,
                role TEXT NOT NULL DEFAULT 'compute',
                protocol_version TEXT NOT NULL DEFAULT 'v1',
                node_version TEXT NOT NULL DEFAULT 'unknown',
                state TEXT NOT NULL DEFAULT 'offline',
                capabilities_json TEXT NOT NULL DEFAULT '[]',
                labels_json TEXT NOT NULL DEFAULT '{}',
                boot_id TEXT,
                last_report_seq INTEGER,
                last_seen_at_ms INTEGER NOT NULL DEFAULT 0,
                lease_expires_at_ms INTEGER NOT NULL DEFAULT 0,
                maintenance_state TEXT NOT NULL DEFAULT 'active',
                maintenance_updated_at_ms INTEGER,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cp_jobs (
                job_id TEXT PRIMARY KEY,
                version INTEGER NOT NULL,
                spec_json TEXT NOT NULL,
                desired_state TEXT NOT NULL DEFAULT 'stopped',
                observed_state TEXT NOT NULL DEFAULT 'draft',
                convergence TEXT NOT NULL DEFAULT 'unknown',
                generation INTEGER NOT NULL DEFAULT 0,
                node_ids_json TEXT NOT NULL DEFAULT '[]',
                checkpoint_id TEXT,
                last_error TEXT,
                updated_at_ms INTEGER NOT NULL,
                pause_phase TEXT,
                pause_artifact_id TEXT,
                pause_prev_checkpoint_id TEXT,
                pause_retry_count INTEGER NOT NULL DEFAULT 0,
                paused_at_ms INTEGER,
                paused_by TEXT,
                requested_by TEXT
            );

            CREATE INDEX IF NOT EXISTS cp_jobs_updated
                ON cp_jobs(updated_at_ms DESC, job_id);

            CREATE TABLE IF NOT EXISTS cp_job_versions (
                job_id TEXT NOT NULL, version INTEGER NOT NULL, spec_json TEXT NOT NULL,
                plan_json TEXT NOT NULL, created_at_ms INTEGER NOT NULL,
                PRIMARY KEY (job_id, version)
            );
            CREATE TABLE IF NOT EXISTS cp_job_tasks (
                job_id TEXT NOT NULL, generation INTEGER NOT NULL, task_id TEXT NOT NULL,
                node_id TEXT NOT NULL, attempt_id TEXT NOT NULL, state TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL, PRIMARY KEY (job_id, generation, task_id)
            );
            CREATE TABLE IF NOT EXISTS cp_job_checkpoints (
                job_id TEXT NOT NULL, job_version INTEGER NOT NULL DEFAULT 0,
                checkpoint_id TEXT NOT NULL, kind TEXT NOT NULL,
                status TEXT NOT NULL, manifest_uri TEXT, format_version INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL, updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY (job_id, checkpoint_id)
            );

            CREATE TABLE IF NOT EXISTS cp_stream_desired (
                node_id TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                generation INTEGER NOT NULL,
                desired_state TEXT NOT NULL,
                config_version_id TEXT,
                desired_action_id TEXT,
                paused INTEGER NOT NULL DEFAULT 0,
                updated_at_ms INTEGER NOT NULL,
                updated_by TEXT,
                correlation_id TEXT,
                PRIMARY KEY (node_id, stream_id)
            );

            CREATE TABLE IF NOT EXISTS cp_stream_observed (
                node_id TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                boot_id TEXT,
                report_seq INTEGER,
                observed_generation INTEGER,
                observed_state TEXT NOT NULL,
                applied_config_version TEXT,
                last_action_id TEXT,
                active_operation_id TEXT,
                last_error_code TEXT,
                last_error_message TEXT,
                snapshot_json TEXT NOT NULL DEFAULT '{}',
                observed_at_ms INTEGER NOT NULL,
                PRIMARY KEY (node_id, stream_id)
            );

            CREATE TABLE IF NOT EXISTS cp_config_versions (
                config_version_id TEXT PRIMARY KEY,
                parent_version_id TEXT,
                content_digest TEXT NOT NULL,
                content_ref TEXT NOT NULL,
                format TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                created_by TEXT,
                correlation_id TEXT,
                FOREIGN KEY (parent_version_id)
                    REFERENCES cp_config_versions(config_version_id)
            );

            CREATE TABLE IF NOT EXISTS cp_intents (
                intent_id TEXT PRIMARY KEY,
                node_id TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                generation INTEGER NOT NULL,
                intent_type TEXT NOT NULL,
                desired_state TEXT,
                config_version_id TEXT,
                action_id TEXT,
                payload_json TEXT,
                state TEXT NOT NULL,
                convergence_state TEXT NOT NULL,
                retry_count INTEGER NOT NULL DEFAULT 0,
                next_retry_at_ms INTEGER,
                last_failure_class TEXT,
                last_failure_code TEXT,
                last_failure_message TEXT,
                superseded_by_intent_id TEXT,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                converged_at_ms INTEGER,
                actor TEXT,
                correlation_id TEXT,
                idempotency_key TEXT,
                UNIQUE (node_id, stream_id, generation),
                FOREIGN KEY (superseded_by_intent_id)
                    REFERENCES cp_intents(intent_id)
            );

            CREATE TABLE IF NOT EXISTS cp_attempts (
                attempt_id TEXT PRIMARY KEY,
                intent_id TEXT NOT NULL,
                command_id TEXT NOT NULL UNIQUE,
                node_id TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                generation INTEGER NOT NULL,
                operation TEXT NOT NULL,
                state TEXT NOT NULL,
                failure_class TEXT,
                dispatched_at_ms INTEGER,
                acknowledged_at_ms INTEGER,
                started_at_ms INTEGER,
                finished_at_ms INTEGER,
                expires_at_ms INTEGER,
                error_code TEXT,
                error_message TEXT,
                created_at_ms INTEGER NOT NULL,
                FOREIGN KEY (intent_id) REFERENCES cp_intents(intent_id)
            );

            CREATE UNIQUE INDEX IF NOT EXISTS cp_one_active_attempt
                ON cp_attempts(node_id, stream_id, generation)
                WHERE state IN ('queued', 'dispatched', 'acknowledged', 'running');

            CREATE TABLE IF NOT EXISTS cp_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                node_id TEXT,
                stream_id TEXT,
                intent_id TEXT,
                attempt_id TEXT,
                event_type TEXT NOT NULL,
                outcome TEXT NOT NULL,
                failure_class TEXT,
                message TEXT,
                generation INTEGER,
                correlation_id TEXT,
                actor TEXT,
                occurred_at_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cp_webhooks (
                webhook_id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                event_types_json TEXT NOT NULL DEFAULT '[]',
                enabled INTEGER NOT NULL DEFAULT 1,
                secret TEXT,
                created_by TEXT,
                created_at_ms INTEGER NOT NULL
            );


            CREATE TABLE IF NOT EXISTS cp_users (
                user_id TEXT PRIMARY KEY,
                display_name TEXT NOT NULL DEFAULT '',
                role TEXT NOT NULL,
                scopes_json TEXT NOT NULL DEFAULT '[]',
                disabled INTEGER NOT NULL DEFAULT 0,
                oidc_subject TEXT,
                tokens_valid_after_ms INTEGER NOT NULL DEFAULT 0,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS cp_users_oidc_subject
                ON cp_users(oidc_subject) WHERE oidc_subject IS NOT NULL;

            CREATE TABLE IF NOT EXISTS cp_credentials (
                credential_id TEXT PRIMARY KEY,
                user_id TEXT NOT NULL,
                secret_hash TEXT NOT NULL,
                label TEXT NOT NULL DEFAULT '',
                created_at_ms INTEGER NOT NULL,
                expires_at_ms INTEGER,
                last_used_at_ms INTEGER,
                revoked_at_ms INTEGER
            );
            CREATE INDEX IF NOT EXISTS cp_credentials_user
                ON cp_credentials(user_id);

            CREATE TABLE IF NOT EXISTS cp_node_credentials (
                credential_id TEXT PRIMARY KEY,
                node_id TEXT NOT NULL,
                secret_hash TEXT NOT NULL,
                label TEXT NOT NULL DEFAULT '',
                created_at_ms INTEGER NOT NULL,
                expires_at_ms INTEGER,
                last_used_at_ms INTEGER,
                revoked_at_ms INTEGER
            );
            CREATE INDEX IF NOT EXISTS cp_node_credentials_node
                ON cp_node_credentials(node_id);

            CREATE TABLE IF NOT EXISTS cp_job_edge_secrets (
                job_id TEXT NOT NULL,
                generation INTEGER NOT NULL,
                src_node TEXT NOT NULL,
                dst_node TEXT NOT NULL,
                secret_hex TEXT NOT NULL,
                PRIMARY KEY (job_id, generation, src_node, dst_node)
            );
            CREATE INDEX IF NOT EXISTS cp_job_edge_secrets_job
                ON cp_job_edge_secrets(job_id, generation);

            CREATE TABLE IF NOT EXISTS cp_sessions (
                session_hash TEXT PRIMARY KEY,
                user_id TEXT,
                principal_json TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                expires_at_ms INTEGER NOT NULL,
                revoked_at_ms INTEGER
            );
            CREATE INDEX IF NOT EXISTS cp_sessions_user
                ON cp_sessions(user_id);
            CREATE INDEX IF NOT EXISTS cp_sessions_expiry
                ON cp_sessions(expires_at_ms);

            CREATE TABLE IF NOT EXISTS cp_audit_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                actor TEXT,
                action TEXT NOT NULL,
                resource_type TEXT NOT NULL,
                resource_id TEXT,
                node_id TEXT,
                stream_id TEXT,
                correlation_id TEXT,
                outcome TEXT NOT NULL,
                failure_code TEXT,
                message TEXT,
                occurred_at_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cp_rollouts (
                rollout_id TEXT PRIMARY KEY,
                config_version_id TEXT NOT NULL,
                state TEXT NOT NULL,
                batch_size INTEGER NOT NULL,
                current_batch INTEGER NOT NULL DEFAULT 0,
                total_targets INTEGER NOT NULL,
                actor TEXT,
                correlation_id TEXT,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                revision INTEGER NOT NULL DEFAULT 0,
                FOREIGN KEY (config_version_id)
                    REFERENCES cp_config_versions(config_version_id)
            );

            CREATE TABLE IF NOT EXISTS cp_rollout_targets (
                rollout_id TEXT NOT NULL,
                node_id TEXT NOT NULL,
                ordinal INTEGER NOT NULL,
                state TEXT NOT NULL,
                attempt_id TEXT,
                error TEXT,
                observed_config_version TEXT,
                updated_at_ms INTEGER NOT NULL,
                PRIMARY KEY (rollout_id, node_id),
                FOREIGN KEY (rollout_id)
                    REFERENCES cp_rollouts(rollout_id)
            );

            CREATE TABLE IF NOT EXISTS cp_config_approval_requests (
                request_id TEXT PRIMARY KEY,
                config_version_id TEXT NOT NULL,
                targets_json TEXT NOT NULL,
                batch_size INTEGER NOT NULL,
                requester_id TEXT NOT NULL,
                status TEXT NOT NULL,
                approver_id TEXT,
                decided_at_ms INTEGER,
                rollout_id TEXT,
                correlation_id TEXT NOT NULL UNIQUE,
                expires_at_ms INTEGER NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                failure_note TEXT
            );

            CREATE INDEX IF NOT EXISTS cp_config_approval_status
                ON cp_config_approval_requests(status, created_at_ms);

            CREATE TABLE IF NOT EXISTS cp_job_upgrades (
                upgrade_id TEXT PRIMARY KEY,
                job_id TEXT NOT NULL,
                from_version INTEGER NOT NULL,
                to_version INTEGER NOT NULL,
                phase TEXT NOT NULL,
                savepoint_id TEXT,
                target_spec_json TEXT NOT NULL,
                phase_deadline_at_ms INTEGER NOT NULL,
                savepoint_retries INTEGER NOT NULL DEFAULT 0,
                verify_timeout_ms INTEGER NOT NULL DEFAULT 0,
                actor TEXT,
                correlation_id TEXT,
                last_error TEXT,
                paused_from TEXT,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cp_operations (
                operation_id TEXT PRIMARY KEY,
                node_id TEXT NOT NULL,
                resource_id TEXT NOT NULL,
                operation TEXT NOT NULL,
                state TEXT NOT NULL,
                created_at_ms INTEGER NOT NULL,
                updated_at_ms INTEGER NOT NULL,
                operation_json TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cp_outbox (
                outbox_id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_key TEXT NOT NULL UNIQUE,
                event_type TEXT NOT NULL,
                node_id TEXT NOT NULL,
                stream_id TEXT,
                intent_id TEXT,
                available_at_ms INTEGER NOT NULL,
                claimed_at_ms INTEGER,
                worker_id TEXT,
                processed_at_ms INTEGER,
                created_at_ms INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS cp_hub_lease (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                holder TEXT NOT NULL DEFAULT '',
                epoch INTEGER NOT NULL DEFAULT 0,
                expires_at_ms INTEGER NOT NULL DEFAULT 0,
                updated_at_ms INTEGER NOT NULL DEFAULT 0,
                advertise_url TEXT
            );

            CREATE INDEX IF NOT EXISTS cp_intents_due
                ON cp_intents(state, next_retry_at_ms);
            CREATE INDEX IF NOT EXISTS cp_attempts_pending
                ON cp_attempts(state, expires_at_ms);
            CREATE INDEX IF NOT EXISTS cp_events_resource
                ON cp_events(node_id, stream_id, occurred_at_ms);
            CREATE INDEX IF NOT EXISTS cp_audit_resource
                ON cp_audit_events(resource_id, occurred_at_ms);
            CREATE INDEX IF NOT EXISTS cp_rollout_targets_state
                ON cp_rollout_targets(rollout_id, state, ordinal);
            CREATE INDEX IF NOT EXISTS cp_job_upgrades_phase
                ON cp_job_upgrades(phase, created_at_ms);
            CREATE INDEX IF NOT EXISTS cp_job_upgrades_job
                ON cp_job_upgrades(job_id, created_at_ms);
            CREATE INDEX IF NOT EXISTS cp_operations_node_created
                ON cp_operations(node_id, created_at_ms DESC);
            CREATE INDEX IF NOT EXISTS cp_outbox_ready
                ON cp_outbox(processed_at_ms, available_at_ms);
            "#,
        )?;
        // Keep startup checks and ALTER atomic if two connections open an old database.
        {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            // Exclusivity is enforced by the database. Repair old duplicate
            // active rows and install the index under the SAME writer lock;
            // if index creation fails, the repair must roll back too.
            let has_upgrade_index: bool = transaction.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = 'cp_job_upgrades_active_job')",
                [],
                |row| row.get(0),
            )?;
            if !has_upgrade_index {
                transaction.execute_batch(
                    r#"
            UPDATE cp_job_upgrades
            SET phase = 'failed', paused_from = NULL,
                last_error = COALESCE(last_error || '; ', '') || 'duplicate active upgrade superseded during migration'
            WHERE phase NOT IN ('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled')
              AND upgrade_id IN (
                SELECT u.upgrade_id FROM cp_job_upgrades u
                WHERE u.phase NOT IN ('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled')
                  AND EXISTS (
                    SELECT 1 FROM cp_job_upgrades v
                    WHERE v.job_id = u.job_id
                      AND v.phase NOT IN ('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled')
                      AND (v.created_at_ms > u.created_at_ms
                           OR (v.created_at_ms = u.created_at_ms AND v.upgrade_id > u.upgrade_id))
                  )
              );
            CREATE UNIQUE INDEX IF NOT EXISTS cp_job_upgrades_active_job
                ON cp_job_upgrades(job_id)
                WHERE phase NOT IN ('succeeded', 'aborted', 'failed', 'rolled_back', 'cancelled');
                    "#,
                )?;
            }
            let has_rollout_revision = transaction
                .prepare("PRAGMA table_info(cp_rollouts)")?
                .query_map([], |row| row.get::<_, String>(1))?
                .collect::<Result<Vec<_>, _>>()?
                .iter()
                .any(|column| column == "revision");
            if !has_rollout_revision {
                transaction.execute(
                    "ALTER TABLE cp_rollouts ADD COLUMN revision INTEGER NOT NULL DEFAULT 0",
                    [],
                )?;
            }
            transaction.commit()?;
        }
        let has_idempotency_key: bool = connection
            .prepare("PRAGMA table_info(cp_intents)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?
            .iter()
            .any(|name| name == "idempotency_key");
        if !has_idempotency_key {
            connection.execute("ALTER TABLE cp_intents ADD COLUMN idempotency_key TEXT", [])?;
        }
        let has_payload_json: bool = connection
            .prepare("PRAGMA table_info(cp_intents)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?
            .iter()
            .any(|name| name == "payload_json");
        if !has_payload_json {
            connection.execute("ALTER TABLE cp_intents ADD COLUMN payload_json TEXT", [])?;
        }
        let has_node_version: bool = connection
            .prepare("PRAGMA table_info(cp_nodes)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?
            .iter()
            .any(|name| name == "node_version");
        if !has_node_version {
            connection.execute(
                "ALTER TABLE cp_nodes ADD COLUMN node_version TEXT NOT NULL DEFAULT 'unknown'",
                [],
            )?;
        }
        let node_columns: Vec<String> = connection
            .prepare("PRAGMA table_info(cp_nodes)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        if !node_columns.iter().any(|name| name == "maintenance_state") {
            connection.execute(
                "ALTER TABLE cp_nodes ADD COLUMN maintenance_state TEXT NOT NULL DEFAULT 'active'",
                [],
            )?;
        }
        if !node_columns
            .iter()
            .any(|name| name == "maintenance_updated_at_ms")
        {
            connection.execute(
                "ALTER TABLE cp_nodes ADD COLUMN maintenance_updated_at_ms INTEGER",
                [],
            )?;
        }
        if !node_columns.iter().any(|name| name == "labels_json") {
            connection.execute(
                "ALTER TABLE cp_nodes ADD COLUMN labels_json TEXT NOT NULL DEFAULT '{}'",
                [],
            )?;
        }
        let event_columns: Vec<String> = connection
            .prepare("PRAGMA table_info(cp_events)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        if !event_columns.iter().any(|name| name == "actor") {
            connection.execute("ALTER TABLE cp_events ADD COLUMN actor TEXT", [])?;
        }
        let job_columns: Vec<String> = connection
            .prepare("PRAGMA table_info(cp_jobs)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        for (column, definition) in [
            ("pause_phase", "TEXT"),
            ("pause_artifact_id", "TEXT"),
            ("pause_prev_checkpoint_id", "TEXT"),
            ("pause_retry_count", "INTEGER NOT NULL DEFAULT 0"),
            ("paused_at_ms", "INTEGER"),
            ("paused_by", "TEXT"),
            ("requested_by", "TEXT"),
        ] {
            if !job_columns.iter().any(|name| name == column) {
                connection.execute(
                    &format!("ALTER TABLE cp_jobs ADD COLUMN {column} {definition}"),
                    [],
                )?;
            }
        }
        let checkpoint_columns: Vec<String> = connection
            .prepare("PRAGMA table_info(cp_job_checkpoints)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        if !checkpoint_columns.iter().any(|name| name == "job_version") {
            // Existing checkpoints have no durable producer version. Mark them
            // incompatible (0) so they are never auto-selected for recovery.
            connection.execute(
                "ALTER TABLE cp_job_checkpoints ADD COLUMN job_version INTEGER NOT NULL DEFAULT 0",
                [],
            )?;
        }
        // Install only after legacy tables have gained job_version.
        connection.execute(
            "CREATE INDEX IF NOT EXISTS cp_job_overview_cuts
                ON cp_job_checkpoints(job_id, format_version, kind, job_version DESC,
                                      updated_at_ms DESC, created_at_ms DESC, checkpoint_id DESC)
                WHERE status = 'completed'",
            [],
        )?;
        connection.execute(
            "CREATE INDEX IF NOT EXISTS cp_job_overview_starts
                ON cp_operations(resource_id) WHERE operation = 'job_start'",
            [],
        )?;
        connection.execute(
            "CREATE INDEX IF NOT EXISTS cp_job_overview_commands
                ON cp_operations(resource_id, updated_at_ms DESC, operation_id DESC)
                WHERE operation IN ('job_start','job_stop','job_restart')",
            [],
        )?;
        let lease_columns: Vec<String> = connection
            .prepare("PRAGMA table_info(cp_hub_lease)")?
            .query_map([], |row| row.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?;
        if !lease_columns.iter().any(|name| name == "advertise_url") {
            connection.execute("ALTER TABLE cp_hub_lease ADD COLUMN advertise_url TEXT", [])?;
        }
        connection.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS cp_intents_idempotency ON cp_intents(node_id, stream_id, idempotency_key) WHERE idempotency_key IS NOT NULL",
            [],
        )?;
        Self::ensure_schema_version(&connection)?;
        Ok(())
    }

    /// Validate and stamp `PRAGMA user_version`: a database written by a
    /// newer binary is refused loudly; a fresh or equal-version database is
    /// stamped (idempotent across restarts).
    fn ensure_schema_version(connection: &Connection) -> Result<(), StorageError> {
        let stored: u32 = connection.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if stored > SCHEMA_VERSION {
            return Err(StorageError::SchemaTooNew {
                database: stored,
                binary: SCHEMA_VERSION,
            });
        }
        if stored != SCHEMA_VERSION {
            connection.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        Ok(())
    }

    pub fn table_exists(&self, name: &str) -> Result<bool, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
                    [name],
                    |_| Ok(()),
                )
                .optional()
                .map(|value| value.is_some())
        })
    }

    pub fn index_exists(&self, name: &str) -> Result<bool, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    "SELECT 1 FROM sqlite_master WHERE type = 'index' AND name = ?1",
                    [name],
                    |_| Ok(()),
                )
                .optional()
                .map(|value| value.is_some())
        })
    }

    // ---- managed identity (cp_users / cp_credentials / cp_sessions) ----

    const USER_COLUMNS: &'static str =
        "user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms";
    const CREDENTIAL_COLUMNS: &'static str =
        "credential_id, user_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms";
    const NODE_CREDENTIAL_COLUMNS: &'static str =
        "credential_id, node_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms";
    const SESSION_COLUMNS: &'static str =
        "session_hash, user_id, principal_json, created_at_ms, expires_at_ms, revoked_at_ms";

    pub fn list_users(&self) -> Result<Vec<UserRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(&format!(
                "SELECT {} FROM cp_users ORDER BY user_id",
                Self::USER_COLUMNS
            ))?;
            let rows = statement.query_map([], row_to_user)?;
            rows.collect()
        })
    }

    pub fn get_user(&self, user_id: &str) -> Result<Option<UserRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    &format!(
                        "SELECT {} FROM cp_users WHERE user_id = ?1",
                        Self::USER_COLUMNS
                    ),
                    [user_id],
                    row_to_user,
                )
                .optional()
        })
    }

    pub fn get_user_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<Option<UserRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    &format!(
                        "SELECT {} FROM cp_users WHERE oidc_subject = ?1",
                        Self::USER_COLUMNS
                    ),
                    [oidc_subject],
                    row_to_user,
                )
                .optional()
        })
    }

    /// Insert a new user without overwriting an existing row on `user_id`
    /// conflict, and atomically revoke any unbound (`user_id IS NULL`) OIDC
    /// browser sessions for its bound `oidc_subject` in the same transaction.
    /// Distinguishes primary-key conflicts (`UserAlreadyExists`) from unique
    /// OIDC subject conflicts (`OidcSubjectConflict`).
    pub fn create_user(&self, user: UserRecord) -> Result<UserRecord, StorageError> {
        self.immediate_transaction(|connection| {
            connection
                .execute(
                    "INSERT INTO cp_users (user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
                    rusqlite::params![
                        user.user_id,
                        user.display_name,
                        user.role,
                        user.scopes_json,
                        user.disabled,
                        user.oidc_subject,
                        user.tokens_valid_after_ms,
                        user.created_at_ms,
                        user.updated_at_ms,
                    ],
                )
                .map_err(map_sqlite_user_write_error)?;
            if let Some(subject) = user.oidc_subject.as_deref() {
                sqlite_delete_unbound_sessions_by_subject(connection, subject)?;
            }
            Ok(user)
        })
    }

    /// Upsert a user record and atomically revoke affected durable sessions in
    /// the same transaction whenever authorization (`role`/`scopes_json`),
    /// `oidc_subject` binding, or `disabled` status changes. Either the user
    /// mutation and all required session revocations commit together, or both
    /// roll back — eliminating partial-commit states that retries cannot heal.
    pub fn upsert_user(&self, user: UserRecord) -> Result<UserRecord, StorageError> {
        self.immediate_transaction(|connection| {
            let previous: Option<UserRecord> = connection
                .query_row(
                    &format!(
                        "SELECT {} FROM cp_users WHERE user_id = ?1",
                        Self::USER_COLUMNS
                    ),
                    [user.user_id.as_str()],
                    row_to_user,
                )
                .optional()?;
            connection
                .execute(
                    "INSERT INTO cp_users (user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) ON CONFLICT(user_id) DO UPDATE SET display_name=excluded.display_name, role=excluded.role, scopes_json=excluded.scopes_json, disabled=excluded.disabled, oidc_subject=excluded.oidc_subject, tokens_valid_after_ms=excluded.tokens_valid_after_ms, created_at_ms=excluded.created_at_ms, updated_at_ms=excluded.updated_at_ms",
                    rusqlite::params![
                        user.user_id,
                        user.display_name,
                        user.role,
                        user.scopes_json,
                        user.disabled,
                        user.oidc_subject,
                        user.tokens_valid_after_ms,
                        user.created_at_ms,
                        user.updated_at_ms,
                    ],
                )
                .map_err(map_sqlite_user_write_error)?;
            let authz_changed = previous
                .as_ref()
                .is_some_and(|p| p.role != user.role || p.scopes_json != user.scopes_json);
            let subject_changed = previous
                .as_ref()
                .is_some_and(|p| p.oidc_subject != user.oidc_subject);
            let newly_disabled = user.disabled && previous.as_ref().is_none_or(|p| !p.disabled);
            let is_new_insert = previous.is_none();
            if authz_changed || subject_changed || newly_disabled {
                connection.execute(
                    "DELETE FROM cp_sessions WHERE user_id = ?1",
                    [user.user_id.as_str()],
                )?;
            }
            if let Some(subject) = user.oidc_subject.as_deref() {
                if is_new_insert || subject_changed || authz_changed || user.disabled {
                    sqlite_delete_unbound_sessions_by_subject(connection, subject)?;
                }
            }
            if let Some(prev_subject) = previous
                .as_ref()
                .and_then(|p| p.oidc_subject.as_deref())
            {
                if subject_changed {
                    sqlite_delete_unbound_sessions_by_subject(connection, prev_subject)?;
                }
            }
            Ok(user)
        })
    }

    /// Delete a user and cascade its credentials and sessions (both bound and
    /// any unbound sessions matching its bound OIDC subject) in one
    /// transaction (SQLite foreign keys are not required for correctness).
    pub fn delete_user(&self, user_id: &str) -> Result<bool, StorageError> {
        self.immediate_transaction(|connection| {
            let oidc_subject: Option<String> = connection
                .query_row(
                    "SELECT oidc_subject FROM cp_users WHERE user_id = ?1",
                    [user_id],
                    |row| row.get(0),
                )
                .optional()?
                .flatten();
            connection.execute("DELETE FROM cp_credentials WHERE user_id = ?1", [user_id])?;
            connection.execute("DELETE FROM cp_sessions WHERE user_id = ?1", [user_id])?;
            if let Some(subject) = oidc_subject.as_deref() {
                sqlite_delete_unbound_sessions_by_subject(connection, subject)?;
            }
            let changed =
                connection.execute("DELETE FROM cp_users WHERE user_id = ?1", [user_id])?;
            Ok(changed > 0)
        })
    }

    pub fn bump_user_tokens_valid_after(
        &self,
        user_id: &str,
        valid_after_ms: u64,
    ) -> Result<Option<UserRecord>, StorageError> {
        self.immediate_transaction(|connection| {
            connection.execute(
                "UPDATE cp_users SET tokens_valid_after_ms = ?2, updated_at_ms = ?3 WHERE user_id = ?1",
                rusqlite::params![user_id, valid_after_ms, now_ms()],
            )?;
            Ok(connection
                .query_row(
                    &format!("SELECT {} FROM cp_users WHERE user_id = ?1", Self::USER_COLUMNS),
                    [user_id],
                    row_to_user,
                )
                .optional()?)
        })
    }

    pub fn list_credentials(&self, user_id: &str) -> Result<Vec<CredentialRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(&format!(
                "SELECT {} FROM cp_credentials WHERE user_id = ?1 ORDER BY created_at_ms DESC, credential_id",
                Self::CREDENTIAL_COLUMNS
            ))?;
            let rows = statement.query_map([user_id], row_to_credential)?;
            rows.collect()
        })
    }

    pub fn get_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<CredentialRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    &format!(
                        "SELECT {} FROM cp_credentials WHERE credential_id = ?1",
                        Self::CREDENTIAL_COLUMNS
                    ),
                    [credential_id],
                    row_to_credential,
                )
                .optional()
        })
    }

    pub fn create_credential(&self, record: CredentialRecord) -> Result<bool, StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "INSERT INTO cp_credentials (credential_id, user_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    record.credential_id,
                    record.user_id,
                    record.secret_hash,
                    record.label,
                    record.created_at_ms,
                    record.expires_at_ms,
                    record.last_used_at_ms,
                    record.revoked_at_ms,
                ],
            )?;
            Ok(true)
        })
    }

    /// Revoke a credential. A second revocation keeps the first timestamp.
    pub fn revoke_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.with_connection(|connection| {
            let changed = connection.execute(
                "UPDATE cp_credentials SET revoked_at_ms = COALESCE(revoked_at_ms, ?2) WHERE credential_id = ?1",
                rusqlite::params![credential_id, revoked_at_ms],
            )?;
            Ok(changed > 0)
        })
    }

    /// Atomically issue a replacement credential and revoke the previous one.
    pub fn rotate_credential(
        &self,
        record: CredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.immediate_transaction(|connection| {
            // Revoke the previous credential conditionally FIRST. The old
            // read-then-insert let two concurrent rotations both see an
            // active credential and issue two valid replacements.
            let changed = connection.execute(
                "UPDATE cp_credentials SET revoked_at_ms = ?2 WHERE credential_id = ?1 AND revoked_at_ms IS NULL",
                rusqlite::params![previous_credential_id, revoked_at_ms],
            )?;
            if changed != 1 {
                return Ok(false);
            }
            connection.execute(
                "INSERT INTO cp_credentials (credential_id, user_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    record.credential_id,
                    record.user_id,
                    record.secret_hash,
                    record.label,
                    record.created_at_ms,
                    record.expires_at_ms,
                    record.last_used_at_ms,
                    record.revoked_at_ms,
                ],
            )?;
            Ok(true)
        })
    }

    pub fn list_node_credentials(
        &self,
        node_id: &str,
    ) -> Result<Vec<NodeCredentialRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(&format!(
                "SELECT {} FROM cp_node_credentials WHERE node_id = ?1 ORDER BY created_at_ms DESC, credential_id",
                Self::NODE_CREDENTIAL_COLUMNS
            ))?;
            let rows = statement.query_map([node_id], row_to_node_credential)?;
            rows.collect()
        })
    }

    pub fn get_node_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<NodeCredentialRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    &format!(
                        "SELECT {} FROM cp_node_credentials WHERE credential_id = ?1",
                        Self::NODE_CREDENTIAL_COLUMNS
                    ),
                    [credential_id],
                    row_to_node_credential,
                )
                .optional()
        })
    }

    pub fn count_active_node_credentials(
        &self,
        node_id: &str,
        now_ms: u64,
    ) -> Result<usize, StorageError> {
        self.with_connection(|connection| {
            let count: i64 = connection.query_row(
                "SELECT COUNT(*) FROM cp_node_credentials WHERE node_id = ?1 AND revoked_at_ms IS NULL AND (expires_at_ms IS NULL OR expires_at_ms > ?2)",
                rusqlite::params![node_id, now_ms],
                |row| row.get(0),
            )?;
            Ok(count.max(0) as usize)
        })
    }

    pub fn create_node_credential(
        &self,
        record: NodeCredentialRecord,
    ) -> Result<bool, StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "INSERT INTO cp_node_credentials (credential_id, node_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    record.credential_id,
                    record.node_id,
                    record.secret_hash,
                    record.label,
                    record.created_at_ms,
                    record.expires_at_ms,
                    record.last_used_at_ms,
                    record.revoked_at_ms,
                ],
            )?;
            Ok(true)
        })
    }

    /// Revoke a node credential idempotently. Returns `None` if unknown, else
    /// `Some((updated_record, newly_revoked))`.
    pub fn revoke_node_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<Option<(NodeCredentialRecord, bool)>, StorageError> {
        self.immediate_transaction(|connection| {
            let changed = connection.execute(
                "UPDATE cp_node_credentials SET revoked_at_ms = ?2 WHERE credential_id = ?1 AND revoked_at_ms IS NULL",
                rusqlite::params![credential_id, revoked_at_ms],
            )?;
            let record = connection
                .query_row(
                    &format!(
                        "SELECT {} FROM cp_node_credentials WHERE credential_id = ?1",
                        Self::NODE_CREDENTIAL_COLUMNS
                    ),
                    [credential_id],
                    row_to_node_credential,
                )
                .optional()?;
            Ok(record.map(|record| (record, changed > 0)))
        })
    }

    pub fn rotate_node_credential(
        &self,
        record: NodeCredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.immediate_transaction(|connection| {
            let changed = connection.execute(
                "UPDATE cp_node_credentials SET revoked_at_ms = ?2 WHERE credential_id = ?1 AND revoked_at_ms IS NULL",
                rusqlite::params![previous_credential_id, revoked_at_ms],
            )?;
            if changed != 1 {
                return Ok(false);
            }
            connection.execute(
                "INSERT INTO cp_node_credentials (credential_id, node_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    record.credential_id,
                    record.node_id,
                    record.secret_hash,
                    record.label,
                    record.created_at_ms,
                    record.expires_at_ms,
                    record.last_used_at_ms,
                    record.revoked_at_ms,
                ],
            )?;
            Ok(true)
        })
    }

    pub fn list_job_edge_secrets(&self) -> Result<Vec<JobEdgeSecretRecord>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(
                "SELECT job_id, generation, src_node, dst_node, secret_hex FROM cp_job_edge_secrets ORDER BY job_id, generation, src_node, dst_node",
            )?;
            let rows = statement.query_map([], row_to_job_edge_secret)?;
            rows.collect()
        })
    }

    pub fn upsert_job_edge_secrets(
        &self,
        job_id: &str,
        generation: u64,
        records: Vec<JobEdgeSecretRecord>,
    ) -> Result<bool, StorageError> {
        self.immediate_transaction(|connection| {
            let max_secret_gen: Option<u64> = connection.query_row(
                "SELECT MAX(generation) FROM cp_job_edge_secrets WHERE job_id = ?1",
                rusqlite::params![job_id],
                |row| row.get(0),
            )?;
            let max_job_gen: Option<u64> = rusqlite::OptionalExtension::optional(
                connection.query_row(
                    "SELECT generation FROM cp_jobs WHERE job_id = ?1",
                    rusqlite::params![job_id],
                    |row| row.get(0),
                ),
            )?;
            if max_secret_gen.is_some_and(|persisted| persisted > generation)
                || max_job_gen.is_some_and(|persisted| persisted > generation)
            {
                return Ok(false);
            }
            connection.execute(
                "DELETE FROM cp_job_edge_secrets WHERE job_id = ?1 AND generation != ?2",
                rusqlite::params![job_id, generation],
            )?;
            for record in records {
                connection.execute(
                    "INSERT INTO cp_job_edge_secrets (job_id, generation, src_node, dst_node, secret_hex) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(job_id, generation, src_node, dst_node) DO NOTHING",
                    rusqlite::params![
                        record.job_id,
                        record.generation,
                        record.src_node,
                        record.dst_node,
                        record.secret_hex,
                    ],
                )?;
            }
            Ok(true)
        })
    }

    pub fn delete_job_edge_secrets(&self, job_id: &str) -> Result<(), StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "DELETE FROM cp_job_edge_secrets WHERE job_id = ?1",
                [job_id],
            )?;
            Ok(())
        })
    }

    pub fn get_session(&self, session_hash: &str) -> Result<Option<SessionRecord>, StorageError> {
        self.with_connection(|connection| {
            connection
                .query_row(
                    &format!(
                        "SELECT {} FROM cp_sessions WHERE session_hash = ?1",
                        Self::SESSION_COLUMNS
                    ),
                    [session_hash],
                    row_to_session,
                )
                .optional()
        })
    }

    pub fn upsert_session(&self, record: SessionRecord) -> Result<bool, StorageError> {
        self.with_connection(|connection| {
            connection.execute(
                "INSERT INTO cp_sessions (session_hash, user_id, principal_json, created_at_ms, expires_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(session_hash) DO UPDATE SET user_id=excluded.user_id, principal_json=excluded.principal_json, expires_at_ms=excluded.expires_at_ms, revoked_at_ms=excluded.revoked_at_ms",
                rusqlite::params![
                    record.session_hash,
                    record.user_id,
                    record.principal_json,
                    record.created_at_ms,
                    record.expires_at_ms,
                    record.revoked_at_ms,
                ],
            )?;
            Ok(true)
        })
    }

    pub fn delete_session(&self, session_hash: &str) -> Result<bool, StorageError> {
        self.with_connection(|connection| {
            let changed = connection.execute(
                "DELETE FROM cp_sessions WHERE session_hash = ?1",
                [session_hash],
            )?;
            Ok(changed > 0)
        })
    }

    pub fn delete_user_sessions(&self, user_id: &str) -> Result<usize, StorageError> {
        self.with_connection(|connection| {
            let changed =
                connection.execute("DELETE FROM cp_sessions WHERE user_id = ?1", [user_id])?;
            Ok(changed)
        })
    }

    /// Delete unbound (`user_id IS NULL`) browser sessions whose stored
    /// principal matches `oidc_subject`.
    pub fn delete_sessions_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<usize, StorageError> {
        self.immediate_transaction(|connection| {
            sqlite_delete_unbound_sessions_by_subject(connection, oidc_subject)
        })
    }

    pub fn prune_sessions(&self, now_ms: u64) -> Result<usize, StorageError> {
        self.with_connection(|connection| {
            let changed = connection.execute(
                "DELETE FROM cp_sessions WHERE expires_at_ms <= ?1 OR (revoked_at_ms IS NOT NULL AND revoked_at_ms <= ?1)",
                [now_ms],
            )?;
            Ok(changed)
        })
    }
}

fn map_sqlite_user_write_error(error: rusqlite::Error) -> StorageError {
    let text = error.to_string();
    if text.contains("UNIQUE constraint failed: cp_users.user_id") {
        StorageError::UserAlreadyExists
    } else if text.contains("UNIQUE constraint failed: cp_users.oidc_subject") {
        StorageError::OidcSubjectConflict
    } else {
        StorageError::Sqlite(error)
    }
}

fn sqlite_delete_unbound_sessions_by_subject(
    connection: &rusqlite::Connection,
    oidc_subject: &str,
) -> Result<usize, StorageError> {
    let mut statement = connection
        .prepare("SELECT session_hash, principal_json FROM cp_sessions WHERE user_id IS NULL")?;
    let hashes: Vec<String> = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|(_, principal_json)| {
            super::session_principal_matches_subject(principal_json, oidc_subject)
        })
        .map(|(hash, _)| hash)
        .collect();
    let mut deleted = 0usize;
    for hash in hashes {
        deleted += connection.execute("DELETE FROM cp_sessions WHERE session_hash = ?1", [hash])?;
    }
    Ok(deleted)
}

/// Max numeric suffix among ids carrying `prefix` — the id floor scan for
/// one namespace (non-numeric suffixes are ignored, not errors).
fn sqlite_suffix_max(
    connection: &rusqlite::Connection,
    sql: &str,
    prefix: &str,
) -> Result<u64, StorageError> {
    let mut statement = connection
        .prepare(sql)
        .map_err(|error| StorageError::Encoding(format!("id sequence floor scan: {error}")))?;
    let rows = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|error| StorageError::Encoding(format!("id sequence floor scan: {error}")))?;
    let mut max = 0u64;
    for id in rows {
        let id =
            id.map_err(|error| StorageError::Encoding(format!("id sequence floor scan: {error}")))?;
        if let Some(value) = id
            .strip_prefix(prefix)
            .and_then(|suffix| suffix.parse::<u64>().ok())
        {
            max = max.max(value);
        }
    }
    Ok(max)
}

impl SqliteBackend {
    async fn interrupt_config_delivery(
        &self,
        rollout_id: &str,
        batch: Option<u32>,
        now_ms: u64,
    ) -> Result<Option<Vec<String>>, StorageError> {
        self.immediate_transaction(|transaction| {
            let args = rusqlite::params![rollout_id, now_ms];
            let changed = match batch {
                Some(batch) => transaction.execute(
                    super::PAUSE_ROLLOUT_PARENT,
                    rusqlite::params![rollout_id, now_ms, batch],
                )?,
                None => transaction.execute(super::CANCEL_ROLLOUT_PARENT, args)?,
            };
            if changed == 0 {
                return Ok(None);
            }
            let ids = {
                let mut statement = transaction.prepare(super::ROLLOUT_ATTEMPT_IDS)?;
                let rows = statement.query_map([rollout_id], |row| row.get(0))?;
                rows.collect::<rusqlite::Result<Vec<String>>>()?
            };
            let (reason, target_sql) = match batch {
                Some(_) => ("rollout_paused", super::PAUSE_ROLLOUT_TARGETS),
                None => ("rollout_cancelled", super::CANCEL_ROLLOUT_TARGETS),
            };
            transaction.execute(
                super::RETIRE_ROLLOUT_OUTBOX,
                rusqlite::params![rollout_id, now_ms],
            )?;
            for sql in [
                super::RETIRE_ROLLOUT_ATTEMPTS,
                super::RETIRE_ROLLOUT_INTENTS,
            ] {
                transaction.execute(sql, rusqlite::params![rollout_id, now_ms, reason])?;
            }
            transaction.execute(target_sql, rusqlite::params![rollout_id, now_ms])?;
            Ok(Some(ids))
        })
    }
}

#[async_trait]
impl StorageBackend for SqliteBackend {
    async fn set_desired(&self, mutation: DesiredMutation) -> Result<IntentRecord, StorageError> {
        self.set_desired(mutation)
    }
    async fn upsert_node(&self, mutation: NodeMutation) -> Result<(), StorageError> {
        self.upsert_node(mutation)
    }
    async fn reset_observed_cursors(&self, node_id: &str) -> Result<(), StorageError> {
        self.reset_observed_cursors(node_id)
    }
    async fn set_node_maintenance(
        &self,
        mutation: NodeMaintenanceMutation,
        now_ms: u64,
    ) -> Result<bool, StorageError> {
        self.set_node_maintenance(mutation, now_ms)
    }
    async fn get_node_maintenance(&self, node_id: &str) -> Result<Option<String>, StorageError> {
        self.get_node_maintenance(node_id)
    }
    async fn id_sequence_floor(&self) -> Result<u64, StorageError> {
        let connection = self.connection.lock().map_err(|_| StorageError::Poisoned)?;
        let mut floor = sqlite_suffix_max(
            &connection,
            "SELECT intent_id FROM cp_intents WHERE intent_id LIKE 'hop-%'",
            "hop-",
        )?;
        floor = floor.max(sqlite_suffix_max(
            &connection,
            "SELECT attempt_id FROM cp_attempts WHERE attempt_id LIKE 'attempt-%'",
            "attempt-",
        )?);
        floor = floor.max(sqlite_suffix_max(
            &connection,
            "SELECT command_id FROM cp_attempts WHERE command_id LIKE 'cmd-%'",
            "cmd-",
        )?);
        // HUB_SEQUENCE also mints hop- operation ids (persisted in
        // cp_operations, not cp_intents), rollout-, approval- and
        // job-upgrade- ids. Leaving them out re-enters the counter at 1
        // after a restart: the new id collides with a durable PRIMARY KEY,
        // and upsert_operation's ON CONFLICT DO UPDATE overwrites the old
        // record.
        for (sql, prefix) in [
            (
                "SELECT operation_id FROM cp_operations WHERE operation_id LIKE 'hop-%'",
                "hop-",
            ),
            (
                "SELECT CASE WHEN json_valid(operation_json) THEN json_extract(operation_json, '$.command_id') END FROM cp_operations WHERE CASE WHEN json_valid(operation_json) THEN json_extract(operation_json, '$.command_id') END LIKE 'cmd-%'",
                "cmd-",
            ),
            (
                "SELECT rollout_id FROM cp_rollouts WHERE rollout_id LIKE 'rollout-%'",
                "rollout-",
            ),
            (
                "SELECT request_id FROM cp_config_approval_requests WHERE request_id LIKE 'approval-%'",
                "approval-",
            ),
            (
                "SELECT upgrade_id FROM cp_job_upgrades WHERE upgrade_id LIKE 'job-upgrade-%'",
                "job-upgrade-",
            ),
        ] {
            floor = floor.max(sqlite_suffix_max(&connection, sql, prefix)?);
        }
        Ok(floor)
    }
    async fn intent_counter_floor(&self) -> Result<u64, StorageError> {
        let connection = self.connection.lock().map_err(|_| StorageError::Poisoned)?;
        let mut statement = connection
            .prepare("SELECT intent_id FROM cp_intents WHERE intent_id LIKE 'intent-%'")
            .map_err(|error| StorageError::Encoding(format!("intent floor scan: {error}")))?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|error| StorageError::Encoding(format!("intent floor scan: {error}")))?;
        let mut max = 0u64;
        for id in rows {
            let id =
                id.map_err(|error| StorageError::Encoding(format!("intent floor scan: {error}")))?;
            // intent-{generation}-{counter}: the counter is the third segment.
            let parts: Vec<&str> = id.split('-').collect();
            if parts.len() == 3 && parts[0] == "intent" {
                if let Ok(counter) = parts[2].parse::<u64>() {
                    max = max.max(counter);
                }
            }
        }
        Ok(max)
    }
    async fn replace_node_labels(
        &self,
        mutation: NodeLabelsMutation,
        now_ms: u64,
    ) -> Result<Option<std::collections::BTreeMap<String, String>>, StorageError> {
        self.replace_node_labels(mutation, now_ms)
    }
    async fn get_node_labels(
        &self,
        node_id: &str,
    ) -> Result<Option<std::collections::BTreeMap<String, String>>, StorageError> {
        self.get_node_labels(node_id)
    }
    async fn list_node_labels(
        &self,
    ) -> Result<Vec<(String, std::collections::BTreeMap<String, String>)>, StorageError> {
        self.list_node_labels()
    }
    async fn replace_webhooks(
        &self,
        mutation: super::WebhookSetMutation,
        now_ms: u64,
    ) -> Result<Vec<String>, StorageError> {
        self.replace_webhooks(mutation, now_ms)
    }
    async fn list_webhooks(&self) -> Result<Vec<super::WebhookSubscription>, StorageError> {
        self.list_webhooks()
    }
    async fn pause_webhook(
        &self,
        webhook_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<bool, StorageError> {
        self.pause_webhook(webhook_id, reason, now_ms)
    }
    async fn operational_aggregates(
        &self,
        now_ms: u64,
    ) -> Result<OperationalAggregates, StorageError> {
        self.operational_aggregates(now_ms)
    }
    async fn claim_outbox(
        &self,
        worker_id: &str,
        now_ms: u64,
    ) -> Result<Option<OutboxRecord>, StorageError> {
        self.claim_outbox(worker_id, now_ms)
    }
    async fn get_desired(
        &self,
        node_id: &str,
        stream_id: &str,
    ) -> Result<Option<DesiredRecord>, StorageError> {
        self.get_desired(node_id, stream_id)
    }
    async fn stream_startup_rows(
        &self,
        node_id: &str,
    ) -> Result<Vec<super::StreamStartupRow>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(super::STREAM_STARTUP_ROWS_SQL)?;
            let rows = statement.query_map(
                rusqlite::params![node_id, super::MAX_STREAM_STARTUP_ROWS + 1],
                |row| {
                    Ok(super::StreamStartupRow {
                        stream_id: row.get(0)?,
                        generation: row.get(1)?,
                        state: row.get(2)?,
                        config_version: row.get(3)?,
                        content: row.get(4)?,
                    })
                },
            )?;
            rows.collect()
        })
    }
    async fn get_intent(&self, intent_id: &str) -> Result<Option<IntentRecord>, StorageError> {
        self.get_intent(intent_id)
    }
    async fn list_intents(&self, node_id: Option<&str>) -> Result<Vec<IntentRecord>, StorageError> {
        self.list_intents(node_id)
    }
    async fn recover_reconciliation(&self, now_ms: u64) -> Result<(), StorageError> {
        self.recover_reconciliation(now_ms)
    }
    async fn wake_node(&self, node_id: &str, now_ms: u64) -> Result<(), StorageError> {
        self.wake_node(node_id, now_ms)
    }
    async fn list_events(&self, node_id: Option<&str>) -> Result<Vec<StoredEvent>, StorageError> {
        self.list_events(node_id)
    }
    async fn prune_events(&self, retain: usize) -> Result<usize, StorageError> {
        self.prune_events(retain)
    }
    async fn prune_operation_history(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.prune_operation_history(older_than_ms, max_retained)
    }
    async fn prune_job_checkpoint_records(
        &self,
        older_than_ms: i64,
    ) -> Result<usize, StorageError> {
        self.prune_job_checkpoint_records(older_than_ms)
    }
    async fn prune_audit_events(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.prune_audit_events(older_than_ms, max_retained)
    }
    async fn prune_processed_outbox(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.prune_processed_outbox(older_than_ms, max_retained)
    }
    async fn prune_terminal_attempts(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.prune_terminal_attempts(older_than_ms, max_retained)
    }
    async fn claim_attempt(&self, intent_id: &str) -> Result<Option<AttemptRecord>, StorageError> {
        self.claim_attempt(intent_id)
    }
    async fn complete_attempt(
        &self,
        attempt_id: &str,
        state: &str,
        failure_class: Option<&str>,
    ) -> Result<(), StorageError> {
        self.complete_attempt(attempt_id, state, failure_class)
    }
    async fn mark_attempt_dispatched(
        &self,
        attempt_id: &str,
        expires_at_ms: u64,
    ) -> Result<(), StorageError> {
        self.mark_attempt_dispatched(attempt_id, expires_at_ms)
    }
    async fn expire_attempts(&self, now_ms: u64) -> Result<usize, StorageError> {
        self.expire_attempts(now_ms)
    }
    async fn record_observed(&self, mutation: ObservedMutation) -> Result<(), StorageError> {
        self.record_observed(mutation)
    }
    async fn mark_outbox_processed(&self, outbox_id: i64, now_ms: u64) -> Result<(), StorageError> {
        self.mark_outbox_processed(outbox_id, now_ms)
    }
    async fn record_audit(&self, record: AuditRecord) -> Result<i64, StorageError> {
        self.record_audit(record)
    }
    async fn list_audit(
        &self,
        resource_id: Option<&str>,
    ) -> Result<Vec<AuditRecord>, StorageError> {
        self.list_audit(resource_id)
    }
    async fn list_audit_filtered(
        &self,
        filter: AuditFilter,
    ) -> Result<Vec<AuditRecord>, StorageError> {
        self.list_audit_filtered(filter)
    }
    async fn create_rollout(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
    ) -> Result<(), StorageError> {
        self.create_rollout(rollout, targets)
    }
    async fn create_rollout_with_content(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
        content: &str,
        created_by: Option<&str>,
    ) -> Result<(), StorageError> {
        self.create_rollout_with_content(rollout, targets, content, created_by)
    }
    async fn get_rollout(&self, rollout_id: &str) -> Result<Option<RolloutRecord>, StorageError> {
        self.get_rollout(rollout_id)
    }
    async fn get_rollout_snapshot(
        &self,
        rollout_id: &str,
    ) -> Result<Option<RolloutSnapshot>, StorageError> {
        self.get_rollout_snapshot(rollout_id)
    }
    async fn list_rollout_targets(
        &self,
        rollout_id: &str,
    ) -> Result<Vec<RolloutTargetRecord>, StorageError> {
        self.list_rollout_targets(rollout_id)
    }
    async fn matching_config_publications(
        &self,
        node_id: &str,
        version_id: Option<&str>,
    ) -> Result<Vec<AppliedConfigPublication>, StorageError> {
        self.with_connection(|connection| {
            let mut statement = connection.prepare(super::APPLIED_CONFIG_PUBLICATIONS)?;
            let rows = statement.query_map((node_id, version_id), |row| {
                Ok(AppliedConfigPublication {
                    id: row.get(0)?,
                    applied_at_ms: row.get(1)?,
                })
            })?;
            rows.collect()
        })
    }
    async fn update_rollout(
        &self,
        rollout_id: &str,
        state: &str,
        current_batch: u32,
        updated_at_ms: u64,
    ) -> Result<(), StorageError> {
        self.update_rollout(rollout_id, state, current_batch, updated_at_ms)
    }
    async fn resume_rollout(&self, rollout_id: &str, now_ms: u64) -> Result<bool, StorageError> {
        self.immediate_transaction(|transaction| {
            let args = rusqlite::params![rollout_id, now_ms];
            if transaction.execute(super::RESUME_ROLLOUT_PARENT, args)? == 0 {
                return Ok(false);
            }
            transaction.execute(super::RESUME_ROLLOUT_TARGETS, args)?;
            Ok(true)
        })
    }

    async fn cancel_rollout(
        &self,
        rollout_id: &str,
        now_ms: u64,
    ) -> Result<Option<Vec<String>>, StorageError> {
        self.interrupt_config_delivery(rollout_id, None, now_ms)
            .await
    }

    async fn pause_rollout(
        &self,
        rollout_id: &str,
        batch: u32,
        now_ms: u64,
    ) -> Result<Option<Vec<String>>, StorageError> {
        self.interrupt_config_delivery(rollout_id, Some(batch), now_ms)
            .await
    }

    async fn update_rollout_target(&self, update: RolloutTargetUpdate) -> Result<(), StorageError> {
        self.update_rollout_target(update)
    }
    async fn get_config_version_content(
        &self,
        config_version_id: &str,
    ) -> Result<Option<String>, StorageError> {
        self.get_config_version_content(config_version_id)
    }
    async fn recover_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError> {
        self.recover_rollouts()
    }
    async fn list_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError> {
        self.list_rollouts()
    }
    async fn create_config_approval_request(
        &self,
        request: ConfigApprovalRequest,
    ) -> Result<(), StorageError> {
        self.create_config_approval_request(request)
    }
    async fn get_config_approval_request(
        &self,
        request_id: &str,
    ) -> Result<Option<ConfigApprovalRequest>, StorageError> {
        self.get_config_approval_request(request_id)
    }
    async fn list_config_approval_requests(
        &self,
        status: Option<&str>,
    ) -> Result<Vec<ConfigApprovalRequest>, StorageError> {
        self.list_config_approval_requests(status)
    }
    async fn begin_decide_config_approval_request(
        &self,
        request_id: &str,
        status: &str,
        approver_id: &str,
        decided_at_ms: u64,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.begin_decide_config_approval_request(
            request_id,
            status,
            approver_id,
            decided_at_ms,
            updated_at_ms,
        )
    }
    async fn complete_config_approval_request(
        &self,
        request_id: &str,
        rollout_id: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.complete_config_approval_request(request_id, rollout_id, updated_at_ms)
    }
    async fn reset_config_approval_request(
        &self,
        request_id: &str,
        failure_note: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.reset_config_approval_request(request_id, failure_note, updated_at_ms)
    }
    async fn find_rollout_by_correlation(
        &self,
        correlation_id: &str,
    ) -> Result<Option<RolloutRecord>, StorageError> {
        self.find_rollout_by_correlation(correlation_id)
    }
    async fn sweep_config_approval_requests(
        &self,
        now_ms: u64,
        terminal_older_than_ms: u64,
        max_retained: usize,
    ) -> Result<usize, StorageError> {
        self.sweep_config_approval_requests(now_ms, terminal_older_than_ms, max_retained)
    }
    async fn count_config_approval_requests(&self, status: &str) -> Result<usize, StorageError> {
        self.count_config_approval_requests(status)
    }
    async fn upsert_job_upgrade(&self, record: JobUpgradeRecord) -> Result<(), StorageError> {
        self.upsert_job_upgrade(record)
    }
    async fn transition_job_upgrade(
        &self,
        record: JobUpgradeRecord,
        expected_phase: &str,
    ) -> Result<bool, StorageError> {
        self.transition_job_upgrade(record, expected_phase)
    }
    async fn get_job_upgrade(
        &self,
        upgrade_id: &str,
    ) -> Result<Option<JobUpgradeRecord>, StorageError> {
        self.get_job_upgrade(upgrade_id)
    }
    async fn recover_job_upgrades(&self) -> Result<Vec<JobUpgradeRecord>, StorageError> {
        self.recover_job_upgrades()
    }
    async fn list_job_upgrades(&self, job_id: &str) -> Result<Vec<JobUpgradeRecord>, StorageError> {
        self.list_job_upgrades(job_id)
    }
    async fn prune_job_upgrades(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        self.prune_job_upgrades(older_than_ms, max_retained)
    }
    async fn upsert_operation(&self, operation: PersistedOperation) -> Result<(), StorageError> {
        self.upsert_operation(operation)
    }
    async fn get_operation(
        &self,
        operation_id: &str,
    ) -> Result<Option<PersistedOperation>, StorageError> {
        self.get_operation(operation_id)
    }
    async fn list_operations(
        &self,
        node_id: Option<&str>,
    ) -> Result<Vec<PersistedOperation>, StorageError> {
        self.list_operations(node_id)
    }
    async fn list_job_start_operations(
        &self,
        resource_id: &str,
    ) -> Result<Vec<PersistedOperation>, StorageError> {
        self.list_job_start_operations(resource_id)
    }
    async fn try_acquire_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseAcquire, StorageError> {
        self.try_acquire_hub_lease(holder, advertise_url, ttl_ms, now_ms)
    }
    async fn renew_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseRenew, StorageError> {
        self.renew_hub_lease(holder, advertise_url, ttl_ms, now_ms)
    }
    async fn release_hub_lease(&self, holder: &str, now_ms: u64) -> Result<bool, StorageError> {
        self.release_hub_lease(holder, now_ms)
    }
    async fn hub_lease_snapshot(&self) -> Result<Option<HubLeaseSnapshot>, StorageError> {
        self.hub_lease_snapshot()
    }
    async fn current_lease_epoch(&self) -> Result<Option<u64>, StorageError> {
        self.current_lease_epoch()
    }
    async fn begin_write_fence(&self, claimed_epoch: u64) -> Result<WriteFence, StorageError> {
        self.begin_write_fence(claimed_epoch)
    }
    async fn end_write_fence(&self) -> Result<(), StorageError> {
        self.end_write_fence()
    }
    async fn upsert_job(&self, job: JobRecord) -> Result<JobRecord, StorageError> {
        self.upsert_job(job)
    }
    async fn upsert_job_attributed(
        &self,
        job: JobRecord,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError> {
        self.upsert_job_attributed(job, requested_by)
    }
    async fn update_job_with_expected_generation(
        &self,
        job: JobRecord,
        expected_generation: u64,
    ) -> Result<JobRecord, StorageError> {
        self.update_job_with_expected_generation(job, expected_generation)
    }
    async fn update_job_with_expected_generation_attributed(
        &self,
        job: JobRecord,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError> {
        self.update_job_with_expected_generation_attributed(job, expected_generation, requested_by)
    }
    async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StorageError> {
        self.get_job(job_id)
    }
    async fn job_requested_by(&self, job_id: &str) -> Result<Option<String>, StorageError> {
        self.job_requested_by(job_id)
    }
    async fn job_dispatch_snapshot(
        &self,
        job_id: &str,
    ) -> Result<Option<(JobRecord, Option<String>)>, StorageError> {
        self.job_dispatch_snapshot(job_id)
    }
    async fn upsert_job_version(&self, record: JobVersionRecord) -> Result<(), StorageError> {
        self.upsert_job_version(record)
    }
    async fn list_job_versions(&self, job_id: &str) -> Result<Vec<JobVersionRecord>, StorageError> {
        self.list_job_versions(job_id)
    }
    async fn list_jobs(&self) -> Result<Vec<JobRecord>, StorageError> {
        self.list_jobs()
    }
    async fn update_job(
        &self,
        job_id: &str,
        desired_state: Option<&str>,
        observed_state: Option<&str>,
        convergence: Option<&str>,
        generation: Option<u64>,
        checkpoint_id: Option<&str>,
        last_error: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.update_job(
            job_id,
            desired_state,
            observed_state,
            convergence,
            generation,
            checkpoint_id,
            last_error,
        )
    }
    async fn update_job_observation(
        &self,
        job_id: &str,
        observed_state: &str,
        convergence: &str,
        generation: u64,
        expected_generation: u64,
        checkpoint_id: Option<&str>,
        last_error: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.update_job_observation(
            job_id,
            observed_state,
            convergence,
            generation,
            expected_generation,
            checkpoint_id,
            last_error,
        )
    }
    async fn update_job_desired_state(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.update_job_desired_state(job_id, desired_state, expected_generation)
    }
    async fn update_job_desired_state_attributed(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.update_job_desired_state_attributed(
            job_id,
            desired_state,
            expected_generation,
            requested_by,
        )
    }
    async fn update_job_pause(
        &self,
        job_id: &str,
        update: JobPauseUpdate,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.update_job_pause(job_id, update)
    }
    async fn list_users(&self) -> Result<Vec<UserRecord>, StorageError> {
        self.list_users()
    }
    async fn get_user(&self, user_id: &str) -> Result<Option<UserRecord>, StorageError> {
        self.get_user(user_id)
    }
    async fn get_user_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<Option<UserRecord>, StorageError> {
        self.get_user_by_oidc_subject(oidc_subject)
    }
    async fn create_user(&self, user: UserRecord) -> Result<UserRecord, StorageError> {
        self.create_user(user)
    }
    async fn upsert_user(&self, user: UserRecord) -> Result<UserRecord, StorageError> {
        self.upsert_user(user)
    }
    async fn delete_user(&self, user_id: &str) -> Result<bool, StorageError> {
        self.delete_user(user_id)
    }
    async fn bump_user_tokens_valid_after(
        &self,
        user_id: &str,
        valid_after_ms: u64,
    ) -> Result<Option<UserRecord>, StorageError> {
        self.bump_user_tokens_valid_after(user_id, valid_after_ms)
    }
    async fn list_credentials(&self, user_id: &str) -> Result<Vec<CredentialRecord>, StorageError> {
        self.list_credentials(user_id)
    }
    async fn get_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<CredentialRecord>, StorageError> {
        self.get_credential(credential_id)
    }
    async fn create_credential(&self, record: CredentialRecord) -> Result<bool, StorageError> {
        self.create_credential(record)
    }
    async fn revoke_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.revoke_credential(credential_id, revoked_at_ms)
    }
    async fn rotate_credential(
        &self,
        record: CredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.rotate_credential(record, previous_credential_id, revoked_at_ms)
    }
    async fn list_node_credentials(
        &self,
        node_id: &str,
    ) -> Result<Vec<NodeCredentialRecord>, StorageError> {
        self.list_node_credentials(node_id)
    }
    async fn get_node_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<NodeCredentialRecord>, StorageError> {
        self.get_node_credential(credential_id)
    }
    async fn count_active_node_credentials(
        &self,
        node_id: &str,
        now_ms: u64,
    ) -> Result<usize, StorageError> {
        self.count_active_node_credentials(node_id, now_ms)
    }
    async fn create_node_credential(
        &self,
        record: NodeCredentialRecord,
    ) -> Result<bool, StorageError> {
        self.create_node_credential(record)
    }
    async fn revoke_node_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<Option<(NodeCredentialRecord, bool)>, StorageError> {
        self.revoke_node_credential(credential_id, revoked_at_ms)
    }
    async fn rotate_node_credential(
        &self,
        record: NodeCredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        self.rotate_node_credential(record, previous_credential_id, revoked_at_ms)
    }
    async fn list_job_edge_secrets(&self) -> Result<Vec<JobEdgeSecretRecord>, StorageError> {
        self.list_job_edge_secrets()
    }
    async fn upsert_job_edge_secrets(
        &self,
        job_id: &str,
        generation: u64,
        records: Vec<JobEdgeSecretRecord>,
    ) -> Result<bool, StorageError> {
        self.upsert_job_edge_secrets(job_id, generation, records)
    }
    async fn delete_job_edge_secrets(&self, job_id: &str) -> Result<(), StorageError> {
        self.delete_job_edge_secrets(job_id)
    }
    async fn get_session(&self, session_hash: &str) -> Result<Option<SessionRecord>, StorageError> {
        self.get_session(session_hash)
    }
    async fn upsert_session(&self, record: SessionRecord) -> Result<bool, StorageError> {
        self.upsert_session(record)
    }
    async fn delete_session(&self, session_hash: &str) -> Result<bool, StorageError> {
        self.delete_session(session_hash)
    }
    async fn delete_user_sessions(&self, user_id: &str) -> Result<usize, StorageError> {
        self.delete_user_sessions(user_id)
    }
    async fn delete_sessions_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<usize, StorageError> {
        self.delete_sessions_by_oidc_subject(oidc_subject)
    }
    async fn prune_sessions(&self, now_ms: u64) -> Result<usize, StorageError> {
        self.prune_sessions(now_ms)
    }
    async fn upsert_job_checkpoint(&self, record: JobCheckpointRecord) -> Result<(), StorageError> {
        self.upsert_job_checkpoint(record)
    }
    async fn list_job_checkpoints(
        &self,
        job_id: &str,
    ) -> Result<Vec<JobCheckpointRecord>, StorageError> {
        self.list_job_checkpoints(job_id)
    }
    async fn delete_job_checkpoint(
        &self,
        job_id: &str,
        checkpoint_id: &str,
    ) -> Result<(), StorageError> {
        self.delete_job_checkpoint(job_id, checkpoint_id)
    }
}
