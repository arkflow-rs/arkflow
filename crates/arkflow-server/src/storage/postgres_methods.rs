fn row_to_user_pg(row: &Row<'_>) -> Result<UserRecord, StorageError> {
    Ok(UserRecord {
        user_id: row.get(0)?,
        display_name: row.get(1)?,
        role: row.get(2)?,
        scopes_json: row.get(3)?,
        disabled: row.get(4)?,
        oidc_subject: row.get(5)?,
        tokens_valid_after_ms: row.get(6)?,
        created_at_ms: row.get(7)?,
        updated_at_ms: row.get(8)?,
    })
}

fn row_to_credential_pg(row: &Row<'_>) -> Result<CredentialRecord, StorageError> {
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

fn row_to_node_credential_pg(row: &Row<'_>) -> Result<NodeCredentialRecord, StorageError> {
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

fn row_to_job_edge_secret_pg(row: &Row<'_>) -> Result<JobEdgeSecretRecord, StorageError> {
    Ok(JobEdgeSecretRecord {
        job_id: row.get(0)?,
        generation: row.get(1)?,
        src_node: row.get(2)?,
        dst_node: row.get(3)?,
        secret_hex: row.get(4)?,
    })
}

fn row_to_session_pg(row: &Row<'_>) -> Result<SessionRecord, StorageError> {
    Ok(SessionRecord {
        session_hash: row.get(0)?,
        user_id: row.get(1)?,
        principal_json: row.get(2)?,
        created_at_ms: row.get(3)?,
        expires_at_ms: row.get(4)?,
        revoked_at_ms: row.get(5)?,
    })
}

#[async_trait]
impl StorageBackend for PostgresBackend {


    async fn set_desired(&self, mutation: DesiredMutation) -> Result<IntentRecord, StorageError> {
        let now = now_ms();
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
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
                        binds![&mutation.node_id, &mutation.stream_id, idempotency_key],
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
                    ).await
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
                    binds![&mutation.node_id, &mutation.stream_id],
                    |row| row.get(0),
                ).await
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
                binds![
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
            ).await?;
            if let (Some(config_version_id), Some(payload_json)) = (
                mutation.config_version_id.as_deref(),
                mutation.payload_json.as_deref(),
            ) {
                transaction.execute(
                    "INSERT OR IGNORE INTO cp_config_versions (config_version_id, content_digest, content_ref, format, created_at_ms, created_by, correlation_id) VALUES (?1, 'inline-json', ?2, 'json', ?3, ?4, ?5)",
                    binds![
                        config_version_id,
                        payload_json,
                        now,
                        mutation.actor,
                        mutation.correlation_id,
                    ],
                ).await?;
            }
            transaction.execute(
                "INSERT INTO cp_intents (intent_id, node_id, stream_id, generation, intent_type, desired_state, config_version_id, action_id, payload_json, state, convergence_state, created_at_ms, updated_at_ms, actor, correlation_id, idempotency_key) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 'accepted', 'pending', ?10, ?10, ?11, ?12, ?13)",
                binds![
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
            ).await?;
            transaction.execute(
                "UPDATE cp_intents SET state = 'superseded', convergence_state = 'pending', superseded_by_intent_id = ?1, updated_at_ms = ?2 WHERE node_id = ?3 AND stream_id = ?4 AND state IN ('accepted', 'converging', 'retrying') AND generation < ?5",
                binds![&intent_id, now, &mutation.node_id, &mutation.stream_id, generation],
            ).await?;
            let event_key = format!("reconcile:{intent_id}:{generation}");
            transaction.execute(
                "INSERT INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) VALUES (?1, 'reconcile_intent', ?2, ?3, ?4, ?5, ?5)",
                binds![&event_key, &mutation.node_id, &mutation.stream_id, &intent_id, now],
            ).await?;
            transaction.execute(
                "INSERT INTO cp_events (node_id, stream_id, intent_id, event_type, outcome, generation, correlation_id, occurred_at_ms) VALUES (?1, ?2, ?3, 'intent_created', 'accepted', ?4, ?5, ?6)",
                binds![&mutation.node_id, &mutation.stream_id, &intent_id, generation, &mutation.correlation_id, now],
            ).await?;
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, stream_id, correlation_id, outcome, occurred_at_ms) VALUES (?1, ?2, 'stream', ?3, ?4, ?5, ?6, 'accepted', ?7)",
                binds![
                    mutation.actor,
                    intent_type,
                    format!("{}:{}", mutation.node_id, mutation.stream_id),
                    mutation.node_id,
                    mutation.stream_id,
                    mutation.correlation_id,
                    now,
                ],
            ).await?;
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
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn upsert_node(&self, mutation: NodeMutation) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "INSERT INTO cp_nodes (node_id, role, protocol_version, node_version, state, capabilities_json, boot_id, last_report_seq, last_seen_at_ms, lease_expires_at_ms, maintenance_state, maintenance_updated_at_ms, created_at_ms, updated_at_ms) VALUES (?1, 'compute', 'v1', ?2, ?3, ?4, ?5, ?6, ?7, ?8, COALESCE(?9, 'active'), ?10, ?7, ?7) ON CONFLICT(node_id) DO UPDATE SET node_version = excluded.node_version, state = excluded.state, capabilities_json = excluded.capabilities_json, boot_id = excluded.boot_id, last_report_seq = excluded.last_report_seq, last_seen_at_ms = excluded.last_seen_at_ms, lease_expires_at_ms = excluded.lease_expires_at_ms, updated_at_ms = excluded.updated_at_ms",
                binds![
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
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    /// Reset every per-stream report cursor for a node. The Agent restarts
    /// `report_seq` from 1 on each session rebuild (register), so a cursor
    /// left at the previous session's high-water mark would silently drop
    /// every new report until the node caught up to it — blinding stream
    /// convergence, configuration rollout, and reconcile for the whole
    /// previous session's duration.
    async fn reset_observed_cursors(&self, node_id: &str) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "UPDATE cp_stream_observed SET report_seq = 0 WHERE node_id = ?1",
                binds![node_id],
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn set_node_maintenance(
        &self,
        mutation: NodeMaintenanceMutation,
        now_ms: u64,
    ) -> Result<bool, StorageError> {
        let state = mutation.state.as_str();
        if !matches!(state, "active" | "draining" | "maintenance") {
            return Ok(false);
        }
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let previous: Option<String> = transaction
                .query_row(
                    "SELECT COALESCE(maintenance_state, 'active') FROM cp_nodes WHERE node_id = ?1",
                    binds![&mutation.node_id],
                    |row| row.get(0),
                ).await
                .optional()?;
            let Some(previous) = previous else { return Ok(false) };
            if previous != state {
                transaction.execute(
                    "UPDATE cp_nodes SET maintenance_state = ?1, maintenance_updated_at_ms = ?2, updated_at_ms = ?2 WHERE node_id = ?3",
                    binds![state, now_ms, mutation.node_id],
                ).await?;
                transaction.execute(
                    "INSERT INTO cp_events (node_id, event_type, outcome, message, correlation_id, actor, occurred_at_ms) VALUES (?1, 'node_maintenance_changed', 'succeeded', ?2, ?3, ?4, ?5)",
                    binds![mutation.node_id, format!("{previous}->{state}"), mutation.correlation_id, mutation.actor, now_ms],
                ).await?;
                transaction.execute(
                    "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, correlation_id, outcome, message, occurred_at_ms) VALUES (?1, 'node.maintenance', 'node', ?2, ?2, ?3, 'accepted', ?4, ?5)",
                    binds![mutation.actor, mutation.node_id, mutation.correlation_id, format!("{previous}->{state}"), now_ms],
                ).await?;
            }
            Ok(true)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn get_node_maintenance(&self, node_id: &str) -> Result<Option<String>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT COALESCE(maintenance_state, 'active') FROM cp_nodes WHERE node_id = ?1",
                    binds![node_id],
                    |row| row.get(0),
                ).await
                .optional()
        }
    }
    async fn id_sequence_floor(&self) -> Result<u64, StorageError> {
        // Max numeric suffix over every namespace the shared counter mints:
        // hop- operation ids live in cp_operations (not cp_intents), and
        // rollout-/approval-/job-upgrade- ids are persisted in their own
        // tables. An unseeded counter would re-mint a durable PRIMARY KEY
        // after a restart.
        let floor: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(suffix::bigint), 0) FROM (\
               SELECT regexp_replace(intent_id, '^[^-]*-', '') AS suffix FROM cp_intents WHERE intent_id LIKE 'hop-%' \
               UNION ALL SELECT regexp_replace(attempt_id, '^[^-]*-', '') FROM cp_attempts WHERE attempt_id LIKE 'attempt-%' \
               UNION ALL SELECT regexp_replace(command_id, '^[^-]*-', '') FROM cp_attempts WHERE command_id LIKE 'cmd-%' \
               UNION ALL SELECT regexp_replace(operation_id, '^hop-', '') FROM cp_operations WHERE operation_id LIKE 'hop-%' \
               UNION ALL SELECT substring(operation_json FROM '\"command_id\"[[:space:]]*:[[:space:]]*\"cmd-([0-9]+)\"') FROM cp_operations \
               UNION ALL SELECT regexp_replace(rollout_id, '^rollout-', '') FROM cp_rollouts WHERE rollout_id LIKE 'rollout-%' \
               UNION ALL SELECT regexp_replace(request_id, '^approval-', '') FROM cp_config_approval_requests WHERE request_id LIKE 'approval-%' \
               UNION ALL SELECT regexp_replace(upgrade_id, '^job-upgrade-', '') FROM cp_job_upgrades WHERE upgrade_id LIKE 'job-upgrade-%'\
             ) ids WHERE suffix ~ '^[0-9]+$'",
        )
        .fetch_one(self.pool())
        .await?;
        Ok(floor.max(0) as u64)
    }
    async fn intent_counter_floor(&self) -> Result<u64, StorageError> {
        // The {counter} segment of `intent-{generation}-{counter}` ids.
        let floor: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX((regexp_split_to_array(intent_id, '-'))[3]::bigint), 0) \
             FROM cp_intents WHERE intent_id ~ '^intent-[0-9]+-[0-9]+$'",
        )
        .fetch_one(self.pool())
        .await?;
        Ok(floor.max(0) as u64)
    }

    async fn replace_node_labels(
        &self,
        mutation: NodeLabelsMutation,
        now_ms: u64,
    ) -> Result<Option<std::collections::BTreeMap<String, String>>, StorageError> {
        let encoded = serde_json::to_string(&mutation.labels)
            .map_err(|error| StorageError::Encoding(format!("encode node labels: {error}")))?;
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let previous_json: Option<String> = transaction
                .query_row(
                    "SELECT labels_json FROM cp_nodes WHERE node_id = ?1",
                    binds![&mutation.node_id],
                    |row| row.get(0),
                ).await
                .optional()?;
            let Some(previous_json) = previous_json else { return Ok(None) };
            let previous = decode_node_labels(&previous_json)?;
            let summary = format!("{}->{} labels", previous.len(), mutation.labels.len());
            transaction.execute(
                "UPDATE cp_nodes SET labels_json = ?2, updated_at_ms = ?3 WHERE node_id = ?1",
                binds![mutation.node_id, encoded, now_ms],
            ).await?;
            transaction.execute(
                "INSERT INTO cp_events (node_id, event_type, outcome, message, correlation_id, actor, occurred_at_ms) VALUES (?1, 'node_labels_changed', 'succeeded', ?2, ?3, ?4, ?5)",
                binds![mutation.node_id, summary, mutation.correlation_id, mutation.actor, now_ms],
            ).await?;
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, correlation_id, outcome, message, occurred_at_ms) VALUES (?1, 'node.labels', 'node', ?2, ?2, ?3, 'accepted', ?4, ?5)",
                binds![mutation.actor, mutation.node_id, mutation.correlation_id, summary, now_ms],
            ).await?;
            Ok(Some(previous))
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    async fn list_node_labels(&self) -> Result<Vec<NodeLabels>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection
                .query_all(
                    "SELECT node_id, labels_json FROM cp_nodes",
                    binds![],
                    |row| Ok((row.get::<String>(0)?, row.get::<String>(1)?)),
                )
                .await?;
            rows.into_iter()
                .map(|(node_id, json)| Ok((node_id, decode_node_labels(&json)?)))
                .collect()
        }
    }

    async fn get_node_labels(
        &self,
        node_id: &str,
    ) -> Result<Option<std::collections::BTreeMap<String, String>>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT labels_json FROM cp_nodes WHERE node_id = ?1",
                    binds![node_id],
                    |row| row.get::<String>(0),
                ).await
                .optional()?
                .map(|json| decode_node_labels(&json))
                .transpose()
        }
    }

    async fn replace_webhooks(
        &self,
        mutation: WebhookSetMutation,
        now_ms: u64,
    ) -> Result<Vec<String>, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let mut previous: std::collections::BTreeMap<String, bool> =
                std::collections::BTreeMap::new();
            {
                let rows = transaction
                    .query_all(
                        "SELECT webhook_id, enabled FROM cp_webhooks",
                        binds![],
                        |row| Ok((row.get::<String>(0)?, row.get::<bool>(1)?)),
                    ).await?;
                for (id, enabled) in rows {
                    previous.insert(id, enabled);
                }
            }
            transaction.execute("DELETE FROM cp_webhooks", binds![]).await?;
            for subscription in &mutation.subscriptions {
                let event_types = serde_json::to_string(&subscription.event_types)
                    .map_err(|error| StorageError::Encoding(format!("encode webhook event types: {error}")))?;
                transaction.execute(
                    "INSERT INTO cp_webhooks (webhook_id, url, event_types_json, enabled, secret, created_by, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    binds![
                        subscription.id,
                        subscription.url,
                        event_types,
                        subscription.enabled,
                        subscription.secret,
                        subscription.created_by,
                        subscription.created_at_ms,
                    ],
                ).await?;
            }
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, correlation_id, outcome, message, occurred_at_ms) VALUES (?1, 'webhook.replace', 'webhook', NULL, NULL, ?2, 'accepted', ?3, ?4)",
                binds![
                    mutation.actor,
                    mutation.correlation_id,
                    format!("{} webhooks", mutation.subscriptions.len()),
                    now_ms as i64,
                ],
            ).await?;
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
                    binds![
                        format!("webhook {id} resumed"),
                        mutation.correlation_id,
                        mutation.actor,
                        now_ms as i64,
                    ],
                ).await?;
            }
            Ok(resumed)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    async fn list_webhooks(&self) -> Result<Vec<WebhookSubscription>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection
                .query_all(
                    "SELECT webhook_id, url, event_types_json, enabled, secret, created_by, created_at_ms FROM cp_webhooks ORDER BY webhook_id",
                    binds![],
                    |row| {
                        Ok((
                            row.get::<String>(0)?,
                            row.get::<String>(1)?,
                            row.get::<String>(2)?,
                            row.get::<bool>(3)?,
                            row.get::<Option<String>>(4)?,
                            row.get::<Option<String>>(5)?,
                            row.get::<i64>(6)? as u64,
                        ))
                    },
                )
                .await?;
            rows.into_iter()
                .map(|(id, url, event_types, enabled, secret, created_by, created_at_ms)| {
                    Ok(WebhookSubscription {
                        id,
                        url,
                        event_types: decode_webhook_event_types(&event_types)?,
                        enabled,
                        secret,
                        created_by,
                        created_at_ms,
                    })
                })
                .collect()
        }
    }

    async fn pause_webhook(
        &self,
        webhook_id: &str,
        reason: &str,
        now_ms: u64,
    ) -> Result<bool, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let changed = transaction
                .execute(
                    "UPDATE cp_webhooks SET enabled = FALSE WHERE webhook_id = ?1 AND enabled = TRUE",
                    binds![webhook_id],
                ).await?;
            if changed == 0 {
                return Ok(false);
            }
            transaction.execute(
                "INSERT INTO cp_events (node_id, event_type, outcome, message, correlation_id, actor, occurred_at_ms) VALUES ('hub', 'webhook.paused', 'failed', ?1, NULL, 'system', ?2)",
                binds![format!("webhook {webhook_id} paused: {reason}"), now_ms as i64],
            ).await?;
            transaction.execute(
                "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, correlation_id, outcome, message, occurred_at_ms) VALUES ('system', 'webhook.pause', 'webhook', ?1, NULL, NULL, 'accepted', ?2, ?3)",
                binds![webhook_id, reason, now_ms as i64],
            ).await?;
            Ok(true)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn claim_outbox(
        &self,
        worker_id: &str,
        now_ms: u64,
    ) -> Result<Option<OutboxRecord>, StorageError> {
        const CLAIM_LEASE_MS: u64 = 30_000;
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let candidate: Option<(i64, String, String, String, Option<String>, Option<String>)> =
                transaction
                    .query_row(
                        "SELECT o.outbox_id, o.event_key, o.event_type, o.node_id, o.stream_id, o.intent_id FROM cp_outbox o LEFT JOIN cp_nodes n ON n.node_id = o.node_id WHERE o.processed_at_ms IS NULL AND o.available_at_ms <= $1 AND (o.claimed_at_ms IS NULL OR o.claimed_at_ms < $2) AND (n.node_id IS NULL OR (n.state = 'online' AND n.lease_expires_at_ms > $1)) ORDER BY o.outbox_id LIMIT 1",
                        binds![now_ms, now_ms.saturating_sub(CLAIM_LEASE_MS)],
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
                    ).await
                    .optional()?;
            let Some((outbox_id, event_key, event_type, node_id, stream_id, intent_id)) = candidate
            else {
                return Ok(None);
            };
            let updated = transaction.execute(
                "UPDATE cp_outbox SET claimed_at_ms = ?1, worker_id = ?2 WHERE outbox_id = ?3 AND processed_at_ms IS NULL AND (claimed_at_ms IS NULL OR claimed_at_ms < ?4)",
                binds![now_ms, worker_id, outbox_id, now_ms.saturating_sub(CLAIM_LEASE_MS)],
            ).await?;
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
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn get_desired(
        &self,
        node_id: &str,
        stream_id: &str,
    ) -> Result<Option<DesiredRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT node_id, stream_id, generation, desired_state, config_version_id, desired_action_id, correlation_id FROM cp_stream_desired WHERE node_id = ?1 AND stream_id = ?2",
                    binds![node_id, stream_id],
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
                ).await
                .optional()
        }
    }


    async fn get_intent(&self, intent_id: &str) -> Result<Option<IntentRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT i.intent_id, i.node_id, i.stream_id, i.generation, i.state, i.desired_state, i.config_version_id, i.action_id, i.convergence_state, i.retry_count, i.next_retry_at_ms, i.last_failure_class, i.superseded_by_intent_id, i.created_at_ms, i.updated_at_ms, o.observed_generation, o.observed_state, (SELECT generation FROM cp_intents s WHERE s.intent_id = i.superseded_by_intent_id) FROM cp_intents i LEFT JOIN cp_stream_observed o ON o.node_id = i.node_id AND o.stream_id = i.stream_id WHERE i.intent_id = ?1",
                    binds![intent_id],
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
                ).await
                .optional()
        }
    }


    async fn list_intents(&self, node_id: Option<&str>) -> Result<Vec<IntentRecord>, StorageError> {
        let ids: Vec<String> = self
            .lease()
            .await?
            .query_all(
                &q(
                    "SELECT intent_id FROM cp_intents WHERE (?1 IS NULL OR node_id = ?1) ORDER BY created_at_ms DESC, intent_id DESC LIMIT 4096",
                ),
                binds![node_id],
                |row| row.get::<String>(0),
            )
            .await?;
        let mut intents = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(intent) = self.get_intent(&id).await? {
                intents.push(intent);
            }
        }
        Ok(intents)
    }


    async fn recover_reconciliation(&self, now_ms: u64) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "INSERT INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) SELECT 'reconcile:recovery:' || i.intent_id || ':' || ?1, 'reconcile_intent', i.node_id, i.stream_id, i.intent_id, ?1, ?1 FROM cp_intents i WHERE i.state IN ('accepted', 'converging', 'retrying') AND (i.last_failure_class IS NULL OR i.last_failure_class <> 'ambiguous') AND NOT EXISTS (SELECT 1 FROM cp_outbox o WHERE o.intent_id = i.intent_id AND o.processed_at_ms IS NULL)",
                binds![now_ms],
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn wake_node(&self, node_id: &str, now_ms: u64) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "INSERT INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) SELECT 'reconcile:register:' || i.intent_id, 'reconcile_intent', i.node_id, i.stream_id, i.intent_id, ?1, ?1 FROM cp_intents i WHERE i.node_id = ?2 AND i.state IN ('accepted', 'converging', 'retrying') AND (i.last_failure_class IS NULL OR i.last_failure_class <> 'ambiguous') AND NOT EXISTS (SELECT 1 FROM cp_outbox o WHERE o.intent_id = i.intent_id AND o.processed_at_ms IS NULL) ON CONFLICT (event_key) DO NOTHING",
                binds![now_ms, node_id],
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn list_events(&self, node_id: Option<&str>) -> Result<Vec<StoredEvent>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT event_id, node_id, stream_id, intent_id, attempt_id, event_type, outcome, failure_class, message, generation, correlation_id, occurred_at_ms, actor FROM cp_events WHERE (?1 IS NULL OR node_id = ?1) ORDER BY event_id DESC LIMIT 2048",
                ),
                binds![node_id],
                |row| {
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
            }).await?;
            Ok(rows)
        }
    }


    async fn prune_events(&self, retain: usize) -> Result<usize, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let deleted = transaction.execute(
                "DELETE FROM cp_events WHERE event_id NOT IN (SELECT event_id FROM cp_events ORDER BY event_id DESC LIMIT ?1)",
                binds![retain as i64],
            ).await?;
            Ok(deleted as usize)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn prune_operation_history(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            // Keep the newest durable start fact for each Job.  A successful
            // start can later be rewritten to NodeUnavailable with the
            // recovery_required failure class when an Agent process is
            // replaced; both forms are recovery evidence and must survive
            // operation-history retention.
            let protected = "operation = 'job_start' AND (state = 'succeeded' OR operation_json LIKE '%\"failure_class\":\"recovery_required\"%') AND NOT EXISTS (SELECT 1 FROM cp_operations newer WHERE newer.resource_id = cp_operations.resource_id AND newer.operation = 'job_start' AND (newer.state = 'succeeded' OR newer.operation_json LIKE '%\"failure_class\":\"recovery_required\"%') AND (newer.updated_at_ms > cp_operations.updated_at_ms OR (newer.updated_at_ms = cp_operations.updated_at_ms AND newer.operation_id > cp_operations.operation_id)))";
            let mut deleted = transaction.execute(
                &format!(
                    "DELETE FROM cp_operations WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') AND updated_at_ms < ?1 AND NOT ({protected})"
                ),
                binds![older_than_ms],
            ).await?;
            // Count bound: keep the newest `max_retained` terminal rows when
            // long-lived deployments accumulate faster than the age window
            // reclaims them.
            deleted += transaction.execute(
                &format!(
                    "DELETE FROM cp_operations WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') AND operation_id NOT IN (SELECT operation_id FROM cp_operations WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') ORDER BY updated_at_ms DESC, operation_id DESC LIMIT ?1) AND NOT ({protected})"
                ),
                binds![max_retained],
            ).await?;
            Ok(deleted as usize)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn prune_job_checkpoint_records(&self, older_than_ms: i64) -> Result<usize, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let deleted = transaction.execute(
                "DELETE FROM cp_job_checkpoints WHERE status IN ('pending', 'failed') AND updated_at_ms < ?1",
                binds![older_than_ms],
            ).await?;
            Ok(deleted as usize)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    /// Reclaim audit history by age and count bound. Recent records within
    /// both bounds always survive; the trail stays queryable but bounded.
    async fn prune_audit_events(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let mut deleted = transaction.execute(
                "DELETE FROM cp_audit_events WHERE occurred_at_ms < ?1",
                binds![older_than_ms],
            ).await?;
            deleted += transaction.execute(
                "DELETE FROM cp_audit_events WHERE event_id NOT IN (SELECT event_id FROM cp_audit_events ORDER BY event_id DESC LIMIT ?1)",
                binds![max_retained],
            ).await?;
            Ok(deleted as usize)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    /// Reclaim processed outbox rows by age and count bound. Rows still
    /// awaiting processing (pending or claimed) are never reclaimed.
    async fn prune_processed_outbox(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let mut deleted = transaction.execute(
                "DELETE FROM cp_outbox WHERE processed_at_ms IS NOT NULL AND processed_at_ms < ?1",
                binds![older_than_ms],
            ).await?;
            deleted += transaction.execute(
                "DELETE FROM cp_outbox WHERE processed_at_ms IS NOT NULL AND outbox_id NOT IN (SELECT outbox_id FROM cp_outbox WHERE processed_at_ms IS NOT NULL ORDER BY processed_at_ms DESC, outbox_id DESC LIMIT ?1)",
                binds![max_retained],
            ).await?;
            Ok(deleted as usize)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    /// Reclaim terminal Attempt records by age and count bound. Active
    /// attempts are protected by both the state predicate and the
    /// `cp_one_active_attempt` unique index.
    async fn prune_terminal_attempts(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let mut deleted = transaction.execute(
                "DELETE FROM cp_attempts WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') AND COALESCE(finished_at_ms, created_at_ms) < ?1",
                binds![older_than_ms],
            ).await?;
            deleted += transaction.execute(
                "DELETE FROM cp_attempts WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') AND attempt_id NOT IN (SELECT attempt_id FROM cp_attempts WHERE state NOT IN ('queued', 'dispatched', 'acknowledged', 'running') ORDER BY COALESCE(finished_at_ms, created_at_ms) DESC, attempt_id DESC LIMIT ?1)",
                binds![max_retained],
            ).await?;
            Ok(deleted as usize)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    #[allow(clippy::type_complexity)]
    async fn claim_attempt(&self, intent_id: &str) -> Result<Option<AttemptRecord>, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            if let Some(attempt) = transaction
                .query_row(
                    "SELECT a.attempt_id, a.intent_id, a.command_id, a.state, a.failure_class, a.node_id, a.stream_id, a.generation, a.operation, i.action_id, i.config_version_id, i.intent_type, COALESCE(i.payload_json, cv.content_ref) FROM cp_attempts a JOIN cp_intents i ON i.intent_id = a.intent_id LEFT JOIN cp_config_versions cv ON cv.config_version_id = i.config_version_id WHERE a.intent_id = ?1 AND a.state IN ('queued', 'dispatched', 'acknowledged', 'running') ORDER BY a.created_at_ms DESC LIMIT 1",
                    binds![intent_id],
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
                ).await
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
                    binds![intent_id],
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
                ).await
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
                binds![
                    attempt_id,
                    intent_id,
                    command_id,
                    node_id,
                    stream_id,
                    generation,
                    operation,
                    now,
                ],
            ).await?;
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
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn complete_attempt(
        &self,
        attempt_id: &str,
        state: &str,
        failure_class: Option<&str>,
    ) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let attempt: Option<(String, String, String, u64)> = transaction
                .query_row(
                    "SELECT intent_id, node_id, stream_id, generation FROM cp_attempts WHERE attempt_id = ?1",
                    binds![attempt_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                ).await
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
                binds![state, failure_class, terminal, now_ms(), attempt_id],
            ).await?;
            // Duplicate terminal reports must not repeat the accounting.
            if attempt_updated == 0 {
                return Ok(());
            }
            if terminal {
                match failure_class {
                    Some("temporary_execution") | Some("transport") | Some("node_unavailable") => {
                        // Exponential re-dispatch backoff (polish-console-fixes):
                        // double per prior retry, capped at 60s — the fixed 1s
                        // cadence burned attempts and flooded the audit trail.
                        let prior_retries: i64 = transaction
                            .query_row(
                                "SELECT retry_count FROM cp_intents WHERE intent_id = ?1",
                                binds![intent_id],
                                |row| row.get(0),
                            ).await
                            .optional()?
                            .unwrap_or(0);
                        let retry_at = now_ms()
                            + 1_000u64.saturating_mul(
                                1u64 << prior_retries.clamp(0, 6) as u32,
                            )
                            .min(60_000);
                        let intent_updated = transaction.execute(
                            "UPDATE cp_intents SET state = 'retrying', convergence_state = 'degraded', retry_count = retry_count + 1, next_retry_at_ms = ?1, last_failure_class = ?2, updated_at_ms = ?1 WHERE intent_id = ?3 AND state IN ('accepted', 'converging', 'retrying')",
                            binds![retry_at, failure_class, intent_id],
                        ).await?;
                        if intent_updated == 1 {
                            let event_key = format!("reconcile:retry:{attempt_id}");
                            transaction.execute(
                                "INSERT INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) VALUES (?1, 'retry_intent', ?2, ?3, ?4, ?5, ?5) ON CONFLICT (event_key) DO NOTHING",
                                binds![event_key, node_id, stream_id, intent_id, retry_at],
                            ).await?;
                        }
                    }
                    Some("stale_generation") => {
                        transaction.execute(
                            "UPDATE cp_intents SET state = 'superseded', convergence_state = 'degraded', last_failure_class = ?1, updated_at_ms = ?2 WHERE intent_id = ?3 AND state IN ('accepted', 'converging', 'retrying')",
                            binds![failure_class, now_ms(), intent_id],
                        ).await?;
                    }
                    Some("ambiguous") => {
                        transaction.execute(
                            "UPDATE cp_intents SET state = 'converging', convergence_state = 'degraded', next_retry_at_ms = NULL, last_failure_class = ?1, updated_at_ms = ?2 WHERE intent_id = ?3 AND state IN ('accepted', 'converging', 'retrying')",
                            binds![failure_class, now_ms(), intent_id],
                        ).await?;
                    }
                    Some(_) if state != "succeeded" => {
                        transaction.execute(
                            "UPDATE cp_intents SET state = 'blocked', convergence_state = 'blocked', last_failure_class = ?1, updated_at_ms = ?2 WHERE intent_id = ?3 AND state IN ('accepted', 'converging', 'retrying')",
                            binds![failure_class, now_ms(), intent_id],
                        ).await?;
                    }
                    None if state != "succeeded" => {
                        transaction.execute(
                            "UPDATE cp_intents SET state = 'blocked', convergence_state = 'blocked', updated_at_ms = ?1 WHERE intent_id = ?2 AND state IN ('accepted', 'converging', 'retrying')",
                            binds![now_ms(), intent_id],
                        ).await?;
                    }
                    _ => {}
                }
            }
            transaction.execute(
                "INSERT INTO cp_events (node_id, stream_id, intent_id, attempt_id, event_type, outcome, failure_class, generation, occurred_at_ms) VALUES (?1, ?2, ?3, ?4, 'attempt_completed', ?5, ?6, ?7, ?8)",
                binds![
                    node_id,
                    stream_id,
                    intent_id,
                    attempt_id,
                    state,
                    failure_class,
                    _generation,
                    now_ms(),
                ],
            ).await?;
            Ok(())
            }.await;
            // A failed body must not commit the half-applied attempt/intent
            // changes (the event INSERT is the last step). Mirrors the other
            // hand-written transactions in this file.
            if __ret.is_err() {
                drop(transaction);
                return __ret;
            }
            transaction.commit().await?;
            __ret
        }
    }

    async fn mark_attempt_dispatched(
        &self,
        attempt_id: &str,
        expires_at_ms: u64,
    ) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "UPDATE cp_attempts SET state = 'dispatched', dispatched_at_ms = ?1, expires_at_ms = ?2 WHERE attempt_id = ?3 AND state = 'queued'",
                binds![now_ms(), expires_at_ms, attempt_id],
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn expire_attempts(&self, now_ms: u64) -> Result<usize, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let expired: Vec<(String, String, String, String)> = transaction
                .query_all(
                    &q(
                        "SELECT attempt_id, intent_id, node_id, stream_id FROM cp_attempts WHERE state IN ('queued', 'dispatched', 'acknowledged', 'running') AND expires_at_ms IS NOT NULL AND expires_at_ms <= ?1",
                    ),
                    binds![now_ms],
                    |row| {
                        Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                    },
                )
                .await?;
            for (attempt_id, intent_id, node_id, stream_id) in &expired {
                transaction.execute(
                    "UPDATE cp_attempts SET state = 'ambiguous', failure_class = 'ambiguous', finished_at_ms = ?1 WHERE attempt_id = ?2 AND state IN ('queued', 'dispatched', 'acknowledged', 'running')",
                    binds![now_ms, attempt_id],
                ).await?;
                transaction.execute(
                    "UPDATE cp_intents SET state = 'converging', convergence_state = 'degraded', next_retry_at_ms = NULL, last_failure_class = 'ambiguous', updated_at_ms = ?1 WHERE intent_id = ?2 AND state IN ('accepted', 'converging', 'retrying')",
                    binds![now_ms, intent_id],
                ).await?;
                transaction.execute(
                    "INSERT INTO cp_events (node_id, stream_id, intent_id, event_type, outcome, failure_class, message, occurred_at_ms) VALUES (?1, ?2, ?3, 'attempt_expired', 'ambiguous', 'ambiguous', 'Attempt lease expired; waiting for a fresh observed report', ?4)",
                    binds![node_id, stream_id, intent_id, now_ms],
                ).await?;
            }
            Ok(expired.len())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn record_observed(&self, mutation: ObservedMutation) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let current: Option<(Option<String>, u64)> = transaction
                .query_row(
                    "SELECT boot_id, COALESCE(report_seq, 0) FROM cp_stream_observed WHERE node_id = ?1 AND stream_id = ?2",
                    binds![&mutation.node_id, &mutation.stream_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                ).await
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
                binds![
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
            ).await?;
            transaction.execute(
                "INSERT INTO cp_events (node_id, stream_id, event_type, outcome, message, generation, occurred_at_ms) VALUES (?1, ?2, 'observed_report', ?3, ?4, ?5, ?6)",
                binds![
                    mutation.node_id,
                    mutation.stream_id,
                    mutation.observed_state,
                    mutation.last_error_message,
                    mutation.observed_generation,
                    now,
                ],
            ).await?;
            let desired: Option<(u64, String, Option<String>, Option<String>)> = transaction
                .query_row(
                    "SELECT generation, desired_state, config_version_id, desired_action_id FROM cp_stream_desired WHERE node_id = ?1 AND stream_id = ?2",
                    binds![&mutation.node_id, &mutation.stream_id],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                ).await
                .optional()?;
            if let Some((generation, desired_state, desired_config, desired_action_id)) = desired {
                let config_matches = desired_config
                    .as_deref()
                    .is_none_or(|version| Some(version) == mutation.config_version_id.as_deref());
                let action_matches = desired_action_id
                    .as_deref()
                    .is_none_or(|action_id| Some(action_id) == mutation.action_id.as_deref());
                let affected_streams_converged = if mutation.stream_id == "__configuration__" {
                    let blockers = transaction
                        .query_row(
                            "SELECT COUNT(*) FROM cp_stream_desired d LEFT JOIN cp_stream_observed o ON o.node_id = d.node_id AND o.stream_id = d.stream_id WHERE d.node_id = ?1 AND d.stream_id <> '__configuration__' AND (o.stream_id IS NULL OR o.observed_generation <> d.generation OR o.observed_state <> d.desired_state OR o.applied_config_version IS NULL OR o.applied_config_version <> ?2)",
                            binds![mutation.node_id, mutation.config_version_id],
                            |row| row.get::<i64>(0),
                        )
                        .await
                        .required()?;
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
                        binds![now, mutation.node_id, mutation.stream_id, generation],
                    ).await?;
                    transaction.execute(
                        "UPDATE cp_attempts SET state = 'succeeded', finished_at_ms = ?1 WHERE node_id = ?2 AND stream_id = ?3 AND generation = ?4 AND state IN ('queued', 'dispatched', 'acknowledged', 'running')",
                        binds![now, mutation.node_id, mutation.stream_id, generation],
                    ).await?;
                    let intent_id: Option<String> = transaction
                        .query_row(
                            "SELECT intent_id FROM cp_intents WHERE node_id = ?1 AND stream_id = ?2 AND generation = ?3 ORDER BY created_at_ms DESC LIMIT 1",
                            binds![mutation.node_id, mutation.stream_id, generation],
                            |row| row.get(0),
                        ).await
                        .optional()?;
                    transaction.execute(
                        "INSERT INTO cp_events (node_id, stream_id, intent_id, event_type, outcome, generation, occurred_at_ms) VALUES (?1, ?2, ?3, 'intent_converged', 'converged', ?4, ?5)",
                        binds![mutation.node_id, mutation.stream_id, intent_id, generation, now],
                    ).await?;
                } else if mutation.stream_id == "__configuration__"
                    && mutation.observed_generation == Some(generation)
                    && desired_state == mutation.observed_state
                    && config_matches
                    && action_matches
                {
                    transaction.execute(
                        "UPDATE cp_intents SET state = 'converging', convergence_state = 'applying', updated_at_ms = ?1 WHERE node_id = ?2 AND stream_id = ?3 AND generation = ?4 AND state IN ('accepted', 'converging', 'retrying')",
                        binds![now, mutation.node_id, mutation.stream_id, generation],
                    ).await?;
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
                "INSERT INTO cp_outbox (event_key, event_type, node_id, stream_id, intent_id, available_at_ms, created_at_ms) SELECT ?1, 'reconcile_intent', d.node_id, d.stream_id, i.intent_id, ?2, ?2 FROM cp_stream_desired d JOIN cp_intents i ON i.node_id = d.node_id AND i.stream_id = d.stream_id AND i.generation = d.generation WHERE d.node_id = ?3 AND d.stream_id = ?4 AND i.state IN ('accepted', 'converging', 'retrying') AND NOT EXISTS (SELECT 1 FROM cp_outbox o WHERE o.intent_id = i.intent_id AND o.processed_at_ms IS NULL) ON CONFLICT (event_key) DO NOTHING",
                binds![wake_key, now, mutation.node_id, mutation.stream_id],
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn mark_outbox_processed(&self, outbox_id: i64, now_ms: u64) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "UPDATE cp_outbox SET processed_at_ms = ?1 WHERE outbox_id = ?2 AND processed_at_ms IS NULL",
                binds![now_ms, outbox_id],
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn record_audit(&self, record: AuditRecord) -> Result<i64, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            // PostgreSQL reads the identity directly from the insert
            // (SQLite keeps its last_insert_rowid body): a post-hoc SELECT
            // has no unique predicate — NULL node ids never match and
            // concurrent-shape rows could alias.
            let event_id = transaction
                .query_row(
                    "INSERT INTO cp_audit_events (actor, action, resource_type, resource_id, node_id, stream_id, correlation_id, outcome, failure_code, message, occurred_at_ms, sample_count) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12) RETURNING event_id",
                    binds![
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
                        record.sample_count,
                    ],
                    |row| row.get::<i64>(0),
                )
                .await
                .required()?;
            Ok(event_id)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn list_audit(&self, resource_id: Option<&str>) -> Result<Vec<AuditRecord>, StorageError> {
        self.list_audit_filtered(AuditFilter {
            resource_id: resource_id.map(str::to_owned),
            ..Default::default()
        }).await
    }

    async fn list_audit_filtered(&self, filter: AuditFilter) -> Result<Vec<AuditRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT event_id, actor, action, resource_type, resource_id, node_id, stream_id, correlation_id, outcome, failure_code, message, occurred_at_ms, sample_count FROM cp_audit_events WHERE (?1 IS NULL OR resource_id = ?1) AND (?2 IS NULL OR actor = ?2) AND (?3 IS NULL OR action = ?3) AND (?6 IS NULL OR outcome = ?6) AND (?4 IS NULL OR occurred_at_ms >= ?4) AND (?5 IS NULL OR occurred_at_ms <= ?5) ORDER BY event_id DESC LIMIT 1024",
                ),
                binds![filter.resource_id.as_deref(), filter.actor.as_deref(), filter.action.as_deref(), filter.from_ms, filter.to_ms, filter.outcome.as_deref()],
                |row| {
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
                    sample_count: row.get::<i64>(12)?.max(1) as u64,
                })
            }).await?;
            Ok(rows)
        }
    }

    async fn summarize_audit(
        &self,
        from_ms: Option<i64>,
        to_ms: Option<i64>,
    ) -> Result<Vec<AuditSummaryRow>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT action, outcome, failure_code, SUM(sample_count) FROM cp_audit_events WHERE (?1 IS NULL OR occurred_at_ms >= ?1) AND (?2 IS NULL OR occurred_at_ms <= ?2) GROUP BY action, outcome, failure_code ORDER BY SUM(sample_count) DESC, action ASC LIMIT 1024",
                ),
                binds![from_ms, to_ms],
                |row| {
                    Ok(AuditSummaryRow {
                        action: row.get(0)?,
                        outcome: row.get(1)?,
                        failure_code: row.get(2)?,
                        count: row.get::<i64>(3)?.max(0) as u64,
                    })
                },
            ).await?;
            Ok(rows)
        }
    }

    async fn update_audit_sample(
        &self,
        event_id: i64,
        message: Option<String>,
        occurred_at_ms: u64,
    ) -> Result<(), StorageError> {
        {
            let mut connection = self.lease().await?;
            connection.execute(
                &q("UPDATE cp_audit_events SET message = ?1, occurred_at_ms = ?2, sample_count = sample_count + 1 WHERE event_id = ?3"),
                binds![message, occurred_at_ms, event_id],
            ).await?;
            Ok(())
        }
    }


    async fn create_rollout(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
    ) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "INSERT INTO cp_rollouts (rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                binds![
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
            ).await?;
            for target in targets {
                transaction.execute(
                    "INSERT INTO cp_rollout_targets (rollout_id, node_id, ordinal, state, attempt_id, error, observed_config_version, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    binds![
                        target.rollout_id,
                        target.node_id,
                        target.ordinal,
                        target.state,
                        target.attempt_id,
                        target.error,
                        target.observed_config_version,
                        target.updated_at_ms,
                    ],
                ).await?;
            }
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn create_rollout_with_content(
        &self,
        rollout: RolloutRecord,
        targets: Vec<RolloutTargetRecord>,
        content: &str,
        created_by: Option<&str>,
    ) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "INSERT OR IGNORE INTO cp_config_versions (config_version_id, content_digest, content_ref, format, created_at_ms, created_by) VALUES (?1, 'inline-json', ?2, 'json', ?3, ?4)",
                binds![
                    rollout.config_version_id,
                    content,
                    rollout.created_at_ms,
                    created_by,
                ],
            ).await?;
            transaction.execute(
                "INSERT INTO cp_rollouts (rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                binds![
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
            ).await?;
            for target in targets {
                transaction.execute(
                    "INSERT INTO cp_rollout_targets (rollout_id, node_id, ordinal, state, attempt_id, error, observed_config_version, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                    binds![
                        target.rollout_id,
                        target.node_id,
                        target.ordinal,
                        target.state,
                        target.attempt_id,
                        target.error,
                        target.observed_config_version,
                        target.updated_at_ms,
                    ],
                ).await?;
            }
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn get_rollout(&self, rollout_id: &str) -> Result<Option<RolloutRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms FROM cp_rollouts WHERE rollout_id = ?1",
                    binds![rollout_id],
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
                        })
                    },
                ).await
                .optional()
        }
    }


    async fn list_rollout_targets(
        &self,
        rollout_id: &str,
    ) -> Result<Vec<RolloutTargetRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT rollout_id, node_id, ordinal, state, attempt_id, error, observed_config_version, updated_at_ms FROM cp_rollout_targets WHERE rollout_id = ?1 ORDER BY ordinal, node_id",
                ),
                binds![rollout_id],
                |row| {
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
            }).await?;
            Ok(rows)
        }
    }


    async fn update_rollout(
        &self,
        rollout_id: &str,
        state: &str,
        current_batch: u32,
        updated_at_ms: u64,
    ) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "UPDATE cp_rollouts SET state = ?1, current_batch = ?2, updated_at_ms = ?3 WHERE rollout_id = ?4",
                binds![state, current_batch, updated_at_ms, rollout_id],
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn resume_rollout(&self, rollout_id: &str, now_ms: u64) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let changed = transaction
            .execute(super::RESUME_ROLLOUT_PARENT, binds![rollout_id, now_ms])
            .await? > 0;
        if changed {
            transaction
                .execute(super::RESUME_ROLLOUT_TARGETS, binds![rollout_id, now_ms])
                .await?;
        }
        transaction.commit().await?;
        Ok(changed)
    }


    async fn cancel_rollout(
        &self,
        rollout_id: &str,
        now_ms: u64,
    ) -> Result<Option<Vec<String>>, StorageError> {
        let mut transaction = self.begin().await?;
        if transaction
            .execute(super::CANCEL_ROLLOUT_PARENT, binds![rollout_id, now_ms])
            .await? == 0
        {
            transaction.commit().await?;
            return Ok(None);
        }
        let ids = transaction
            .query_all(super::ROLLOUT_ATTEMPT_IDS, binds![rollout_id], |row| row.get(0))
            .await?;
        for sql in [
            super::CANCEL_ROLLOUT_OUTBOX,
            super::CANCEL_ROLLOUT_ATTEMPTS,
            super::CANCEL_ROLLOUT_INTENTS,
            super::CANCEL_ROLLOUT_TARGETS,
        ] {
            transaction.execute(sql, binds![rollout_id, now_ms]).await?;
        }
        transaction.commit().await?;
        Ok(Some(ids))
    }


    async fn update_rollout_target(&self, update: RolloutTargetUpdate) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "UPDATE cp_rollout_targets SET state = ?1, attempt_id = ?2, error = ?3, observed_config_version = ?4, updated_at_ms = ?5 WHERE rollout_id = ?6 AND node_id = ?7",
                binds![
                    update.state,
                    update.attempt_id,
                    update.error,
                    update.observed_config_version,
                    update.updated_at_ms,
                    update.rollout_id,
                    update.node_id,
                ],
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn get_config_version_content(
        &self,
        config_version_id: &str,
    ) -> Result<Option<String>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT content_ref FROM cp_config_versions WHERE config_version_id = ?1",
                    binds![config_version_id],
                    |row| row.get(0),
                ).await
                .optional()
        }
    }


    async fn recover_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms FROM cp_rollouts WHERE state NOT IN ('converged', 'cancelled', 'rolled_back') ORDER BY created_at_ms",
                ),
                &[],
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
                })
            }).await?;
            Ok(rows)
        }
    }


    async fn list_rollouts(&self) -> Result<Vec<RolloutRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms FROM cp_rollouts ORDER BY created_at_ms DESC, rollout_id DESC LIMIT 1024",
                ),
                &[],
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
                })
            }).await?;
            Ok(rows)
        }
    }


    async fn create_config_approval_request(
        &self,
        request: ConfigApprovalRequest,
    ) -> Result<(), StorageError> {
        let targets = serde_json::to_string(&request.targets)
            .map_err(|error| StorageError::Encoding(error.to_string()))?;
        let mut transaction = self.begin().await?;
        let __ret = async {
            transaction.execute(
                "INSERT INTO cp_config_approval_requests (request_id, config_version_id, targets_json, batch_size, requester_id, status, approver_id, decided_at_ms, rollout_id, correlation_id, expires_at_ms, created_at_ms, updated_at_ms, failure_note) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                binds![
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
            ).await?;
            Ok(())
        }.await;
        transaction.commit().await?;
        __ret
    }

    async fn get_config_approval_request(
        &self,
        request_id: &str,
    ) -> Result<Option<ConfigApprovalRequest>, StorageError> {
        let mut connection = self.lease().await?;
        connection
            .query_row(
                "SELECT request_id, config_version_id, targets_json, batch_size, requester_id, status, approver_id, decided_at_ms, rollout_id, correlation_id, expires_at_ms, created_at_ms, updated_at_ms, failure_note FROM cp_config_approval_requests WHERE request_id = ?1",
                binds![request_id],
                config_approval_from_row,
            )
            .await
            .optional()
    }

    async fn list_config_approval_requests(
        &self,
        status: Option<&str>,
    ) -> Result<Vec<ConfigApprovalRequest>, StorageError> {
        let mut connection = self.lease().await?;
        match status {
            Some(status) => {
                connection
                    .query_all(
                        &q(
                            "SELECT request_id, config_version_id, targets_json, batch_size, requester_id, status, approver_id, decided_at_ms, rollout_id, correlation_id, expires_at_ms, created_at_ms, updated_at_ms, failure_note FROM cp_config_approval_requests WHERE status = ?1 ORDER BY created_at_ms DESC, request_id DESC LIMIT 1024",
                        ),
                        binds![status],
                        config_approval_from_row,
                    )
                    .await
            }
            None => {
                connection
                    .query_all(
                        &q(
                            "SELECT request_id, config_version_id, targets_json, batch_size, requester_id, status, approver_id, decided_at_ms, rollout_id, correlation_id, expires_at_ms, created_at_ms, updated_at_ms, failure_note FROM cp_config_approval_requests ORDER BY created_at_ms DESC, request_id DESC LIMIT 1024",
                        ),
                        &[],
                        config_approval_from_row,
                    )
                    .await
            }
        }
    }

    async fn begin_decide_config_approval_request(
        &self,
        request_id: &str,
        status: &str,
        approver_id: &str,
        decided_at_ms: u64,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let updated = transaction
                .execute(
                    "UPDATE cp_config_approval_requests SET status = ?2, approver_id = ?3, decided_at_ms = ?4, updated_at_ms = ?5 WHERE request_id = ?1 AND status = 'pending'",
                    binds![request_id, status, approver_id, decided_at_ms, updated_at_ms],
                )
                .await?;
            Ok(updated == 1)
        }
        .await;
        transaction.commit().await?;
        __ret
    }

    async fn complete_config_approval_request(
        &self,
        request_id: &str,
        rollout_id: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let updated = transaction
                .execute(
                    "UPDATE cp_config_approval_requests SET status = 'approved', rollout_id = ?2, updated_at_ms = ?3 WHERE request_id = ?1 AND status = 'approving'",
                    binds![request_id, rollout_id, updated_at_ms],
                )
                .await?;
            Ok(updated == 1)
        }
        .await;
        transaction.commit().await?;
        __ret
    }

    async fn reset_config_approval_request(
        &self,
        request_id: &str,
        failure_note: &str,
        updated_at_ms: u64,
    ) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let updated = transaction
                .execute(
                    "UPDATE cp_config_approval_requests SET status = 'pending', failure_note = ?2, updated_at_ms = ?3 WHERE request_id = ?1 AND status = 'approving'",
                    binds![request_id, failure_note, updated_at_ms],
                )
                .await?;
            Ok(updated == 1)
        }
        .await;
        transaction.commit().await?;
        __ret
    }

    async fn find_rollout_by_correlation(
        &self,
        correlation_id: &str,
    ) -> Result<Option<RolloutRecord>, StorageError> {
        let mut connection = self.lease().await?;
        connection
            .query_row(
                "SELECT rollout_id, config_version_id, state, batch_size, current_batch, total_targets, actor, correlation_id, created_at_ms, updated_at_ms FROM cp_rollouts WHERE correlation_id = ?1 ORDER BY created_at_ms LIMIT 1",
                binds![correlation_id],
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
                    })
                },
            )
            .await
            .optional()
    }

    async fn sweep_config_approval_requests(
        &self,
        now_ms: u64,
        terminal_older_than_ms: u64,
        max_retained: usize,
    ) -> Result<usize, StorageError> {
        let cutoff_ms = now_ms.saturating_sub(terminal_older_than_ms);
        let stalled_before_ms = now_ms.saturating_sub(APPROVING_STALL_MS);
        let mut transaction = self.begin().await?;
        let __ret = async {
            let mut written = 0usize;
            written += transaction
                .execute(
                    "UPDATE cp_config_approval_requests SET status = 'expired', updated_at_ms = ?2 WHERE status = 'pending' AND expires_at_ms <= ?1",
                    binds![now_ms, now_ms],
                )
                .await? as usize;
            written += transaction
                .execute(
                    "UPDATE cp_config_approval_requests SET status = 'approved', rollout_id = (SELECT rollout_id FROM cp_rollouts WHERE correlation_id = cp_config_approval_requests.correlation_id ORDER BY created_at_ms LIMIT 1), updated_at_ms = ?1 WHERE status = 'approving' AND EXISTS (SELECT 1 FROM cp_rollouts WHERE correlation_id = cp_config_approval_requests.correlation_id)",
                    binds![now_ms],
                )
                .await? as usize;
            written += transaction
                .execute(
                    "UPDATE cp_config_approval_requests SET status = 'pending', failure_note = COALESCE(failure_note, 'approval did not complete; retry the decision'), updated_at_ms = ?1 WHERE status = 'approving' AND updated_at_ms <= ?2 AND NOT EXISTS (SELECT 1 FROM cp_rollouts WHERE correlation_id = cp_config_approval_requests.correlation_id)",
                    binds![now_ms, stalled_before_ms],
                )
                .await? as usize;
            written += transaction
                .execute(
                    "DELETE FROM cp_config_approval_requests WHERE status IN ('approved', 'rejected', 'expired') AND updated_at_ms < ?1",
                    binds![cutoff_ms],
                )
                .await? as usize;
            written += transaction
                .execute(
                    "DELETE FROM cp_config_approval_requests WHERE status IN ('approved', 'rejected', 'expired') AND request_id NOT IN (SELECT request_id FROM cp_config_approval_requests WHERE status IN ('approved', 'rejected', 'expired') ORDER BY updated_at_ms DESC, request_id DESC LIMIT ?1)",
                    binds![max_retained],
                )
                .await? as usize;
            Ok(written)
        }
        .await;
        transaction.commit().await?;
        __ret
    }

    async fn count_config_approval_requests(
        &self,
        status: &str,
    ) -> Result<usize, StorageError> {
        let mut connection = self.lease().await?;
        let count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM cp_config_approval_requests WHERE status = ?1",
                binds![status],
                |row| row.get(0),
            )
            .await
            .optional()?
            .unwrap_or(0);
        Ok(count as usize)
    }

    async fn upsert_job_upgrade(&self, record: JobUpgradeRecord) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            transaction.execute(
                "INSERT INTO cp_job_upgrades (upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16) ON CONFLICT (upgrade_id) DO UPDATE SET phase = EXCLUDED.phase, savepoint_id = EXCLUDED.savepoint_id, phase_deadline_at_ms = EXCLUDED.phase_deadline_at_ms, savepoint_retries = EXCLUDED.savepoint_retries, verify_timeout_ms = EXCLUDED.verify_timeout_ms, last_error = EXCLUDED.last_error, paused_from = EXCLUDED.paused_from, updated_at_ms = EXCLUDED.updated_at_ms",
                binds![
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
            ).await?;
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    async fn transition_job_upgrade(
        &self,
        record: JobUpgradeRecord,
        expected_phase: &str,
    ) -> Result<bool, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let changed = transaction.execute(
                "UPDATE cp_job_upgrades SET phase = ?1, savepoint_id = ?2, phase_deadline_at_ms = ?3, savepoint_retries = ?4, verify_timeout_ms = ?5, last_error = ?6, paused_from = ?7, updated_at_ms = ?8 WHERE upgrade_id = ?9 AND phase = ?10",
                binds![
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
            ).await?;
            Ok(changed > 0)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    async fn get_job_upgrade(
        &self,
        upgrade_id: &str,
    ) -> Result<Option<JobUpgradeRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms FROM cp_job_upgrades WHERE upgrade_id = ?1",
                    binds![upgrade_id],
                    job_upgrade_from_row,
                ).await
                .optional()
        }
    }

    async fn recover_job_upgrades(&self) -> Result<Vec<JobUpgradeRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(&format!(
                    "SELECT upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms FROM cp_job_upgrades WHERE phase NOT IN {} ORDER BY created_at_ms",
                    TERMINAL_JOB_UPGRADE_PHASES_SQL
                )),
                &[],
                job_upgrade_from_row,
            ).await?;
            Ok(rows)
        }
    }

    async fn list_job_upgrades(&self, job_id: &str) -> Result<Vec<JobUpgradeRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT upgrade_id, job_id, from_version, to_version, phase, savepoint_id, target_spec_json, phase_deadline_at_ms, savepoint_retries, verify_timeout_ms, actor, correlation_id, last_error, paused_from, created_at_ms, updated_at_ms FROM cp_job_upgrades WHERE job_id = ?1 ORDER BY created_at_ms DESC, upgrade_id DESC LIMIT 256",
                ),
                binds![job_id],
                job_upgrade_from_row,
            ).await?;
            Ok(rows)
        }
    }

    async fn prune_job_upgrades(
        &self,
        older_than_ms: i64,
        max_retained: i64,
    ) -> Result<usize, StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let deleted = transaction.execute(
                &q(&format!(
                    "DELETE FROM cp_job_upgrades WHERE phase IN {t} AND updated_at_ms < ?1 AND upgrade_id NOT IN (SELECT upgrade_id FROM cp_job_upgrades WHERE phase IN {t} ORDER BY updated_at_ms DESC LIMIT ?2)",
                    t = TERMINAL_JOB_UPGRADE_PHASES_SQL
                )),
                binds![older_than_ms, max_retained],
            ).await?;
            Ok(deleted as usize)
            }.await;
            transaction.commit().await?;
            __ret
        }
    }

    async fn upsert_operation(&self, operation: PersistedOperation) -> Result<(), StorageError> {
        {
            let mut transaction = self.begin().await?;
            let __ret = async {
            let changed = transaction.execute(
                super::UPSERT_OPERATION,
                binds![
                    operation.operation_id,
                    operation.node_id,
                    operation.resource_id,
                    operation.operation,
                    operation.state,
                    operation.created_at_ms,
                    operation.updated_at_ms,
                    operation.operation_json,
                ],
            ).await?;
            if changed == 0 {
                return Err(StorageError::OperationIdCollision(operation.operation_id));
            }
            Ok(())
            }.await;
            transaction.commit().await?;
            __ret
        }
    }


    async fn get_operation(
        &self,
        operation_id: &str,
    ) -> Result<Option<PersistedOperation>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT operation_id, node_id, resource_id, operation, state, created_at_ms, updated_at_ms, operation_json FROM cp_operations WHERE operation_id = ?1",
                    binds![operation_id],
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
                ).await
                .optional()
        }
    }


    async fn list_operations(
        &self,
        node_id: Option<&str>,
    ) -> Result<Vec<PersistedOperation>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT operation_id, node_id, resource_id, operation, state, created_at_ms, updated_at_ms, operation_json FROM cp_operations WHERE (?1 IS NULL OR node_id = ?1) ORDER BY created_at_ms DESC, operation_id DESC LIMIT 1024",
                ),
                binds![node_id],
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
            }).await?;
            Ok(rows)
        }
    }


    async fn list_job_start_operations(
        &self,
        resource_id: &str,
    ) -> Result<Vec<PersistedOperation>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT operation_id, node_id, resource_id, operation, state, created_at_ms, updated_at_ms, operation_json FROM cp_operations WHERE resource_id = ?1 AND operation = 'job_start' AND (state = 'succeeded' OR operation_json LIKE '%\"failure_class\":\"recovery_required\"%') ORDER BY updated_at_ms DESC, operation_id DESC LIMIT 4096",
                ),
                binds![resource_id],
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
            }).await?;
            Ok(rows)
        }
    }


    async fn upsert_job(&self, job: JobRecord) -> Result<JobRecord, StorageError> {
        self.upsert_job_attributed(job, None).await
    }

    async fn upsert_job_attributed(
        &self,
        mut job: JobRecord,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError> {
        {
            let mut connection = self.begin().await?;
            let __ret = async {
            let current_generation = connection
                .query_row(
                    "SELECT generation FROM cp_jobs WHERE job_id = ?1",
                    binds![&job.job_id],
                    |row| row.get::<u64>(0),
                ).await
                .optional()?;
            job.generation = current_generation
                .map(|generation| generation.saturating_add(1))
                .unwrap_or_else(|| job.generation.max(1));
            let node_ids = serde_json::to_string(&job.node_ids).map_err(|error| {
                StorageError::Sqlite(rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
            })?;
            connection.execute(
                "INSERT INTO cp_jobs (job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by, requested_by) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18) ON CONFLICT(job_id) DO UPDATE SET version=excluded.version, spec_json=excluded.spec_json, desired_state=excluded.desired_state, observed_state=excluded.observed_state, convergence=excluded.convergence, generation=excluded.generation, node_ids_json=excluded.node_ids_json, checkpoint_id=excluded.checkpoint_id, last_error=excluded.last_error, updated_at_ms=excluded.updated_at_ms, pause_phase=excluded.pause_phase, pause_artifact_id=excluded.pause_artifact_id, pause_prev_checkpoint_id=excluded.pause_prev_checkpoint_id, pause_retry_count=excluded.pause_retry_count, paused_at_ms=excluded.paused_at_ms, paused_by=excluded.paused_by, requested_by=excluded.requested_by",
                binds![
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
            ).await?;
            Ok(job)
            }.await;
            // Do not commit a transaction whose business step failed: a
            // decode/validation error after the write must roll back, not
            // persist a mutation the caller was told had failed.
            if __ret.is_err() {
                // Dropping the sqlx transaction rolls it back; the wrapper
                // exposes no explicit rollback.
                drop(connection);
                return __ret;
            }
            connection.commit().await?;
            __ret
        }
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
    async fn update_job_with_expected_generation(
        &self,
        job: JobRecord,
        expected_generation: u64,
    ) -> Result<JobRecord, StorageError> {
        self.update_job_with_expected_generation_attributed(job, expected_generation, None)
            .await
    }

    async fn update_job_with_expected_generation_attributed(
        &self,
        mut job: JobRecord,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<JobRecord, StorageError> {
        {
            let mut connection = self.begin().await?;
            let __ret = async {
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
                "UPDATE cp_jobs SET version=?1, spec_json=?2, desired_state=?3, observed_state=?4, convergence=?5, generation=?6, node_ids_json=?7, last_error=?8, updated_at_ms=?9, requested_by=COALESCE(?12, requested_by) WHERE job_id=?10 AND generation=?11",
                binds![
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
            ).await?;
            if changed == 0 {
                let current = connection
                    .query_row(
                        "SELECT generation FROM cp_jobs WHERE job_id = ?1",
                        binds![&job.job_id],
                        |row| row.get::<u64>(0),
                    ).await
                    .optional()?;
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
                    binds![&job.job_id],
                    row_to_job_pg,
                ).await
                .optional()?;
            Ok(stored.unwrap_or(job))
            }.await;
            // Do not commit a transaction whose business step failed: a
            // decode/validation error after the write must roll back, not
            // persist a mutation the caller was told had failed.
            if __ret.is_err() {
                // Dropping the sqlx transaction rolls it back; the wrapper
                // exposes no explicit rollback.
                drop(connection);
                return __ret;
            }
            connection.commit().await?;
            __ret
        }
    }


    async fn get_job(&self, job_id: &str) -> Result<Option<JobRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    binds![job_id],
                    row_to_job_pg,
                ).await
                .optional()
        }
    }


    async fn job_requested_by(&self, job_id: &str) -> Result<Option<String>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT requested_by FROM cp_jobs WHERE job_id = ?1",
                    binds![job_id],
                    |row| row.get::<Option<String>>(0),
                )
                .await
                .optional()
                .map(Option::flatten)
        }
    }

    async fn job_dispatch_snapshot(
        &self,
        job_id: &str,
    ) -> Result<Option<(JobRecord, Option<String>)>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by, requested_by FROM cp_jobs WHERE job_id = ?1",
                    binds![job_id],
                    |row| Ok((row_to_job_pg(row)?, row.get::<Option<String>>(17)?)),
                )
                .await
                .optional()
        }
    }

    async fn upsert_job_version(&self, record: JobVersionRecord) -> Result<(), StorageError> {
        {
            let mut connection = self.lease().await?;
            connection.execute(
                "INSERT INTO cp_job_versions (job_id, version, spec_json, plan_json, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(job_id, version) DO UPDATE SET spec_json=excluded.spec_json, plan_json=excluded.plan_json",
                binds![
                    record.job_id,
                    record.version,
                    record.spec_json,
                    record.plan_json,
                    record.created_at_ms,
                ],
            ).await?;
            Ok(())
        }
    }


    async fn list_job_versions(&self, job_id: &str) -> Result<Vec<JobVersionRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT job_id, version, spec_json, plan_json, created_at_ms FROM cp_job_versions WHERE job_id = ?1 ORDER BY version DESC",
                ),
                binds![job_id],
                |row| {
                Ok(JobVersionRecord {
                    job_id: row.get(0)?,
                    version: row.get(1)?,
                    spec_json: row.get(2)?,
                    plan_json: row.get(3)?,
                    created_at_ms: row.get(4)?,
                })
            }).await?;
            Ok(rows)
        }
    }


    async fn list_jobs(&self) -> Result<Vec<JobRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs ORDER BY updated_at_ms DESC, job_id LIMIT 4096",
                ),
                &[],
                row_to_job_pg,
            ).await?;
            Ok(rows)
        }
    }

    #[allow(clippy::too_many_arguments)]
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
        {
            let mut connection = self.lease().await?;
            connection.execute(
                "UPDATE cp_jobs SET desired_state=COALESCE(?2, desired_state), observed_state=COALESCE(?3, observed_state), convergence=COALESCE(?4, convergence), generation=COALESCE(?5, generation), checkpoint_id=COALESCE(?6, checkpoint_id), last_error=COALESCE(?7, last_error), updated_at_ms=?8 WHERE job_id=?1",
                binds![job_id, desired_state, observed_state, convergence, generation, checkpoint_id, last_error, now_ms()],
            ).await?;
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    binds![job_id],
                    row_to_job_pg,
                ).await
                .optional()
        }
    }

    /// CAS observation update: applies the observed state only while the
    /// Job's generation still equals `expected_generation`. A concurrent
    /// desired-state change or placement move must never be rolled back by a
    /// stale report — that would fence every newer observation and pin the
    /// Job in a reconciling loop.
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
        {
            let mut connection = self.begin().await?;
            let __ret = async {
            let changed = connection.execute(
                "UPDATE cp_jobs SET observed_state=?2, convergence=?3, generation=?4, checkpoint_id=COALESCE(?5, checkpoint_id), last_error=?6, updated_at_ms=?7 WHERE job_id=?1 AND generation=?8",
                binds![
                    job_id,
                    observed_state,
                    convergence,
                    generation,
                    checkpoint_id,
                    last_error,
                    now_ms(),
                    expected_generation,
                ],
            ).await?;
            if changed == 0 {
                let current = connection
                    .query_row(
                        "SELECT generation FROM cp_jobs WHERE job_id = ?1",
                        binds![job_id],
                        |row| row.get::<u64>(0),
                    ).await
                    .optional()?;
                return match current {
                    Some(current) => Err(StorageError::GenerationConflict {
                        expected: expected_generation,
                        current,
                    }),
                    None => Ok(None),
                };
            }
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    binds![job_id],
                    row_to_job_pg,
                ).await
                .optional()
            }.await;
            // Do not commit a transaction whose business step failed: a
            // decode/validation error after the write must roll back, not
            // persist a mutation the caller was told had failed.
            if __ret.is_err() {
                // Dropping the sqlx transaction rolls it back; the wrapper
                // exposes no explicit rollback.
                drop(connection);
                return __ret;
            }
            connection.commit().await?;
            __ret
        }
    }


    async fn update_job_desired_state(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
    ) -> Result<Option<JobRecord>, StorageError> {
        self.update_job_desired_state_attributed(
            job_id,
            desired_state,
            expected_generation,
            None,
        )
        .await
    }

    async fn update_job_desired_state_attributed(
        &self,
        job_id: &str,
        desired_state: &str,
        expected_generation: u64,
        requested_by: Option<&str>,
    ) -> Result<Option<JobRecord>, StorageError> {
        {
            let mut connection = self.begin().await?;
            let __ret = async {
            // `pause_phase IS NULL` fences the generic desired-state write
            // against an in-progress pause (pausing does not bump the
            // generation); see the sqlite backend for the full rationale.
            let changed = connection.execute(
                "UPDATE cp_jobs SET desired_state=?2, requested_by=COALESCE(?6, requested_by), convergence='reconciling', generation=?3, updated_at_ms=?4 WHERE job_id=?1 AND generation=?5 AND pause_phase IS NULL",
                binds![
                    job_id,
                    desired_state,
                    expected_generation.saturating_add(1),
                    now_ms(),
                    expected_generation,
                    requested_by,
                ],
            ).await?;
            if changed == 0 {
                let current = connection
                    .query_row(
                        "SELECT generation, pause_phase FROM cp_jobs WHERE job_id = ?1",
                        binds![job_id],
                        |row| Ok((row.get::<u64>(0)?, row.get::<Option<String>>(1)?)),
                    ).await
                    .optional()?;
                return match current {
                    Some((_, Some(phase))) => Err(StorageError::JobPauseConflict {
                        job_id: job_id.to_owned(),
                        expected: None,
                        current: Some(phase),
                    }),
                    Some((current, None)) => Err(StorageError::GenerationConflict {
                        expected: expected_generation,
                        current,
                    }),
                    None => Ok(None),
                };
            }
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    binds![job_id],
                    row_to_job_pg,
                ).await
                .optional()
            }.await;
            // Do not commit a transaction whose business step failed: a
            // decode/validation error after the write must roll back, not
            // persist a mutation the caller was told had failed.
            if __ret.is_err() {
                // Dropping the sqlx transaction rolls it back; the wrapper
                // exposes no explicit rollback.
                drop(connection);
                return __ret;
            }
            connection.commit().await?;
            __ret
        }
    }


    async fn update_job_pause(
        &self,
        job_id: &str,
        update: JobPauseUpdate,
    ) -> Result<Option<JobRecord>, StorageError> {
        {
            let mut connection = self.begin().await?;
            let __ret = async {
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
                 WHERE job_id = ?1 AND generation = ?15 AND pause_phase IS NOT DISTINCT FROM ?16 \
                   AND (?18 IS NULL OR pause_retry_count = ?18)",
                binds![
                    job_id,
                    update.desired_state,
                    update.clear_pause,
                    update.phase,
                    update.artifact_id,
                    update.prev_checkpoint_id,
                    update.retry_count.map(|value| value as i64),
                    update.paused_at_ms.map(|value| value as i64),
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
            ).await?;
            if changed == 0 {
                let current = connection
                    .query_row(
                        "SELECT generation, pause_phase FROM cp_jobs WHERE job_id = ?1",
                        binds![job_id],
                        |row| Ok((row.get::<u64>(0)?, row.get::<Option<String>>(1)?)),
                    ).await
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
            connection
                .query_row(
                    "SELECT job_id, version, spec_json, desired_state, observed_state, convergence, generation, node_ids_json, checkpoint_id, last_error, updated_at_ms, pause_phase, pause_artifact_id, pause_prev_checkpoint_id, pause_retry_count, paused_at_ms, paused_by FROM cp_jobs WHERE job_id = ?1",
                    binds![job_id],
                    row_to_job_pg,
                ).await
                .optional()
            }.await;
            // Do not commit a transaction whose business step failed: a
            // decode/validation error after the write must roll back, not
            // persist a mutation the caller was told had failed.
            if __ret.is_err() {
                // Dropping the sqlx transaction rolls it back; the wrapper
                // exposes no explicit rollback.
                drop(connection);
                return __ret;
            }
            connection.commit().await?;
            __ret
        }
    }



    // ---- managed identity (cp_users / cp_credentials / cp_sessions) ----

    async fn list_users(&self) -> Result<Vec<UserRecord>, StorageError> {
        let mut connection = self.lease().await?;
        let rows = connection
            .query_all(
                &q("SELECT user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms FROM cp_users ORDER BY user_id"),
                &[],
                row_to_user_pg,
            )
            .await?;
        Ok(rows)
    }

    async fn get_user(&self, user_id: &str) -> Result<Option<UserRecord>, StorageError> {
        let mut connection = self.lease().await?;
        connection
            .query_row(
                &q("SELECT user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms FROM cp_users WHERE user_id = ?1"),
                binds![user_id],
                row_to_user_pg,
            )
            .await
            .optional()
    }

    async fn get_user_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<Option<UserRecord>, StorageError> {
        let mut connection = self.lease().await?;
        connection
            .query_row(
                &q("SELECT user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms FROM cp_users WHERE oidc_subject = ?1"),
                binds![oidc_subject],
                row_to_user_pg,
            )
            .await
            .optional()
    }

    async fn create_user(&self, user: UserRecord) -> Result<UserRecord, StorageError> {
        let mut transaction = self.begin().await?;
        let user_for_row = user.clone();
        transaction
            .execute(
                &q("INSERT INTO cp_users (user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)"),
                binds![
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
            .await
            .map_err(map_postgres_user_write_error)?;
        if let Some(subject) = user_for_row.oidc_subject.as_deref() {
            pg_delete_unbound_sessions_by_subject(&mut transaction, subject).await?;
        }
        transaction.commit().await?;
        Ok(user_for_row)
    }

    async fn upsert_user(&self, user: UserRecord) -> Result<UserRecord, StorageError> {
        let mut transaction = self.begin().await?;
        let user_for_row = user.clone();
        let previous: Option<UserRecord> = transaction
            .query_row(
                &q("SELECT user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms FROM cp_users WHERE user_id = ?1"),
                binds![user.user_id.as_str()],
                row_to_user_pg,
            )
            .await
            .optional()?;
        transaction
            .execute(
                &q("INSERT INTO cp_users (user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) ON CONFLICT(user_id) DO UPDATE SET display_name=excluded.display_name, role=excluded.role, scopes_json=excluded.scopes_json, disabled=excluded.disabled, oidc_subject=excluded.oidc_subject, tokens_valid_after_ms=excluded.tokens_valid_after_ms, created_at_ms=excluded.created_at_ms, updated_at_ms=excluded.updated_at_ms"),
                binds![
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
            .await
            .map_err(map_postgres_user_write_error)?;
        let authz_changed = previous.as_ref().is_some_and(|p| {
            p.role != user_for_row.role || p.scopes_json != user_for_row.scopes_json
        });
        let subject_changed = previous
            .as_ref()
            .is_some_and(|p| p.oidc_subject != user_for_row.oidc_subject);
        let newly_disabled = user_for_row.disabled && previous.as_ref().is_none_or(|p| !p.disabled);
        let is_new_insert = previous.is_none();
        if authz_changed || subject_changed || newly_disabled {
            transaction
                .execute(
                    &q("DELETE FROM cp_sessions WHERE user_id = ?1"),
                    binds![user_for_row.user_id.as_str()],
                )
                .await?;
        }
        if let Some(subject) = user_for_row.oidc_subject.as_deref() {
            if is_new_insert || subject_changed || authz_changed || user_for_row.disabled {
                pg_delete_unbound_sessions_by_subject(&mut transaction, subject).await?;
            }
        }
        if let Some(prev_subject) = previous
            .as_ref()
            .and_then(|p| p.oidc_subject.as_deref())
        {
            if subject_changed {
                pg_delete_unbound_sessions_by_subject(&mut transaction, prev_subject).await?;
            }
        }
        transaction.commit().await?;
        Ok(user_for_row)
    }

    async fn delete_user(&self, user_id: &str) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let oidc_subject: Option<String> = transaction
            .query_row(
                &q("SELECT oidc_subject FROM cp_users WHERE user_id = ?1"),
                binds![user_id],
                |row| row.get::<Option<String>>(0),
            )
            .await
            .optional()?
            .flatten();
        transaction
            .execute(&q("DELETE FROM cp_credentials WHERE user_id = ?1"), binds![user_id])
            .await?;
        transaction
            .execute(&q("DELETE FROM cp_sessions WHERE user_id = ?1"), binds![user_id])
            .await?;
        if let Some(subject) = oidc_subject.as_deref() {
            pg_delete_unbound_sessions_by_subject(&mut transaction, subject).await?;
        }
        let changed = transaction
            .execute(&q("DELETE FROM cp_users WHERE user_id = ?1"), binds![user_id])
            .await?;
        transaction.commit().await?;
        Ok(changed > 0)
    }

    async fn bump_user_tokens_valid_after(
        &self,
        user_id: &str,
        valid_after_ms: u64,
    ) -> Result<Option<UserRecord>, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            transaction
                .execute(
                    &q("UPDATE cp_users SET tokens_valid_after_ms = ?2, updated_at_ms = ?3 WHERE user_id = ?1"),
                    binds![user_id, valid_after_ms, now_ms()],
                )
                .await?;
            transaction
                .query_row(
                    &q("SELECT user_id, display_name, role, scopes_json, disabled, oidc_subject, tokens_valid_after_ms, created_at_ms, updated_at_ms FROM cp_users WHERE user_id = ?1"),
                    binds![user_id],
                    row_to_user_pg,
                )
                .await
                .optional()
        }.await;
        transaction.commit().await?;
        __ret
    }

    async fn list_credentials(&self, user_id: &str) -> Result<Vec<CredentialRecord>, StorageError> {
        let mut connection = self.lease().await?;
        let rows = connection
            .query_all(
                &q("SELECT credential_id, user_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms FROM cp_credentials WHERE user_id = ?1 ORDER BY created_at_ms DESC, credential_id"),
                binds![user_id],
                row_to_credential_pg,
            )
            .await?;
        Ok(rows)
    }

    async fn get_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<CredentialRecord>, StorageError> {
        let mut connection = self.lease().await?;
        connection
            .query_row(
                &q("SELECT credential_id, user_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms FROM cp_credentials WHERE credential_id = ?1"),
                binds![credential_id],
                row_to_credential_pg,
            )
            .await
            .optional()
    }

    async fn create_credential(&self, record: CredentialRecord) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            transaction
                .execute(
                    &q("INSERT INTO cp_credentials (credential_id, user_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"),
                    binds![
                        record.credential_id,
                        record.user_id,
                        record.secret_hash,
                        record.label,
                        record.created_at_ms,
                        record.expires_at_ms,
                        record.last_used_at_ms,
                        record.revoked_at_ms,
                    ],
                )
                .await?;
            Ok(true)
        }.await;
        transaction.commit().await?;
        __ret
    }

    async fn revoke_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let changed = transaction
                .execute(
                    &q("UPDATE cp_credentials SET revoked_at_ms = COALESCE(revoked_at_ms, ?2) WHERE credential_id = ?1"),
                    binds![credential_id, revoked_at_ms],
                )
                .await?;
            Ok(changed > 0)
        }.await;
        transaction.commit().await?;
        __ret
    }

    async fn rotate_credential(
        &self,
        record: CredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            // Conditional revoke first: concurrent rotations must not both
            // issue a valid replacement for one active credential.
            let changed = transaction
                .execute(
                    &q("UPDATE cp_credentials SET revoked_at_ms = ?2 WHERE credential_id = ?1 AND revoked_at_ms IS NULL"),
                    binds![previous_credential_id, revoked_at_ms],
                )
                .await?;
            if changed != 1 {
                return Ok(false);
            }
            transaction
                .execute(
                    &q("INSERT INTO cp_credentials (credential_id, user_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"),
                    binds![
                        record.credential_id,
                        record.user_id,
                        record.secret_hash,
                        record.label,
                        record.created_at_ms,
                        record.expires_at_ms,
                        record.last_used_at_ms,
                        record.revoked_at_ms,
                    ],
                )
                .await?;
            Ok(true)
        }.await;
        if __ret.is_err() {
            drop(transaction);
            return __ret;
        }
        transaction.commit().await?;
        __ret
    }

    async fn list_node_credentials(
        &self,
        node_id: &str,
    ) -> Result<Vec<NodeCredentialRecord>, StorageError> {
        let mut connection = self.lease().await?;
        let rows = connection
            .query_all(
                &q("SELECT credential_id, node_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms FROM cp_node_credentials WHERE node_id = ?1 ORDER BY created_at_ms DESC, credential_id"),
                binds![node_id],
                row_to_node_credential_pg,
            )
            .await?;
        Ok(rows)
    }

    async fn get_node_credential(
        &self,
        credential_id: &str,
    ) -> Result<Option<NodeCredentialRecord>, StorageError> {
        let mut connection = self.lease().await?;
        connection
            .query_row(
                &q("SELECT credential_id, node_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms FROM cp_node_credentials WHERE credential_id = ?1"),
                binds![credential_id],
                row_to_node_credential_pg,
            )
            .await
            .optional()
    }

    async fn count_active_node_credentials(
        &self,
        node_id: &str,
        now_ms: u64,
    ) -> Result<usize, StorageError> {
        let mut connection = self.lease().await?;
        let count: i64 = connection
            .query_row(
                &q("SELECT COUNT(*) FROM cp_node_credentials WHERE node_id = ?1 AND revoked_at_ms IS NULL AND (expires_at_ms IS NULL OR expires_at_ms > ?2)"),
                binds![node_id, now_ms],
                |row| row.get::<i64>(0),
            )
            .await
            .required()?;
        Ok(count.max(0) as usize)
    }

    async fn create_node_credential(
        &self,
        record: NodeCredentialRecord,
    ) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            transaction
                .execute(
                    &q("INSERT INTO cp_node_credentials (credential_id, node_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"),
                    binds![
                        record.credential_id,
                        record.node_id,
                        record.secret_hash,
                        record.label,
                        record.created_at_ms,
                        record.expires_at_ms,
                        record.last_used_at_ms,
                        record.revoked_at_ms,
                    ],
                )
                .await?;
            Ok(true)
        }.await;
        if __ret.is_err() {
            drop(transaction);
            return __ret;
        }
        transaction.commit().await?;
        __ret
    }

    async fn revoke_node_credential(
        &self,
        credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<Option<(NodeCredentialRecord, bool)>, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let changed = transaction
                .execute(
                    &q("UPDATE cp_node_credentials SET revoked_at_ms = ?2 WHERE credential_id = ?1 AND revoked_at_ms IS NULL"),
                    binds![credential_id, revoked_at_ms],
                )
                .await?;
            let record = transaction
                .query_row(
                    &q("SELECT credential_id, node_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms FROM cp_node_credentials WHERE credential_id = ?1"),
                    binds![credential_id],
                    row_to_node_credential_pg,
                )
                .await
                .optional()?;
            Ok(record.map(|record| (record, changed > 0)))
        }.await;
        if __ret.is_err() {
            drop(transaction);
            return __ret;
        }
        transaction.commit().await?;
        __ret
    }

    async fn rotate_node_credential(
        &self,
        record: NodeCredentialRecord,
        previous_credential_id: &str,
        revoked_at_ms: u64,
    ) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let changed = transaction
                .execute(
                    &q("UPDATE cp_node_credentials SET revoked_at_ms = ?2 WHERE credential_id = ?1 AND revoked_at_ms IS NULL"),
                    binds![previous_credential_id, revoked_at_ms],
                )
                .await?;
            if changed != 1 {
                return Ok(false);
            }
            transaction
                .execute(
                    &q("INSERT INTO cp_node_credentials (credential_id, node_id, secret_hash, label, created_at_ms, expires_at_ms, last_used_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"),
                    binds![
                        record.credential_id,
                        record.node_id,
                        record.secret_hash,
                        record.label,
                        record.created_at_ms,
                        record.expires_at_ms,
                        record.last_used_at_ms,
                        record.revoked_at_ms,
                    ],
                )
                .await?;
            Ok(true)
        }.await;
        if __ret.is_err() {
            drop(transaction);
            return __ret;
        }
        transaction.commit().await?;
        __ret
    }

    async fn list_job_edge_secrets(&self) -> Result<Vec<JobEdgeSecretRecord>, StorageError> {
        let mut connection = self.lease().await?;
        connection
            .query_all(
                &q("SELECT job_id, generation, src_node, dst_node, secret_hex FROM cp_job_edge_secrets ORDER BY job_id, generation, src_node, dst_node"),
                &[],
                row_to_job_edge_secret_pg,
            )
            .await
    }

    async fn upsert_job_edge_secrets(
        &self,
        job_id: &str,
        generation: u64,
        records: Vec<JobEdgeSecretRecord>,
    ) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let max_secret_gen: Option<i64> = sqlx::query_scalar(
                "SELECT MAX(generation) FROM cp_job_edge_secrets WHERE job_id = $1",
            )
            .bind(job_id)
            .fetch_one(&mut *transaction.transaction)
            .await?;
            let max_job_gen: Option<i64> =
                sqlx::query_scalar("SELECT generation FROM cp_jobs WHERE job_id = $1")
                    .bind(job_id)
                    .fetch_optional(&mut *transaction.transaction)
                    .await?;
            let target_gen = i64::try_from(generation).unwrap_or(i64::MAX);
            if max_secret_gen.is_some_and(|persisted| persisted > target_gen)
                || max_job_gen.is_some_and(|persisted| persisted > target_gen)
            {
                return Ok(false);
            }
            transaction
                .execute(
                    &q("DELETE FROM cp_job_edge_secrets WHERE job_id = ?1 AND generation != ?2"),
                    binds![job_id, generation],
                )
                .await?;
            for record in records {
                transaction
                    .execute(
                        &q("INSERT INTO cp_job_edge_secrets (job_id, generation, src_node, dst_node, secret_hex) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT(job_id, generation, src_node, dst_node) DO NOTHING"),
                        binds![
                            record.job_id,
                            record.generation,
                            record.src_node,
                            record.dst_node,
                            record.secret_hex,
                        ],
                    )
                    .await?;
            }
            Ok(true)
        }
        .await;
        if __ret.is_err() {
            drop(transaction);
            return __ret;
        }
        transaction.commit().await?;
        __ret
    }

    async fn delete_job_edge_secrets(&self, job_id: &str) -> Result<(), StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            transaction
                .execute(
                    &q("DELETE FROM cp_job_edge_secrets WHERE job_id = ?1"),
                    binds![job_id],
                )
                .await?;
            Ok(())
        }
        .await;
        if __ret.is_err() {
            drop(transaction);
            return __ret;
        }
        transaction.commit().await?;
        __ret
    }

    async fn get_session(&self, session_hash: &str) -> Result<Option<SessionRecord>, StorageError> {
        let mut connection = self.lease().await?;
        connection
            .query_row(
                &q("SELECT session_hash, user_id, principal_json, created_at_ms, expires_at_ms, revoked_at_ms FROM cp_sessions WHERE session_hash = ?1"),
                binds![session_hash],
                row_to_session_pg,
            )
            .await
            .optional()
    }

    async fn upsert_session(&self, record: SessionRecord) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            transaction
                .execute(
                    &q("INSERT INTO cp_sessions (session_hash, user_id, principal_json, created_at_ms, expires_at_ms, revoked_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT(session_hash) DO UPDATE SET user_id=excluded.user_id, principal_json=excluded.principal_json, expires_at_ms=excluded.expires_at_ms, revoked_at_ms=excluded.revoked_at_ms"),
                    binds![
                        record.session_hash,
                        record.user_id,
                        record.principal_json,
                        record.created_at_ms,
                        record.expires_at_ms,
                        record.revoked_at_ms,
                    ],
                )
                .await?;
            Ok(true)
        }.await;
        transaction.commit().await?;
        __ret
    }

    async fn delete_session(&self, session_hash: &str) -> Result<bool, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let changed = transaction
                .execute(
                    &q("DELETE FROM cp_sessions WHERE session_hash = ?1"),
                    binds![session_hash],
                )
                .await?;
            Ok(changed > 0)
        }.await;
        transaction.commit().await?;
        __ret
    }

    async fn delete_user_sessions(&self, user_id: &str) -> Result<usize, StorageError> {
        let mut transaction = self.begin().await?;
        let changed = transaction
            .execute(&q("DELETE FROM cp_sessions WHERE user_id = ?1"), binds![user_id])
            .await?;
        transaction.commit().await?;
        Ok(changed as usize)
    }

    async fn delete_sessions_by_oidc_subject(
        &self,
        oidc_subject: &str,
    ) -> Result<usize, StorageError> {
        let mut transaction = self.begin().await?;
        let deleted = pg_delete_unbound_sessions_by_subject(&mut transaction, oidc_subject).await?;
        transaction.commit().await?;
        Ok(deleted)
    }

    async fn prune_sessions(&self, now_ms: u64) -> Result<usize, StorageError> {
        let mut transaction = self.begin().await?;
        let __ret = async {
            let changed = transaction
                .execute(
                    &q("DELETE FROM cp_sessions WHERE expires_at_ms <= ?1 OR (revoked_at_ms IS NOT NULL AND revoked_at_ms <= ?1)"),
                    binds![now_ms],
                )
                .await?;
            Ok(changed as usize)
        }.await;
        transaction.commit().await?;
        __ret
    }

    async fn upsert_job_checkpoint(&self, record: JobCheckpointRecord) -> Result<(), StorageError> {
        {
            let mut connection = self.lease().await?;
            connection.execute(
                "INSERT INTO cp_job_checkpoints (job_id, job_version, checkpoint_id, kind, status, manifest_uri, format_version, created_at_ms, updated_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9) ON CONFLICT(job_id, checkpoint_id) DO UPDATE SET job_version=excluded.job_version, status=excluded.status, manifest_uri=excluded.manifest_uri, format_version=excluded.format_version, updated_at_ms=excluded.updated_at_ms",
                binds![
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
            ).await?;
            Ok(())
        }
    }


    async fn list_job_checkpoints(
        &self,
        job_id: &str,
    ) -> Result<Vec<JobCheckpointRecord>, StorageError> {
        {
            let mut connection = self.lease().await?;
            let rows = connection.query_all(
                &q(
                    "SELECT job_id, job_version, checkpoint_id, kind, status, manifest_uri, format_version, created_at_ms, updated_at_ms FROM cp_job_checkpoints WHERE job_id = ?1 ORDER BY created_at_ms DESC, checkpoint_id DESC",
                ),
                binds![job_id],
                |row| {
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
            }).await?;
            Ok(rows)
        }
    }


    async fn delete_job_checkpoint(
        &self,
        job_id: &str,
        checkpoint_id: &str,
    ) -> Result<(), StorageError> {
        {
            let mut connection = self.lease().await?;
            connection.execute(
                "DELETE FROM cp_job_checkpoints WHERE job_id = ?1 AND checkpoint_id = ?2",
                binds![job_id, checkpoint_id],
            ).await?;
            Ok(())
        }
    }
    async fn try_acquire_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseAcquire, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection.execute(
                "INSERT INTO cp_hub_lease (id, holder, epoch, expires_at_ms, updated_at_ms) VALUES (1, '', 0, 0, ?1) ON CONFLICT(id) DO NOTHING",
                binds![now_ms],
            ).await?;
            let current = connection.query_row(
                "SELECT holder, epoch, expires_at_ms FROM cp_hub_lease WHERE id = 1",
                binds![],
                |row| {
                    Ok((
                        row.get::<String>(0)?,
                        row.get::<u64>(1)?,
                        row.get::<u64>(2)?,
                    ))
                },
            ).await.optional()?;
            let Some((current_holder, epoch, expires_at_ms)) = current else {
                return Err(StorageError::Unsupported(
                    "hub lease row missing after insert",
                ));
            };
            if current_holder == holder {
                connection.execute(
                    "UPDATE cp_hub_lease SET expires_at_ms = ?1, updated_at_ms = ?2, advertise_url = ?3 WHERE id = 1 AND holder = ?4",
                    binds![now_ms + ttl_ms, now_ms, advertise_url, holder],
                ).await?;
                return Ok(HubLeaseAcquire::Acquired { epoch });
            }
            if expires_at_ms <= now_ms {
                // RETURNING the new epoch keeps the value atomic with the
                // claim; returning the pre-UPDATE read + 1 could hand the
                // Hub an epoch a concurrent re-acquisition already advanced.
                let claimed_epoch = connection
                    .query_row(
                        "UPDATE cp_hub_lease SET holder = ?1, epoch = epoch + 1, expires_at_ms = ?2, updated_at_ms = ?3, advertise_url = ?4 WHERE id = 1 AND expires_at_ms <= ?5 RETURNING epoch",
                        binds![holder, now_ms + ttl_ms, now_ms, advertise_url, now_ms],
                        |row| row.get::<u64>(0),
                    )
                    .await
                    .optional()?;
                if let Some(epoch) = claimed_epoch {
                    return Ok(HubLeaseAcquire::Acquired { epoch });
                }
            }
            let snapshot = connection.query_row(
                "SELECT holder, epoch, expires_at_ms, advertise_url FROM cp_hub_lease WHERE id = 1",
                binds![],
                |row| {
                    Ok(HubLeaseSnapshot {
                        holder: row.get(0)?,
                        epoch: row.get(1)?,
                        expires_at_ms: row.get(2)?,
                        advertise_url: row.get(3)?,
                    })
                },
            ).await.optional()?;
            match snapshot {
                Some(snapshot) => Ok(HubLeaseAcquire::HeldByOther(snapshot)),
                None => Err(StorageError::Unsupported(
                    "hub lease row missing after insert",
                )),
            }
        }
    }
    async fn renew_hub_lease(
        &self,
        holder: &str,
        advertise_url: Option<&str>,
        ttl_ms: u64,
        now_ms: u64,
    ) -> Result<HubLeaseRenew, StorageError> {
        {
            let mut connection = self.lease().await?;
            // One conditional statement returning the effective epoch: a
            // separate read after the guarded UPDATE would misattribute
            // another writer's epoch bump to this renewal (millisecond
            // split-brain window). Real storage failures still propagate
            // as `Err` — only "no row matched the guard" is Lost.
            let epoch = connection.query_row(
                "UPDATE cp_hub_lease SET expires_at_ms = ?1, updated_at_ms = ?2, advertise_url = ?3 WHERE id = 1 AND holder = ?4 AND expires_at_ms > ?5 RETURNING epoch",
                binds![now_ms + ttl_ms, now_ms, advertise_url, holder, now_ms],
                |row| row.get::<u64>(0),
            ).await.optional()?;
            match epoch {
                Some(epoch) => Ok(HubLeaseRenew::Renewed { epoch }),
                None => Ok(HubLeaseRenew::Lost),
            }
        }
    }
    async fn release_hub_lease(&self, holder: &str, now_ms: u64) -> Result<bool, StorageError> {
        {
            let mut connection = self.lease().await?;
            let updated = connection.execute(
                "UPDATE cp_hub_lease SET expires_at_ms = ?1, updated_at_ms = ?1 WHERE id = 1 AND holder = ?2 AND expires_at_ms > ?1",
                binds![now_ms, holder],
            ).await?;
            Ok(updated == 1)
        }
    }
    async fn hub_lease_snapshot(&self) -> Result<Option<HubLeaseSnapshot>, StorageError> {
        let mut connection = self.lease().await?;
        Ok(connection
            .query_row(
                "SELECT holder, epoch, expires_at_ms, advertise_url FROM cp_hub_lease WHERE id = 1",
                binds![],
                |row| {
                    Ok(HubLeaseSnapshot {
                        holder: row.get(0)?,
                        epoch: row.get(1)?,
                        expires_at_ms: row.get(2)?,
                        advertise_url: row.get(3)?,
                    })
                },
            )
            .await
            .optional()?)
    }
    async fn begin_write_fence(&self, claimed_epoch: u64) -> Result<WriteFence, StorageError> {
        // Take a FOR SHARE lock on the lease row and hold the transaction
        // open for the duration of the fenced mutation: a competing Hub's
        // takeover UPDATE blocks until end_write_fence commits, so any
        // mutation whose claim passed is linearized before the takeover
        // that would invalidate it.
        let mut transaction = self.pool().begin().await?;
        let epoch: Option<i64> = sqlx::query_scalar(
            "SELECT epoch FROM cp_hub_lease WHERE id = 1 FOR SHARE",
        )
        .fetch_optional(&mut *transaction)
        .await?;
        match epoch {
            None => {
                transaction.rollback().await?;
                Ok(WriteFence::Passthrough)
            }
            Some(current) if (current.max(0) as u64) == claimed_epoch => {
                *self.fence.lock().await = Some(transaction);
                Ok(WriteFence::Held)
            }
            Some(current) => {
                transaction.rollback().await?;
                Err(StorageError::StaleLeader {
                    claimed_epoch,
                    current_epoch: current.max(0) as u64,
                })
            }
        }
    }
    async fn end_write_fence(&self) -> Result<(), StorageError> {
        if let Some(transaction) = self.fence.lock().await.take() {
            transaction.commit().await?;
        }
        Ok(())
    }
    async fn current_lease_epoch(&self) -> Result<Option<u64>, StorageError> {
        {
            let mut connection = self.lease().await?;
            connection
                .query_row(
                    "SELECT epoch FROM cp_hub_lease WHERE id = 1",
                    binds![],
                    |row| row.get::<i64>(0),
                )
                .await
                .optional()
                .map(|epoch| epoch.map(|value| value.max(0) as u64))
        }
    }
    async fn operational_aggregates(
        &self,
        now_ms: u64,
    ) -> Result<OperationalAggregates, StorageError> {
        let mut connection = self.lease().await?;
        async fn grouped(connection: &mut PgConn, sql: &'static str) -> Result<Vec<(String, u64)>, StorageError> {
            let rows = connection
                .query_all(&q(sql), &[], |row| {
                    Ok((row.get::<String>(0)?, row.get::<i64>(1)? as u64))
                })
                .await?;
            Ok(rows)
        }
        async fn scalar(connection: &mut PgConn, sql: &'static str) -> Result<u64, StorageError> {
            let value = connection
                .query_row(&q(sql), &[], |row| row.get::<i64>(0))
                .await
                .required()?;
            Ok(value as u64)
        }
        let oldest: Option<i64> = connection
            .query_row(
                "SELECT MIN(created_at_ms) FROM cp_outbox WHERE processed_at_ms IS NULL",
                &[],
                |row| row.get::<Option<i64>>(0),
            )
            .await
            .optional()?
            .flatten();
        Ok(OperationalAggregates {
            node_states: grouped(&mut connection, "SELECT state, COUNT(*) FROM cp_nodes GROUP BY state").await?,
            maintenance_states: grouped(&mut connection, "SELECT COALESCE(maintenance_state, 'active'), COUNT(*) FROM cp_nodes GROUP BY COALESCE(maintenance_state, 'active')").await?,
            intent_states: grouped(&mut connection, "SELECT state, COUNT(*) FROM cp_intents GROUP BY state").await?,
            convergence_states: grouped(&mut connection, "SELECT convergence_state, COUNT(*) FROM cp_intents GROUP BY convergence_state").await?,
            attempt_states: grouped(&mut connection, "SELECT state, COUNT(*) FROM cp_attempts GROUP BY state").await?,
            failure_classes: grouped(&mut connection, "SELECT COALESCE(last_failure_class, 'none'), COUNT(*) FROM cp_intents GROUP BY COALESCE(last_failure_class, 'none')").await?,
            outbox_pending: scalar(&mut connection, "SELECT COUNT(*) FROM cp_outbox WHERE processed_at_ms IS NULL").await?,
            outbox_claimed: scalar(&mut connection, "SELECT COUNT(*) FROM cp_outbox WHERE processed_at_ms IS NULL AND claimed_at_ms IS NOT NULL").await?,
            stale_nodes: connection
                .query_row(
                    "SELECT COUNT(*) FROM cp_nodes WHERE state = 'stale' OR lease_expires_at_ms <= ?1",
                    binds![now_ms],
                    |row| row.get::<i64>(0),
                )
                .await
                .required()? as u64,
            active_attempts: scalar(&mut connection, "SELECT COUNT(*) FROM cp_attempts WHERE state IN ('queued','dispatched','acknowledged','running')").await?,
            non_terminal_intents: scalar(&mut connection, "SELECT COUNT(*) FROM cp_intents WHERE state IN ('accepted','converging','retrying')").await?,
            oldest_pending_age_seconds: oldest.map(|created| now_ms.saturating_sub(created as u64) / 1000),
        })
    }
}

fn config_approval_from_row(row: &Row<'_>) -> Result<ConfigApprovalRequest, StorageError> {
    let targets_json: String = row.get(2)?;
    let targets = serde_json::from_str(&targets_json)
        .map_err(|error| StorageError::Encoding(error.to_string()))?;
    let raw_status: String = row.get(5)?;
    let status = ConfigApprovalStatus::parse(&raw_status)
        .ok_or_else(|| StorageError::Encoding(format!("unknown approval status: {raw_status}")))?;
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

fn row_to_job_pg(row: &Row<'_>) -> Result<JobRecord, StorageError> {
    let node_ids_json: String = row.get(7)?;
    let node_ids = serde_json::from_str(&node_ids_json)
        .map_err(|_| StorageError::Unsupported("invalid node_ids_json in cp_jobs"))?;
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

fn map_postgres_user_write_error(error: StorageError) -> StorageError {
    if let StorageError::Pool(sqlx::Error::Database(ref db_error)) = error {
        if db_error.code().as_deref() == Some("23505") {
            return match db_error.constraint() {
                Some("cp_users_pkey") => StorageError::UserAlreadyExists,
                Some("cp_users_oidc_subject") => StorageError::OidcSubjectConflict,
                _ => {
                    let message = db_error.message();
                    if message.contains("cp_users_pkey") {
                        StorageError::UserAlreadyExists
                    } else if message.contains("cp_users_oidc_subject") {
                        StorageError::OidcSubjectConflict
                    } else {
                        error
                    }
                }
            };
        }
    }
    let text = error.to_string();
    if text.contains("cp_users_pkey") {
        StorageError::UserAlreadyExists
    } else if text.contains("cp_users_oidc_subject") {
        StorageError::OidcSubjectConflict
    } else {
        error
    }
}

async fn pg_delete_unbound_sessions_by_subject(
    transaction: &mut PgTx,
    oidc_subject: &str,
) -> Result<usize, StorageError> {
    let rows: Vec<(String, String)> = transaction
        .query_all(
            &q("SELECT session_hash, principal_json FROM cp_sessions WHERE user_id IS NULL"),
            binds![],
            |row| Ok((row.get::<String>(0)?, row.get::<String>(1)?)),
        )
        .await?;
    let mut deleted = 0usize;
    for (session_hash, principal_json) in rows {
        if super::session_principal_matches_subject(&principal_json, oidc_subject) {
            let changed = transaction
                .execute(
                    &q("DELETE FROM cp_sessions WHERE session_hash = ?1"),
                    binds![session_hash],
                )
                .await?;
            deleted += changed as usize;
        }
    }
    Ok(deleted)
}

