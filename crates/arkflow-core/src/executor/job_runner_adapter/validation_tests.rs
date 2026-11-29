use super::*;

#[test]
fn rescale_across_parallelism_fails_closed_on_recovery() {
    let mut spec = crate::job::JobSpec {
        resources: Default::default(),
        rescale: false,
        rebalance: None,
        placement: crate::job::PlacementStrategy::Colocated,
        id: JobId::new("rescale-guard").unwrap(),
        version: JobVersion(1),
        max_parallelism: 8,
        parallelism: 1,
        operators: vec![
            OperatorSpec {
                id: "source".into(),
                kind: OperatorKind::Source,
                stateful: false,
                key_field: None,
                config: serde_json::json!({}),
            },
            OperatorSpec {
                id: "sink".into(),
                kind: OperatorKind::Sink,
                stateful: false,
                key_field: None,
                config: serde_json::json!({}),
            },
        ],
        edges: vec![crate::job::EdgeSpec {
            id: "edge".into(),
            from: "source".into(),
            to: "sink".into(),
            partitioned: false,
        }],
        sources: vec![SourceSpec {
            operator_id: "source".into(),
            input_type: "vec".into(),
            codec: None,
            config: serde_json::json!({}),
            time: crate::job::TimeSpec {
                mode: crate::job::TimeMode::ProcessingTime,
                timestamp_field: None,
                watermark: None,
                allowed_lateness_ms: 0,
                late_event_policy: Default::default(),
                late_event_route: None,
            },
        }],
        sinks: vec![SinkSpec {
            operator_id: "sink".into(),
            output_type: "collect".into(),
            codec: None,
            config: serde_json::json!({}),
        }],
        state: None,
        checkpoint: None,
        recovery: Default::default(),
    };
    let manifest = crate::checkpoint::CheckpointManifest {
        checkpoint_id: "c-1".into(),
        job_id: spec.id.clone(),
        job_version: spec.version,
        generation: 1,
        task_attempts: vec![
            crate::checkpoint::TaskAttemptSnapshot {
                task_id: "source-0".into(),
                attempt_id: "source-0:n1:0".into(),
                node_id: "n1".into(),
            },
            crate::checkpoint::TaskAttemptSnapshot {
                task_id: "sink-0".into(),
                attempt_id: "sink-0:n1:0".into(),
                node_id: "n1".into(),
            },
        ],
        source_positions: Vec::new(),
        source_positions_by_task: BTreeMap::new(),
        watermarks_ms: Default::default(),
        watermark_partitions: Default::default(),
        in_flight_barrier: crate::checkpoint::CheckpointBarrier {
            checkpoint_id: "c-1".into(),
            generation: 1,
            trace_context: None,
        },
        state_snapshots: Vec::new(),
        format_version: 1,
        checksum: 0,
    };
    // Same parallelism: compatible.
    let same = JobPlan::compile(spec.clone()).unwrap();
    assert!(validate_manifest_task_compatibility(&manifest, &same).is_ok());
    // Parallelism change: fail closed with an actionable error.
    spec.parallelism = 2;
    let rescaled = JobPlan::compile(spec).unwrap();
    let error = validate_manifest_task_compatibility(&manifest, &rescaled)
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("parallelism or operator topology changed"),
        "{error}"
    );
    assert!(error.contains("fresh checkpoint"), "{error}");
}

fn rescale_job_spec(parallelism: u32) -> JobSpec {
    let mut spec = local_spec("vec", "collect");
    spec.id = JobId::new("rescale-job").unwrap();
    spec.max_parallelism = 16;
    spec.parallelism = parallelism;
    spec.state = Some(StateSpec {
        backend: "embedded_kv".into(),
        durability: StateDurability::Ephemeral,
        root: None,
        namespace: None,
        ttl_ms: None,
        format_version: 1,
        max_pending_transactions: None,
        max_staged_bytes: None,
        max_bytes: None,
    });
    spec.operators = vec![
        OperatorSpec {
            id: "source".into(),
            kind: OperatorKind::Source,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        },
        OperatorSpec {
            id: "agg".into(),
            kind: OperatorKind::Aggregate,
            stateful: true,
            key_field: Some("key".into()),
            config: serde_json::json!({}),
        },
        OperatorSpec {
            id: "sink".into(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            config: serde_json::json!({}),
        },
    ];
    spec.edges = vec![
        crate::job::EdgeSpec {
            id: "e1".into(),
            from: "source".into(),
            to: "agg".into(),
            partitioned: true,
        },
        crate::job::EdgeSpec {
            id: "e2".into(),
            from: "agg".into(),
            to: "sink".into(),
            partitioned: false,
        },
    ];
    spec
}

#[test]
fn rescale_redistributes_stateful_entries_by_key_group() {
    // Snapshot written under parallelism 1; restart under parallelism 4:
    // every entry must land on the task that owns its key group.
    let old_spec = rescale_job_spec(1);
    let old_plan = JobPlan::compile(old_spec).unwrap();
    let new_plan = JobPlan::compile(rescale_job_spec(4)).unwrap();
    let context = RescaleContext::from_plan(&new_plan).unwrap();

    let old_task = old_plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let old_namespace =
        crate::job::effective_state_namespace(&old_plan.spec.id, None, "agg", &old_task.id);
    for user_key in ["alpha", "beta", "gamma", "delta"] {
        let state_key = format!("utf8:{user_key}").into_bytes();
        let entry = crate::state::StateEntry {
            namespace: old_namespace.clone(),
            key: state_key.clone(),
            value: b"42".to_vec(),
            expires_at_ms: None,
        };
        let moved = context.redistribute(entry).unwrap();
        // The new namespace must belong to the new owning task.
        let group = crate::job::key_group_for_key(user_key.as_bytes(), 16).unwrap();
        let owner = new_plan
            .tasks
            .iter()
            .find(|task| {
                task.operator_id == "agg"
                    && task
                        .partitions
                        .iter()
                        .any(|partition| partition.key_group.contains(group))
            })
            .unwrap();
        let expected =
            crate::job::effective_state_namespace(&new_plan.spec.id, None, "agg", &owner.id);
        assert_eq!(moved.namespace, expected, "key {user_key}");
        assert_eq!(moved.key, state_key);
        assert_eq!(moved.value, b"42".to_vec());
    }
}

/// Regression (integer key encoding): the rescale parser must accept
/// both the released BARE tag form ("i64" + big-endian bytes, still what
/// the stateful operator writes so restored checkpoints keep resolving)
/// and the tagged form written by intermediate builds. The stripped
/// post-tag bytes must be EXACTLY the routing-hash input (the raw
/// big-endian value, matching `hash_column`).
#[test]
fn integer_state_keys_rescale_with_both_tag_forms() {
    let new_plan = JobPlan::compile(rescale_job_spec(4)).unwrap();
    let context = RescaleContext::from_plan(&new_plan).unwrap();
    let old_plan = JobPlan::compile(rescale_job_spec(1)).unwrap();
    let old_task = old_plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let old_namespace =
        crate::job::effective_state_namespace(&old_plan.spec.id, None, "agg", &old_task.id);
    let value: i64 = 0x0102030405060708;
    // The routing input is the bare big-endian value.
    let group = crate::job::key_group_for_key(&value.to_be_bytes(), 16).unwrap();
    let owner = new_plan
        .tasks
        .iter()
        .find(|task| {
            task.operator_id == "agg"
                && task
                    .partitions
                    .iter()
                    .any(|partition| partition.key_group.contains(group))
        })
        .unwrap();
    let expected = crate::job::effective_state_namespace(&new_plan.spec.id, None, "agg", &owner.id);
    for state_key in [
        [b"i64".as_slice(), value.to_be_bytes().as_slice()].concat(),
        [b"i64:".as_slice(), value.to_be_bytes().as_slice()].concat(),
    ] {
        let entry = crate::state::StateEntry {
            namespace: old_namespace.clone(),
            key: state_key.clone(),
            value: b"1".to_vec(),
            expires_at_ms: None,
        };
        let moved = context.redistribute(entry).unwrap();
        assert_eq!(moved.namespace, expected);
        assert_eq!(moved.key, state_key);
    }

    // Regression: a bare integer payload whose FIRST byte is ':' (0x3a)
    // must not be mistaken for the colon-delimited tag. The bare key is
    // exactly tag+width bytes long, so the length check disambiguates it
    // from the tagged form (tag+':'+width).
    let colon_leading: i64 = 0x3a02_0304_0506_0708;
    let colon_group = crate::job::key_group_for_key(&colon_leading.to_be_bytes(), 16).unwrap();
    let colon_owner = new_plan
        .tasks
        .iter()
        .find(|task| {
            task.operator_id == "agg"
                && task
                    .partitions
                    .iter()
                    .any(|partition| partition.key_group.contains(colon_group))
        })
        .unwrap();
    let colon_expected =
        crate::job::effective_state_namespace(&new_plan.spec.id, None, "agg", &colon_owner.id);
    for state_key in [
        [b"i64".as_slice(), colon_leading.to_be_bytes().as_slice()].concat(),
        [b"i64:".as_slice(), colon_leading.to_be_bytes().as_slice()].concat(),
    ] {
        let entry = crate::state::StateEntry {
            namespace: old_namespace.clone(),
            key: state_key.clone(),
            value: b"1".to_vec(),
            expires_at_ms: None,
        };
        let moved = context.redistribute(entry).unwrap();
        assert_eq!(moved.namespace, colon_expected);
        assert_eq!(moved.key, state_key);
    }
}

#[test]
fn rescale_redistributes_window_entries_stripping_window_start() {
    let old_plan = JobPlan::compile(rescale_job_spec(2)).unwrap();
    let mut window_spec = rescale_job_spec(4);
    // Turn the aggregate into a window operator so the window key layout
    // (window_start + utf8 key) applies.
    window_spec
        .operators
        .retain(|operator| operator.id != "agg");
    window_spec.operators.push(OperatorSpec {
        id: "agg".into(),
        kind: OperatorKind::Window,
        stateful: true,
        key_field: Some("key".into()),
        config: serde_json::json!({
            "trigger": "watermark",
            "kind": "tumbling",
            "size_ms": 1000,
            "key_field": "key",
            "timestamp_field": "ts",
            "value_fields": ["value"]
        }),
    });
    let new_plan = JobPlan::compile(window_spec).unwrap();
    let context = RescaleContext::from_plan(&new_plan).unwrap();

    let old_task = old_plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let old_namespace =
        crate::job::effective_state_namespace(&old_plan.spec.id, None, "agg", &old_task.id);
    // Window state key: 8-byte BE window_start + utf8 user key.
    let mut state_key = 5_000i64.to_be_bytes().to_vec();
    state_key.extend_from_slice(b"omega");
    let entry = crate::state::StateEntry {
        namespace: old_namespace,
        key: state_key.clone(),
        value: b"7".to_vec(),
        expires_at_ms: None,
    };
    let moved = context.redistribute(entry).unwrap();
    let group = crate::job::key_group_for_key(b"omega", 16).unwrap();
    let owner = new_plan
        .tasks
        .iter()
        .find(|task| {
            task.operator_id == "agg"
                && task
                    .partitions
                    .iter()
                    .any(|partition| partition.key_group.contains(group))
        })
        .unwrap();
    let expected = crate::job::effective_state_namespace(&new_plan.spec.id, None, "agg", &owner.id);
    assert_eq!(moved.namespace, expected);
    assert_eq!(moved.key, state_key);
}

#[test]
fn rescale_rejects_unknown_key_encoding() {
    let new_plan = JobPlan::compile(rescale_job_spec(4)).unwrap();
    let context = RescaleContext::from_plan(&new_plan).unwrap();
    let old_plan = JobPlan::compile(rescale_job_spec(1)).unwrap();
    let old_task = old_plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let entry = crate::state::StateEntry {
        namespace: crate::job::effective_state_namespace(
            &old_plan.spec.id,
            None,
            "agg",
            &old_task.id,
        ),
        key: b"no-known-prefix".to_vec(),
        value: Vec::new(),
        expires_at_ms: None,
    };
    assert!(context.redistribute(entry).is_err());
}

use crate::job::{
    CheckpointSpec, JobId, JobVersion, OperatorKind, OperatorSpec, SinkSpec, SourceSpec,
    StateDurability, StateSpec, TimeMode, TimeSpec,
};

fn local_spec(input_type: &str, output_type: &str) -> JobSpec {
    JobSpec {
        resources: Default::default(),
        rebalance: None,
        id: JobId::new("validate-job").unwrap(),
        version: JobVersion(1),
        max_parallelism: 1,
        parallelism: 1,
        operators: vec![
            OperatorSpec {
                id: "source".into(),
                kind: OperatorKind::Source,
                stateful: false,
                key_field: None,
                config: serde_json::json!({"type": input_type}),
            },
            OperatorSpec {
                id: "sink".into(),
                kind: OperatorKind::Sink,
                stateful: false,
                key_field: None,
                config: serde_json::json!({"type": output_type}),
            },
        ],
        edges: vec![crate::job::EdgeSpec {
            id: "source-sink".into(),
            from: "source".into(),
            to: "sink".into(),
            partitioned: false,
        }],
        sources: vec![SourceSpec {
            codec: None,
            operator_id: "source".into(),
            input_type: input_type.into(),
            config: serde_json::json!({}),
            time: TimeSpec {
                mode: TimeMode::ProcessingTime,
                timestamp_field: None,
                watermark: None,
                allowed_lateness_ms: 0,
                late_event_policy: Default::default(),
                late_event_route: None,
            },
        }],
        sinks: vec![SinkSpec {
            codec: None,
            operator_id: "sink".into(),
            output_type: output_type.into(),
            config: serde_json::json!({}),
        }],
        state: None,
        checkpoint: None,
        placement: crate::job::PlacementStrategy::Colocated,
        recovery: Default::default(),
        rescale: false,
    }
}

/// Task 2.5 / 6.1: a local Job referencing an unknown component fails
/// the side-effect-free deep build instead of failing later at runtime.
#[test]
fn validate_local_job_rejects_unknown_components() {
    let spec = local_spec("no-such-input", "no-such-output");
    let error =
        validate_local_job(&spec).expect_err("unknown input component must fail validation");
    assert!(error.to_string().contains("Unknown input type"));
}

#[test]
fn durable_local_state_reuses_a_stable_root_and_requires_a_checkpoint_after_start() {
    let temp = tempfile::tempdir().unwrap();
    let mut spec = local_spec("memory", "drop");
    spec.operators.insert(
        1,
        OperatorSpec {
            id: "aggregate".into(),
            kind: OperatorKind::Aggregate,
            stateful: true,
            key_field: Some("key".into()),
            config: serde_json::json!({}),
        },
    );
    spec.edges = vec![
        crate::job::EdgeSpec {
            id: "source-aggregate".into(),
            from: "source".into(),
            to: "aggregate".into(),
            partitioned: false,
        },
        crate::job::EdgeSpec {
            id: "aggregate-sink".into(),
            from: "aggregate".into(),
            to: "sink".into(),
            partitioned: false,
        },
    ];
    spec.state = Some(StateSpec {
        backend: "embedded_kv".into(),
        durability: StateDurability::Durable,
        root: Some(temp.path().display().to_string()),
        namespace: Some("stable".into()),
        ttl_ms: None,
        format_version: 1,
        max_pending_transactions: None,
        max_staged_bytes: None,
        max_bytes: None,
    });
    spec.checkpoint = Some(CheckpointSpec {
        interval_ms: 1_000,
        retention: 1,
        object_store_uri: format!("file://{}", temp.path().join("checkpoints").display()),
    });
    let plan = JobPlan::compile(spec).unwrap();
    let first_root = local_state_root(&plan).unwrap();
    let second_root = local_state_root(&plan).unwrap();
    assert_eq!(first_root, second_root);
    assert!(!durable_local_recovery_required(&plan));
    std::fs::create_dir_all(&first_root).unwrap();
    std::fs::write(local_state_start_marker(&plan).unwrap(), b"started\n").unwrap();
    assert!(durable_local_recovery_required(&plan));
}

#[test]
fn ephemeral_state_does_not_turn_an_empty_start_into_recovery() {
    let temp = tempfile::tempdir().unwrap();
    let mut spec = local_spec("memory", "drop");
    spec.state = Some(StateSpec {
        backend: "embedded_kv".into(),
        durability: StateDurability::Ephemeral,
        root: Some(temp.path().display().to_string()),
        namespace: None,
        ttl_ms: None,
        format_version: 1,
        max_pending_transactions: None,
        max_staged_bytes: None,
        max_bytes: None,
    });
    spec.checkpoint = None;
    let plan = JobPlan::compile(spec).unwrap();
    let first_root = local_state_root(&plan).unwrap();
    let second_root = local_state_root(&plan).unwrap();
    assert_ne!(
        first_root, second_root,
        "each ephemeral Job attempt must get an isolated state directory"
    );
    assert!(!durable_local_recovery_required(&plan));
}

#[test]
fn rescale_routing_keys_decode_every_supported_encoding() {
    let new_plan = JobPlan::compile(rescale_job_spec(4)).unwrap();
    let context = RescaleContext::from_plan(&new_plan).unwrap();
    let old_plan = JobPlan::compile(rescale_job_spec(1)).unwrap();
    let old_task = old_plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let namespace = crate::job::effective_state_namespace(
        &old_plan.spec.id,
        old_plan.spec.state.as_ref(),
        "agg",
        &old_task.id,
    );
    for key in [
        b"binary:\x01\x02".to_vec(),
        b"i8:7".to_vec(),
        b"i64:-1".to_vec(),
        b"u64:9".to_vec(),
        b"null:".to_vec(),
    ] {
        let entry = crate::state::StateEntry {
            namespace: namespace.clone(),
            key: key.clone(),
            value: b"42".to_vec(),
            expires_at_ms: None,
        };
        let moved = context.redistribute(entry).unwrap();
        assert_eq!(moved.key, key, "the state key must survive redistribution");
        assert_ne!(
            moved.namespace, namespace,
            "the entry must move to a new owner namespace"
        );
    }
}

#[test]
fn rescale_redistribute_rejects_operators_missing_from_the_plan() {
    let new_plan = JobPlan::compile(rescale_job_spec(4)).unwrap();
    let context = RescaleContext::from_plan(&new_plan).unwrap();
    let old_plan = JobPlan::compile(rescale_job_spec(1)).unwrap();
    let namespace = crate::job::effective_state_namespace(
        &old_plan.spec.id,
        old_plan.spec.state.as_ref(),
        "ghost",
        "ghost-0",
    );
    let entry = crate::state::StateEntry {
        namespace,
        key: b"utf8:k".to_vec(),
        value: Vec::new(),
        expires_at_ms: None,
    };
    let error = context
        .redistribute(entry)
        .expect_err("an operator absent from the plan can have no owner task");
    assert!(error.to_string().contains("no owner task"), "{error}");
}

#[test]
fn task_of_namespace_extracts_and_decodes_the_task_segment() {
    assert_eq!(
        RescaleContext::task_of_namespace("job:j:state:d:operator:agg:task:agg-0").unwrap(),
        "agg-0"
    );
    // The segment ends at the next separator; percent escapes decode.
    assert_eq!(
        RescaleContext::task_of_namespace("job:j:state:d:operator:agg:task:agg%3A2:x:rest")
            .unwrap(),
        "agg:2"
    );
    assert_eq!(
        RescaleContext::task_of_namespace("job:j:state:d:operator:agg:task:agg%252").unwrap(),
        "agg%2"
    );
    assert!(
        RescaleContext::task_of_namespace("job:j:state:d:operator:agg").is_err(),
        "a namespace without a task segment must be rejected"
    );
}

fn snapshot_entry(namespace: String, key: &[u8]) -> crate::state::StateEntry {
    crate::state::StateEntry {
        namespace,
        key: key.to_vec(),
        value: b"v".to_vec(),
        expires_at_ms: None,
    }
}

#[test]
fn restore_local_snapshot_rejects_format_mismatches() {
    let directory = tempfile::tempdir().unwrap();
    let backend: Arc<dyn crate::state::StateBackend> = Arc::new(
        crate::state::RedbStateBackend::open(directory.path().join("backend"), 1).unwrap(),
    );
    let repository = crate::checkpoint::CheckpointRepository::new(
        crate::checkpoint::FileCheckpointStore::new(directory.path().join("store")).unwrap(),
    );
    let plan = JobPlan::compile(rescale_job_spec(1)).unwrap();
    let old_task = plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let namespace = crate::job::effective_state_namespace(
        &plan.spec.id,
        plan.spec.state.as_ref(),
        "agg",
        &old_task.id,
    );
    // Snapshot sealed under format 2 while the backend runs format 1.
    let snapshot = crate::state::StateSnapshot::new(2, vec![snapshot_entry(namespace, b"utf8:k")]);
    let reference = repository
        .write_state_snapshot("cp-format", &snapshot)
        .unwrap();
    let manifest = crate::checkpoint::CheckpointManifest {
        checkpoint_id: "cp-format".into(),
        job_id: plan.spec.id.clone(),
        job_version: plan.spec.version,
        generation: 1,
        task_attempts: Vec::new(),
        source_positions: Vec::new(),
        source_positions_by_task: BTreeMap::new(),
        watermarks_ms: Default::default(),
        watermark_partitions: Default::default(),
        in_flight_barrier: crate::checkpoint::CheckpointBarrier {
            checkpoint_id: "cp-format".into(),
            generation: 1,
            trace_context: None,
        },
        state_snapshots: vec![reference],
        format_version: 2,
        checksum: 0,
    };
    let prefix = crate::job::state_namespace_prefix(&plan.spec.id, plan.spec.state.as_ref());
    let error = restore_local_snapshot(&repository, &manifest, &backend, &prefix, None)
        .expect_err("a foreign snapshot format must fail the restore");
    assert!(
        error
            .to_string()
            .contains("state format 2 is incompatible with local backend format 1"),
        "{error}"
    );
}

#[test]
fn restore_local_snapshot_redistributes_entries_during_rescale() {
    let directory = tempfile::tempdir().unwrap();
    let backend: Arc<dyn crate::state::StateBackend> = Arc::new(
        crate::state::RedbStateBackend::open(directory.path().join("backend"), 1).unwrap(),
    );
    let repository = crate::checkpoint::CheckpointRepository::new(
        crate::checkpoint::FileCheckpointStore::new(directory.path().join("store")).unwrap(),
    );
    let old_plan = JobPlan::compile(rescale_job_spec(1)).unwrap();
    let new_plan = JobPlan::compile(rescale_job_spec(4)).unwrap();
    let context = RescaleContext::from_plan(&new_plan).unwrap();
    let old_task = old_plan
        .tasks
        .iter()
        .find(|task| task.operator_id == "agg")
        .unwrap();
    let old_namespace = crate::job::effective_state_namespace(
        &old_plan.spec.id,
        old_plan.spec.state.as_ref(),
        "agg",
        &old_task.id,
    );
    let key = b"utf8:omega".to_vec();
    let snapshot =
        crate::state::StateSnapshot::new(1, vec![snapshot_entry(old_namespace.clone(), &key)]);
    let reference = repository
        .write_state_snapshot("cp-rescale", &snapshot)
        .unwrap();
    let manifest = crate::checkpoint::CheckpointManifest {
        checkpoint_id: "cp-rescale".into(),
        job_id: old_plan.spec.id.clone(),
        job_version: old_plan.spec.version,
        generation: 1,
        task_attempts: Vec::new(),
        source_positions: Vec::new(),
        source_positions_by_task: BTreeMap::new(),
        watermarks_ms: Default::default(),
        watermark_partitions: Default::default(),
        in_flight_barrier: crate::checkpoint::CheckpointBarrier {
            checkpoint_id: "cp-rescale".into(),
            generation: 1,
            trace_context: None,
        },
        state_snapshots: vec![reference],
        format_version: 1,
        checksum: 0,
    };
    let prefix =
        crate::job::state_namespace_prefix(&old_plan.spec.id, old_plan.spec.state.as_ref());
    restore_local_snapshot(&repository, &manifest, &backend, &prefix, Some(&context))
        .expect("rescale restore must succeed");

    // The entry moved off the old namespace onto the owning task's.
    assert!(
        backend.get(&old_namespace, &key).unwrap().is_none(),
        "the old namespace must be empty after redistribution"
    );
    let group = crate::job::key_group_for_key(b"omega", 16).unwrap();
    let owner = new_plan
        .tasks
        .iter()
        .find(|task| {
            task.operator_id == "agg"
                && task
                    .partitions
                    .iter()
                    .any(|partition| partition.key_group.contains(group))
        })
        .unwrap();
    let owner_namespace = crate::job::effective_state_namespace(
        &new_plan.spec.id,
        new_plan.spec.state.as_ref(),
        "agg",
        &owner.id,
    );
    assert_eq!(
        backend.get(&owner_namespace, &key).unwrap(),
        Some(b"v".to_vec()),
        "the entry must land on the new owning task's namespace"
    );

    // The ordinary (non-rescale) path restores entries unchanged.
    let direct = crate::state::StateSnapshot::new(
        1,
        vec![snapshot_entry(owner_namespace.clone(), b"utf8:direct")],
    );
    let reference = repository
        .write_state_snapshot("cp-direct", &direct)
        .unwrap();
    let manifest = crate::checkpoint::CheckpointManifest {
        checkpoint_id: "cp-direct".into(),
        job_id: old_plan.spec.id.clone(),
        job_version: old_plan.spec.version,
        generation: 1,
        task_attempts: Vec::new(),
        source_positions: Vec::new(),
        source_positions_by_task: BTreeMap::new(),
        watermarks_ms: Default::default(),
        watermark_partitions: Default::default(),
        in_flight_barrier: crate::checkpoint::CheckpointBarrier {
            checkpoint_id: "cp-direct".into(),
            generation: 1,
            trace_context: None,
        },
        state_snapshots: vec![reference],
        format_version: 1,
        checksum: 0,
    };
    restore_local_snapshot(&repository, &manifest, &backend, &prefix, None)
        .expect("the ordinary restore must succeed");
    assert_eq!(
        backend.get(&owner_namespace, b"utf8:direct").unwrap(),
        Some(b"v".to_vec()),
        "the non-rescale path must keep the entry's namespace"
    );
}
