use super::snapshot_layout;
use crate::agent::checkpoint::{validate_recovery_manifest, validate_recovery_snapshots};
use arkflow_core::checkpoint::{
    CheckpointBarrier, CheckpointManifest, CheckpointRepository, FileCheckpointStore,
    TaskAttemptSnapshot,
};
use arkflow_core::job::{effective_state_namespace, key_group_for_key, JobPlan};
use arkflow_core::state::{StateEntry, StateSnapshot};

fn plan(width: u32) -> JobPlan {
    let spec = serde_json::from_value(serde_json::json!({
        "id":"split", "version":1, "parallelism":width, "max_parallelism":16,
        "rescale":true, "placement":"split",
        "operators":[
            {"id":"source","kind":"source"},
            {"id":"agg","kind":"aggregate","stateful":true,"key_field":"key"},
            {"id":"sink","kind":"sink"}
        ],
        "edges":[
            {"id":"in","from":"source","to":"agg","partitioned":true},
            {"id":"out","from":"agg","to":"sink"}
        ],
        "sources":[{"operator_id":"source","input_type":"memory","time":{"mode":"processing_time"}}],
        "sinks":[{"operator_id":"sink","output_type":"drop"}],
        "state":{"backend":"embedded_kv","durability":"durable","format_version":1},
        "checkpoint":{"object_store_uri":"memory://cold"}
    })).unwrap();
    JobPlan::compile(spec).unwrap()
}

// Build a sealed three-node cut with one nonempty physical snapshot per node.
struct Cut {
    repo: CheckpointRepository<FileCheckpointStore>,
    manifest: CheckpointManifest,
    root: tempfile::TempDir,
}

impl Cut {
    fn new(legacy: bool, edit: impl FnOnce(&mut Vec<StateEntry>)) -> Self {
        let old = plan(3);
        let root = tempfile::tempdir().unwrap();
        let repo = CheckpointRepository::new(FileCheckpointStore::new(root.path()).unwrap());
        let mut manifest = CheckpointManifest {
            checkpoint_id: "cut".into(),
            job_id: old.spec.id.clone(),
            job_version: old.spec.version,
            generation: 1,
            task_attempts: vec![],
            source_positions: vec![],
            source_positions_by_task: Default::default(),
            watermarks_ms: Default::default(),
            watermark_partitions: Default::default(),
            in_flight_barrier: CheckpointBarrier {
                checkpoint_id: "cut".into(),
                generation: 1,
                trace_context: None,
            },
            state_snapshots: vec![],
            format_version: 1,
            checksum: 0,
        };
        let scope = if legacy {
            "cut".to_owned()
        } else {
            format!("cut/{}", snapshot_layout(&old.spec).unwrap())
        };
        let mut edit = Some(edit);
        for part in 0..3 {
            let node_id = format!("host-{part}");
            let k = (0_i64..16)
                .find(|k| {
                    let g = key_group_for_key(&k.to_be_bytes(), 16).unwrap();
                    ((g + 1) * 3 - 1) / 16 == part
                })
                .unwrap();
            let mut entries = vec![StateEntry {
                namespace: effective_state_namespace(
                    &old.spec.id,
                    old.spec.state.as_ref(),
                    "agg",
                    &format!("agg-{part}"),
                ),
                key: [b"i64".as_slice(), &k.to_be_bytes()].concat(),
                value: b"1".to_vec(),
                expires_at_ms: None,
            }];
            if let Some(edit) = edit.take() {
                edit(&mut entries);
            }
            let physical = repo
                .write_state_snapshot(&scope, &StateSnapshot::new(1, entries))
                .unwrap();
            for op in ["source", "agg", "sink"] {
                let task_id = format!("{op}-{part}");
                let mut reference = physical.clone();
                reference.task_id = task_id.clone();
                reference.node_id = Some(node_id.clone());
                manifest.state_snapshots.push(reference);
                manifest.task_attempts.push(TaskAttemptSnapshot {
                    attempt_id: format!("{task_id}:{node_id}:1"),
                    task_id,
                    node_id: node_id.clone(),
                });
            }
        }
        manifest.seal();
        Self {
            repo,
            manifest,
            root,
        }
    }

    // Re-seal after each edit: checksum validity alone must not hide a broken cut.
    fn check(&mut self, target: JobPlan) -> Result<(), String> {
        self.manifest.seal();
        assert!(self.manifest.verify());
        let changed = self.manifest.task_attempts.len() != target.tasks.len();
        validate_recovery_manifest(&target, "cut", 1, &self.manifest, changed)?;
        validate_recovery_snapshots(&target, &self.repo, &self.manifest, changed)
    }
}

#[test]
fn valid_cut_accepts_new_hosts_and_root() {
    let mut target = plan(2);
    target.spec.state.as_mut().unwrap().root = Some("/new-host/local".into());
    target.spec.checkpoint.as_mut().unwrap().object_store_uri = "file:///moved".into();
    Cut::new(false, |_| {}).check(target).unwrap();
}

#[test]
fn legacy_same_width_remains_readable() {
    Cut::new(true, |_| {}).check(plan(3)).unwrap();
}

#[test]
fn legacy_width_change_needs_a_fresh_checkpoint() {
    let error = Cut::new(true, |_| {}).check(plan(2)).unwrap_err();
    assert!(error.contains("original parallelism"), "{error}");
}

#[test]
fn missing_entire_task_and_reference_are_rejected() {
    let mut cut = Cut::new(false, |_| {});
    cut.manifest.task_attempts.retain(|a| a.task_id != "agg-2");
    cut.manifest
        .state_snapshots
        .retain(|r| r.task_id != "agg-2");
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn missing_entire_host_cannot_masquerade_as_same_width() {
    let mut cut = Cut::new(false, |_| {});
    cut.manifest.task_attempts.retain(|a| a.node_id != "host-2");
    cut.manifest
        .state_snapshots
        .retain(|r| r.node_id.as_deref() != Some("host-2"));
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn changed_key_field_with_unchanged_operator_ids_fails_closed() {
    let mut target = plan(2);
    target.spec.operators[1].key_field = Some("other_key".into());
    assert!(Cut::new(false, |_| {}).check(target).is_err());
}

#[test]
fn previous_key_group_owner_is_checked() {
    let mut cut = Cut::new(false, |entries| {
        let k = (0_i64..16)
            .find(|k| key_group_for_key(&k.to_be_bytes(), 16).unwrap() >= 10)
            .unwrap();
        entries[0].key = [b"i64".as_slice(), &k.to_be_bytes()].concat();
    });
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn duplicate_key_is_rejected_instead_of_last_writer_wins() {
    let mut cut = Cut::new(false, |entries| entries.push(entries[0].clone()));
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn unrelated_physical_snapshot_cannot_be_substituted() {
    let mut cut = Cut::new(false, |_| {});
    let replacement = cut.manifest.state_snapshots[0].clone();
    for r in cut.manifest.state_snapshots.iter_mut().skip(3).take(3) {
        r.uri.clone_from(&replacement.uri);
        r.checksum = replacement.checksum;
        r.bytes = replacement.bytes;
    }
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn missing_object_aborts_restore() {
    let mut cut = Cut::new(false, |_| {});
    std::fs::remove_file(cut.root.path().join(&cut.manifest.state_snapshots[3].uri)).unwrap();
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn task_bound_progress_cannot_be_silently_redistributed() {
    let mut cut = Cut::new(false, |_| {});
    cut.manifest.watermarks_ms.insert("source-2".into(), 100);
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn source_offsets_cannot_follow_key_groups() {
    let mut cut = Cut::new(false, |_| {});
    cut.manifest.source_positions_by_task.insert(
        "source-2".into(),
        vec![arkflow_core::checkpoint::SourcePosition {
            topic: Some("orders".into()),
            partition: 2,
            offset: 41,
        }],
    );
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn changed_hash_space_is_rejected() {
    let mut target = plan(2);
    target.spec.max_parallelism = 32;
    assert!(Cut::new(false, |_| {}).check(target).is_err());
}

#[test]
fn task_and_snapshot_node_must_match() {
    let mut cut = Cut::new(false, |_| {});
    cut.manifest.state_snapshots[1].node_id = Some("host-2".into());
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn state_in_a_stateless_task_is_rejected() {
    let mut cut = Cut::new(false, |entries| {
        entries[0].namespace = entries[0].namespace.replace("agg", "sink");
    });
    assert!(cut.check(plan(2)).is_err());
}

#[test]
fn non_partitioned_input_cannot_be_rehashed() {
    let mut target = plan(2);
    target.spec.edges[0].partitioned = false;
    let error = Cut::new(false, |_| {}).check(target).unwrap_err();
    assert!(error.contains("partitioned"), "{error}");
}

#[test]
fn same_width_stamped_cut_still_checks_logical_layout() {
    let mut target = plan(3);
    target.spec.operators[1].key_field = Some("other_key".into());
    assert!(Cut::new(false, |_| {}).check(target).is_err());
    let mut target = plan(3);
    target.spec.state.as_mut().unwrap().ttl_ms = Some(42);
    assert!(Cut::new(false, |_| {}).check(target).is_err());
}

#[test]
fn same_width_rejects_duplicate_attempts_even_at_snapshot_preflight() {
    let mut cut = Cut::new(false, |_| {});
    cut.manifest
        .task_attempts
        .push(cut.manifest.task_attempts[0].clone());
    assert!(cut.check(plan(3)).is_err());
    assert!(validate_recovery_snapshots(&plan(3), &cut.repo, &cut.manifest, false).is_err());
}

#[test]
fn path_aliases_do_not_count_as_legacy_or_stamped_proof() {
    for legacy in [true, false] {
        let mut cut = Cut::new(legacy, |_| {});
        for r in &mut cut.manifest.state_snapshots {
            r.uri = r.uri.replace("checkpoints/", "checkpoints//");
            // The underlying filesystem can still read this alias.
            assert!(cut.repo.read_state_snapshot(r).is_ok());
        }
        assert!(cut.check(plan(3)).is_err());
        assert!(cut.check(plan(2)).is_err());
    }
}

#[test]
fn switching_to_colocated_cannot_skip_the_split_guard() {
    let mut target = plan(2);
    target.spec.placement = arkflow_core::job::PlacementStrategy::Colocated;
    assert!(Cut::new(false, |_| {}).check(target).is_err());
}
