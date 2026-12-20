//! Local durable rescale contract. The runner tests below use the real
//! routing graph, state journal, Redb and file checkpoint coordinator.
//! Inputs and outputs are in-process fixtures without external offsets.
use super::*;

// A bounded batch per physical input partition, then idle until the real
// checkpoint loop seals the post-ack state. No connector offsets are faked.
struct KeyedEpoch {
    width: usize,
    keys: Mutex<Option<Vec<i64>>>,
}

struct KeyedAdapter {
    width: usize,
    keys: Vec<i64>,
    output: Arc<KeyedCounts>,
}

impl JobComponentAdapter for KeyedAdapter {
    fn build_input(&self, _: &SourceSpec, _: &Resource) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(KeyedEpoch {
            width: self.width,
            keys: Mutex::new(Some(self.keys.clone())),
        }))
    }
    fn build_output(&self, _: &SinkSpec, _: &Resource) -> Result<Arc<dyn Output>, Error> {
        Ok(self.output.clone())
    }
    fn build_processor(&self, _: &OperatorSpec, _: &Resource) -> Result<Arc<dyn Processor>, Error> {
        Ok(Arc::new(PassThroughProcessor))
    }
}

#[async_trait]
impl Input for KeyedEpoch {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    fn supports_partitioning(&self) -> bool {
        true
    }

    fn assign_partition(&self, partition: u32) -> Result<(), Error> {
        let mut keys = self.keys.lock().unwrap();
        let all = keys.take().unwrap();
        *keys = Some(
            all.into_iter()
                .skip(partition as usize)
                .step_by(self.width)
                .collect(),
        );
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        let keys = self.keys.lock().unwrap().take();
        let Some(keys) = keys else {
            return std::future::pending().await;
        };
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(keys))],
        )
        .unwrap();
        Ok((
            Arc::new(MessageBatch::new_arrow(batch)),
            Arc::new(crate::input::NoopAck),
        ))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Default)]
struct KeyedCounts(Mutex<Vec<(i64, i64)>>);

#[async_trait]
impl Output for KeyedCounts {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        let column = |name| {
            msg.record_batch()
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
        };
        let keys = column("key");
        let counts = column("__arkflow_state_count");
        self.0
            .lock()
            .unwrap()
            .extend(keys.iter().copied().zip(counts.iter().copied()));
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

async fn keyed_epochs(widths: [u32; 3]) -> Vec<Vec<(i64, i64)>> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("checkpoints");
    let store = crate::checkpoint::FileCheckpointStore::new(&root).unwrap();
    let repository = crate::checkpoint::CheckpointRepository::new(store);
    let mut spec = durable_spec(&dir.path().join("state"), &root);
    spec.max_parallelism = 16;
    spec.edges[0].partitioned = true;
    spec.edges[1].partitioned = true;
    spec.operators[2].key_field = Some("key".into());
    let mut expected = [0_i64; 16];
    let mut epochs = Vec::new();
    let mut previous = BTreeMap::new();
    for (epoch, width) in widths.into_iter().enumerate() {
        spec.parallelism = width;
        spec.rescale = epoch > 0 && widths[epoch - 1] != width;
        let plan = JobPlan::compile(spec.clone()).unwrap();
        if epoch != 0 {
            // Leave the durable start marker, but empty the live backend.
            // Only the committed, serialized cut can supply prior counters.
            assert!(durable_local_recovery_required(&plan));
            let live = local_state_backend(&plan).unwrap().unwrap();
            live.restore(&crate::state::StateSnapshot::new(1, vec![]))
                .unwrap();
            assert!(live.snapshot().unwrap().entries.is_empty());
            live.close().unwrap();
        }
        let mut keys = Vec::new();
        let mut want = Vec::new();
        for (key, total) in expected.iter_mut().enumerate() {
            for _ in 0..=(key + epoch) % 3 {
                keys.push(key as i64);
                *total += 1;
                want.push((key as i64, *total));
            }
        }
        let output = Arc::new(KeyedCounts::default());
        let runner = KeyedAdapter {
            width: width as usize,
            keys,
            output: output.clone(),
        };
        let stop = CancellationToken::new();
        let mut resources = resource();
        let run = run_job_with_checkpoints(&spec, &runner, &mut resources, stop.clone());
        tokio::pin!(run);
        let committed = async {
            loop {
                tokio::time::sleep(Duration::from_millis(15)).await;
                let Some(manifest) = latest_local_checkpoint(&root, &plan).unwrap() else {
                    continue;
                };
                if manifest.task_attempts.len() != plan.tasks.len() {
                    continue;
                }
                let Ok(snapshot) = repository.read_state_snapshot(&manifest.state_snapshots[0])
                else {
                    // Retention may advance between reading a manifest and its state.
                    continue;
                };
                if snapshot.entries.len() != expected.len() {
                    continue;
                }
                let mut seen = BTreeMap::new();
                let mut owners = BTreeMap::new();
                let mut groups = BTreeSet::new();
                for entry in snapshot.entries {
                    let bytes = entry.key.strip_prefix(b"i64").unwrap();
                    let key = i64::from_be_bytes(bytes.try_into().unwrap());
                    let owner = crate::job::task_for_key(&plan, "agg", bytes).unwrap();
                    groups.insert(
                        crate::job::key_group_for_key(bytes, spec.max_parallelism).unwrap(),
                    );
                    owners.insert(key, owner.id.clone());
                    assert_eq!(
                        entry.namespace,
                        crate::job::effective_state_namespace(
                            &spec.id,
                            spec.state.as_ref(),
                            "agg",
                            &owner.id
                        )
                    );
                    let count = serde_json::from_slice::<i64>(&entry.value).unwrap();
                    assert_eq!(
                        seen.insert(key, count),
                        None,
                        "duplicate owner for key {key}"
                    );
                }
                if expected
                    .iter()
                    .enumerate()
                    .all(|(k, v)| seen.get(&(k as i64)) == Some(v))
                {
                    assert_eq!(groups.len(), 16);
                    let moved = owners
                        .iter()
                        .filter(|(key, owner)| previous.get(*key).is_some_and(|old| old != *owner))
                        .count();
                    assert_eq!(moved, if spec.rescale { 9 } else { 0 });
                    previous = owners;
                    eprintln!(
                        "width={width} epoch={epoch} groups={} moved={moved} rows={} cut={}",
                        groups.len(),
                        want.len(),
                        manifest.checkpoint_id
                    );
                    break;
                }
            }
        };
        tokio::select! {
            result = &mut run => panic!("epoch {epoch} width {width} stopped before its cut: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(10), committed) => {
                result.unwrap_or_else(|_| panic!("no complete checkpoint for epoch {epoch} width {width}: {:?}", output.0.lock().unwrap()));
            }
        }
        stop.cancel();
        tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .unwrap()
            .unwrap();
        let mut rows = output.0.lock().unwrap().clone();
        rows.sort_unstable();
        assert_eq!(
            rows, want,
            "per-key counts after epoch {epoch} width {width}"
        );
        epochs.push(rows);
    }
    epochs
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_rescale_round_trip_matches_fixed_parallelism() {
    // With 16 groups these 16 integer keys visit every group; the two
    // directions exercise both acquisition and retirement of a task.
    let control = keyed_epochs([2, 2, 2]).await;
    assert_eq!(keyed_epochs([2, 3, 2]).await, control);
}

fn persist_empty_cut(store: &crate::checkpoint::FileCheckpointStore, plan: &JobPlan, id: &str) {
    let tasks = plan
        .tasks
        .iter()
        .map(|task| task.id.clone())
        .collect::<Vec<_>>();
    persist_local_checkpoint(
        store,
        &mut Default::default(),
        plan,
        &tasks,
        plan.spec.checkpoint.as_ref().unwrap(),
        crate::state::StateSnapshot::new(1, vec![]),
        Default::default(),
        Default::default(),
        Default::default(),
        id,
    )
    .unwrap();
}

#[test]
fn local_rescale_requires_a_complete_original_task_set_and_valid_cut() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::checkpoint::FileCheckpointStore::new(dir.path()).unwrap();
    let repository = crate::checkpoint::CheckpointRepository::new(store.clone());
    let mut spec = durable_spec(&dir.path().join("state"), dir.path());
    spec.edges[0].partitioned = true;
    spec.parallelism = 2;
    let old = JobPlan::compile(spec.clone()).unwrap();
    persist_empty_cut(&store, &old, "local-proof");
    let valid = latest_local_checkpoint(dir.path(), &old).unwrap().unwrap();
    let scope = local_snapshot_scope(&old.spec, &valid.checkpoint_id).unwrap();
    spec.parallelism = 3;
    let mut target = JobPlan::compile(spec).unwrap();
    assert!(
        latest_local_checkpoint(dir.path(), &target)
            .unwrap()
            .is_none(),
        "disabled by default"
    );
    target.spec.rescale = true;
    assert_eq!(
        latest_local_checkpoint(dir.path(), &target).unwrap(),
        Some(valid.clone())
    );
    let reject = |mut manifest: crate::checkpoint::CheckpointManifest| {
        manifest.seal();
        write_manifest_under(dir.path(), &manifest);
        let result = latest_local_checkpoint(dir.path(), &target);
        if manifest.job_id != target.spec.id {
            assert!(result.unwrap().is_none(), "foreign Jobs are ignored");
        } else {
            assert!(
                result.is_err(),
                "a malformed local rescale cut must block recovery"
            );
        }
    };
    let mut partial = valid.clone();
    partial.state_snapshots.pop();
    reject(partial.clone());
    // Even an internally consistent subset of attempts/references is not a plan.
    partial.task_attempts.pop();
    reject(partial);
    let mut duplicate = valid.clone();
    duplicate.task_attempts[1] = duplicate.task_attempts[0].clone();
    reject(duplicate);
    let mut renamed = valid.clone();
    renamed.task_attempts[0].task_id = "other-0".into();
    renamed.state_snapshots[0].task_id = "other-0".into();
    reject(renamed);
    let mut foreign = valid.clone();
    foreign.job_id = JobId::new("other-job").unwrap();
    reject(foreign);
    let mut crossed = valid.clone();
    crossed.in_flight_barrier.generation += 1;
    reject(crossed);
    // A valid state object from a different checkpoint is not part of this cut.
    let mut mixed = valid.clone();
    let other = repository
        .write_state_snapshot(
            "different-cut",
            &crate::state::StateSnapshot::new(1, vec![]),
        )
        .unwrap();
    mixed.state_snapshots[0].uri = other.uri;
    reject(mixed);
    let mut unpartitioned = target.clone();
    unpartitioned.spec.edges[0].partitioned = false;
    write_manifest_under(dir.path(), &valid);
    assert!(latest_local_checkpoint(dir.path(), &unpartitioned)
        .unwrap_err()
        .to_string()
        .contains("partitioned"));
    let with_entry = |namespace: String| {
        let snapshot = crate::state::StateSnapshot::new(
            1,
            vec![crate::state::StateEntry {
                namespace,
                key: b"utf8:alpha".to_vec(),
                value: b"9".to_vec(),
                expires_at_ms: None,
            }],
        );
        let reference = repository.write_state_snapshot(&scope, &snapshot).unwrap();
        let mut cut = valid.clone();
        for item in &mut cut.state_snapshots {
            *item = crate::checkpoint::StateSnapshotRef {
                task_id: item.task_id.clone(),
                ..reference.clone()
            };
        }
        cut.seal();
        cut
    };
    reject(with_entry(
        "job:other:state:default:operator:agg:task:agg-0".into(),
    ));
    // A valid job prefix does not authorize an arbitrary old owner.
    let wrong = with_entry(crate::job::effective_state_namespace(
        &old.spec.id,
        old.spec.state.as_ref(),
        "agg",
        "agg-99",
    ));
    write_manifest_under(dir.path(), &wrong);
    assert!(latest_local_checkpoint(dir.path(), &target)
        .unwrap_err()
        .to_string()
        .contains("original key-group owner"));

    let mut bad_checksum = valid.clone();
    bad_checksum.checksum ^= 1;
    write_manifest_under(dir.path(), &bad_checksum);
    assert!(latest_local_checkpoint(dir.path(), &target)
        .unwrap()
        .is_none());

    // Task-local progress cannot be handed to newly numbered readers.
    let mut flat = valid.clone();
    flat.source_positions
        .push(crate::checkpoint::SourcePosition::for_partition(1, 17));
    let mut partitioned_time = valid.clone();
    partitioned_time.watermark_partitions.insert(
        "source-1".into(),
        vec![crate::checkpoint::WatermarkPosition::new(None, 1, 123)],
    );
    let mut positioned = valid.clone();
    positioned.source_positions_by_task.insert(
        "source-1".into(),
        vec![crate::checkpoint::SourcePosition::for_partition(1, 17)],
    );
    let mut timed = valid;
    timed.watermarks_ms.insert("source-1".into(), 123);
    for mut cut in [positioned, timed, flat, partitioned_time] {
        cut.seal();
        write_manifest_under(dir.path(), &cut);
        assert!(latest_local_checkpoint(dir.path(), &old).unwrap().is_some());
        let error = latest_local_checkpoint(dir.path(), &target).unwrap_err();
        assert!(error.to_string().contains("source progress"), "{error}");
    }
}

#[test]
fn local_rescale_rejects_same_id_spec_drift_and_legacy_cuts() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::checkpoint::FileCheckpointStore::new(dir.path()).unwrap();
    let mut spec = durable_spec(&dir.path().join("state"), dir.path());
    spec.edges[0].partitioned = true;
    spec.parallelism = 2;
    let old = JobPlan::compile(spec.clone()).unwrap();
    let id = "local-plan-drift";
    // An empty cut gives owner validation no keys to inspect; only the
    // sealed plan identity can distinguish a changed program here.
    persist_empty_cut(&store, &old, id);
    spec.rescale = true;
    spec.parallelism = 3;
    let target = JobPlan::compile(spec.clone()).unwrap();
    // An older, perfectly usable exact-width checkpoint must NOT mask
    // errors in the newest committed cut. Pin the manifest timestamp without sleeps.
    let retained = "earlier-width-three";
    persist_empty_cut(&store, &target, retained);
    let retained_manifest = dir
        .path()
        .join("checkpoints")
        .join(retained)
        .join("manifest.json");
    std::fs::File::open(retained_manifest)
        .unwrap()
        .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1))
        .unwrap();
    let mut cut = latest_local_checkpoint(dir.path(), &target)
        .unwrap()
        .unwrap();
    assert_eq!(cut.checkpoint_id, id);
    let mut disabled = target.clone();
    disabled.spec.rescale = false;
    assert!(
        latest_local_checkpoint(dir.path(), &disabled)
            .unwrap()
            .is_none(),
        "the default guard must not rewind to an earlier matching width either"
    );
    let mut partial = cut.clone();
    partial.task_attempts.pop();
    partial.state_snapshots.pop();
    partial.seal();
    write_manifest_under(dir.path(), &partial);
    assert!(latest_local_checkpoint(dir.path(), &target).is_err());
    write_manifest_under(dir.path(), &cut);
    let must_reject = |candidate: &JobPlan| {
        let error = latest_local_checkpoint(dir.path(), candidate).unwrap_err();
        assert!(error.to_string().contains("JobSpec fingerprint"), "{error}");
    };
    let mut key = spec.clone();
    key.operators[1].key_field = Some("another_key".into());
    let mut config = spec.clone();
    config.operators[1].config = serde_json::json!({"state_output_field": "other"});
    let mut topology = spec.clone();
    topology.edges[1].partitioned = true;
    let mut groups = spec;
    groups.max_parallelism *= 2;
    for changed in [key, config, topology, groups] {
        let drift = JobPlan::compile(changed).unwrap();
        assert_eq!(
            drift.tasks.iter().map(|t| &t.id).collect::<Vec<_>>(),
            target.tasks.iter().map(|t| &t.id).collect::<Vec<_>>()
        );
        must_reject(&drift);
    }
    // The old writer had no plan fingerprint. Preserve same-width restore
    // but do not infer compatibility for a width change from task IDs.
    let legacy = crate::checkpoint::CheckpointRepository::new(store)
        .write_state_snapshot(id, &crate::state::StateSnapshot::new(1, vec![]))
        .unwrap();
    for reference in &mut cut.state_snapshots {
        reference.uri.clone_from(&legacy.uri);
    }
    cut.seal();
    write_manifest_under(dir.path(), &cut);
    assert_eq!(
        latest_local_checkpoint(dir.path(), &old).unwrap().unwrap(),
        cut
    );
    must_reject(&target);
}
