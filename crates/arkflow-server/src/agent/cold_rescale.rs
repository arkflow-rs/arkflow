//! Fresh Linux worker for ci/docker-cold-rescale. The driver supplies only
//! addresses, a disposable shared directory and the phase number. The real
//! Agent runtime performs recovery, TCP routing, barriers and final sealing.
use super::kernel::{JobRuntime, SplitPlacementPayload};
use arkflow_core::codec::Codec;
use arkflow_core::executor::remote::{DataPlaneCredentials, NetworkManager, NetworkManagerConfig};
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder};
use arkflow_core::job::{key_group_for_key, JobPlan};
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::processor::{register_processor_builder, Processor, ProcessorBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, ProcessResult, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::Int64Array;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const JOB: &str = "cold-rescale";
const CONNECTOR: &str = "cold-rescale-probe";

#[derive(Default)]
struct Feed {
    release: AtomicBool,
    acked: AtomicBool,
    read: AtomicBool,
    rows: Mutex<Vec<[i64; 3]>>,
}

#[async_trait]
impl Ack for Feed {
    async fn ack(&self) -> Result<(), Error> {
        assert!(!self.acked.swap(true, Ordering::SeqCst));
        Ok(())
    }
}

#[derive(Clone)]
struct Probe {
    part: usize,
    width: usize,
    epoch: usize,
    feed: Arc<Feed>,
}

struct Partition(Probe, AtomicBool);

#[async_trait]
impl Input for Partition {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    fn supports_partitioning(&self) -> bool {
        true
    }

    fn assign_partition(&self, partition: u32) -> Result<(), Error> {
        assert_eq!(partition as usize, self.0.part);
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        let p = &self.0;
        p.feed.read.store(true, Ordering::SeqCst);
        while !p.feed.release.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if self.1.swap(true, Ordering::SeqCst) {
            return std::future::pending().await;
        }
        // Assign every key to a source OTHER than the key-group owner.
        // Every row must traverse a TCP edge. One bounded batch per source.
        let mut keys = Vec::new();
        let mut seq = Vec::new();
        for k in 0_i64..16 {
            let group = key_group_for_key(&k.to_be_bytes(), 16)? as usize;
            let owner = ((group + 1) * p.width - 1) / 16;
            if (owner + 1) % p.width == p.part {
                for n in 0..=(k as usize + p.epoch) % 3 {
                    keys.push(k);
                    seq.push(100 * p.epoch as i64 + k * 3 + n as i64);
                }
            }
        }
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("key", DataType::Int64, false),
                Field::new("seq", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from(keys)),
                Arc::new(Int64Array::from(seq)),
            ],
        )
        .unwrap();
        Ok((Arc::new(MessageBatch::new_arrow(batch)), p.feed.clone()))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

impl InputBuilder for Probe {
    fn build(
        &self,
        _: Option<&str>,
        _: &Option<Value>,
        _: Option<Arc<dyn Codec>>,
        _: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(Partition(self.clone(), AtomicBool::new(false))))
    }
}

impl OutputBuilder for Probe {
    fn build(
        &self,
        _: Option<&str>,
        _: &Option<Value>,
        _: Option<Arc<dyn Codec>>,
        _: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
impl Output for Probe {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        let batch = msg.record_batch();
        let col = |name| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
        };
        let (key, seq, count) = (col("key"), col("seq"), col("__arkflow_state_count"));
        let mut rows = self.feed.rows.lock().unwrap();
        for i in 0..batch.num_rows() {
            rows.push([key.value(i), seq.value(i), count.value(i)]);
        }
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

impl ProcessorBuilder for Probe {
    fn build(
        &self,
        _: Option<&str>,
        _: &Option<Value>,
        _: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        Ok(Arc::new(self.clone()))
    }
}

#[async_trait]
impl Processor for Probe {
    async fn process(&self, msg: MessageBatchRef) -> Result<ProcessResult, Error> {
        // Counting is performed by the kernel's actual StatefulOperator.
        Ok(ProcessResult::Single(msg))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

fn plan(root: &Path, width: usize) -> JobPlan {
    let spec = serde_json::from_value(json!({
        "id": JOB, "version": 1, "placement": "split", "rescale": true,
        "max_parallelism": 16, "parallelism": width,
        "operators": [
            {"id":"source","kind":"source"},
            {"id":"agg","kind":"map","stateful":true,"key_field":"key","config":{"type":CONNECTOR}},
            {"id":"sink","kind":"sink","key_field":"key"}
        ],
        "edges": [
            {"id":"in","from":"source","to":"agg","partitioned":true},
            {"id":"out","from":"agg","to":"sink","partitioned":true}
        ],
        "sources":[{"operator_id":"source","input_type":CONNECTOR,"time":{"mode":"processing_time"}}],
        "sinks":[{"operator_id":"sink","output_type":CONNECTOR}],
        "state":{"backend":"embedded_kv","durability":"durable","root":"work"},
        "checkpoint":{"object_store_uri":url::Url::from_directory_path(root.join("store")).unwrap().to_string()}
    })).unwrap();
    JobPlan::compile(spec).unwrap()
}

fn put(path: PathBuf, value: Value) {
    let staging = path.with_extension("tmp");
    fs::write(&staging, serde_json::to_vec(&value).unwrap()).unwrap();
    fs::rename(staging, path).unwrap();
}

async fn wait_for(path: &Path) {
    tokio::time::timeout(Duration::from_secs(120), async {
        while !path.exists() {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()));
}

async fn barrier(dir: &Path, width: usize, part: usize, name: &str, value: Value) {
    put(dir.join(format!("{name}-{part}.json")), value);
    for index in 0..width {
        wait_for(&dir.join(format!("{name}-{index}.json"))).await;
    }
}

async fn state(runtime: &JobRuntime) -> Value {
    let state = runtime.tasks.lock().await[JOB].state.clone();
    let snapshot = state.snapshot().unwrap();
    assert!(snapshot.verify());
    serde_json::to_value(snapshot).unwrap()
}

// Match an established connection to the expected destination by socket inode,
// not just by IP. /proc/self/net/tcp includes other processes in this netns.
fn witness_tcp(local: Ipv4Addr, remote: SocketAddrV4) -> Value {
    let sockets: BTreeSet<_> = fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
        .collect();
    let decode = |endpoint: &str| {
        let (ip, port) = endpoint.split_once(':').unwrap();
        SocketAddrV4::new(
            Ipv4Addr::from(u32::from_str_radix(ip, 16).unwrap().to_ne_bytes()),
            u16::from_str_radix(port, 16).unwrap(),
        )
    };
    let table = fs::read_to_string("/proc/self/net/tcp").unwrap();
    for line in table.lines().skip(1) {
        let row: Vec<_> = line.split_whitespace().collect();
        if row.len() > 9
            && row[3] == "01"
            && sockets.contains(&PathBuf::from(format!("socket:[{}]", row[9])))
            && decode(row[2]) == remote
            && *decode(row[1]).ip() == local
        {
            return json!({"local":decode(row[1]),"peer":remote,"inode":row[9]});
        }
    }
    panic!("worker has no established TCP connection from {local} to {remote}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "run via ci/docker-cold-rescale/run.py in isolated processes or containers"]
async fn worker() {
    let var = |name: &str| std::env::var(format!("ARKFLOW_COLD_{name}")).unwrap();
    let root = PathBuf::from(var("ROOT"));
    let epoch: usize = var("EPOCH").parse().unwrap();
    let part: usize = var("PART").parse().unwrap();
    let width: usize = var("WIDTH").parse().unwrap();
    assert!(root.is_absolute() && (2..=3).contains(&width) && part < width && epoch < 3);
    assert!(
        !Path::new("work").exists(),
        "live state directory already exists"
    );
    let phase = root.join(format!("phase-{epoch}"));
    assert!(phase.is_dir());
    let netns = fs::read_link("/proc/self/ns/net").unwrap();
    let ips: Vec<Ipv4Addr> = var("IPS").split(',').map(|s| s.parse().unwrap()).collect();
    assert_eq!(ips.len(), width);
    match var("MODE").as_str() {
        "docker" => {
            assert!(ips.iter().all(Ipv4Addr::is_private));
            assert_eq!(ips.iter().collect::<BTreeSet<_>>().len(), width);
        }
        "process" => assert!(ips.iter().all(|a| *a == Ipv4Addr::LOCALHOST)),
        _ => panic!("unknown cold runner mode"),
    }
    let addr = ips[part];
    let probe = Arc::new(Probe {
        part,
        epoch,
        width,
        feed: Arc::default(),
    });
    register_input_builder(CONNECTOR, probe.clone()).unwrap();
    register_processor_builder(CONNECTOR, probe.clone()).unwrap();
    register_output_builder(CONNECTOR, probe.clone()).unwrap();

    let plan = plan(&root, width);
    let generation = epoch as u64 + 1;
    let nodes: Vec<_> = (0..width).map(|i| format!("host-{epoch}-{i}")).collect();
    let name = &nodes[part];
    let manager = NetworkManager::with_config(NetworkManagerConfig {
        credentials: Some(
            DataPlaneCredentials::new(name, fs::read(phase.join("key")).unwrap()).unwrap(),
        ),
        ..Default::default()
    })
    .unwrap();
    let network = manager.spawn();
    let port = manager.bind_tcp((addr, 0).into()).await.unwrap();
    barrier(
        &phase,
        width,
        part,
        "bound",
        json!({"ip":addr,"port":port,"node":name,"netns":netns,"fresh_work":true,"pid":std::process::id()}),
    )
    .await;
    let mut ports = BTreeMap::new();
    for (i, id) in nodes.iter().enumerate() {
        let peer: Value =
            serde_json::from_slice(&fs::read(phase.join(format!("bound-{i}.json"))).unwrap())
                .unwrap();
        assert_eq!(peer["node"], *id);
        let ip = peer["ip"].as_str().unwrap();
        assert_eq!(ip, ips[i].to_string());
        ports.insert(
            id.clone(),
            format!("{ip}:{}", peer["port"].as_u64().unwrap()),
        );
    }
    // Every input batch targets the preceding owner's data-plane listener.
    let destination = ports[&nodes[(part + width - 1) % width]].parse().unwrap();
    let attempts = plan.assignments_for_nodes(&nodes, generation).unwrap();
    let tasks = attempts
        .iter()
        .map(|a| a.task_id.clone())
        .collect::<Vec<_>>();
    let split = SplitPlacementPayload {
        task_nodes: Some(
            attempts
                .iter()
                .map(|a| (a.task_id.clone(), a.node_id.clone()))
                .collect(),
        ),
        node_data_ports: ports,
        recovery_required: epoch > 0,
        ..Default::default()
    };
    let assigned = attempts
        .into_iter()
        .filter(|a| &a.node_id == name)
        .collect::<Vec<_>>();
    assert_eq!(assigned.len(), 3);
    let runtime = JobRuntime {
        data_plane: Some(manager.clone()),
        ..Default::default()
    };
    let prior = epoch.checked_sub(1).map(|e| format!("cut-{e}"));
    // Exercise the exact preflight predicate used by Hub recovery as well
    // as the actual Agent restore. No Hub process or scheduler is mocked.
    if let Some(id) = prior.as_deref() {
        let record = crate::storage::JobCheckpointRecord {
            job_id: JOB.into(),
            job_version: 1,
            checkpoint_id: id.into(),
            kind: "checkpoint".into(),
            status: "completed".into(),
            manifest_uri: None,
            format_version: 1,
            created_at_ms: 0,
            updated_at_ms: 0,
        };
        let valid = super::checkpoint::recovery_record_is_valid(&plan.spec, &record);
        assert_eq!(valid, !phase.join("missing-object").exists());
        put(phase.join(format!("preflight-{part}.json")), json!(valid));
    }
    // Offer input immediately in the negative case. The positive restore gate
    // must not be what prevents an incomplete restore from processing a batch.
    let missing = phase.join("missing-object").exists();
    probe.feed.release.store(missing, Ordering::SeqCst);
    let started = runtime
        .start(plan, assigned, generation, prior, false, name, &split)
        .await;
    if missing {
        let error = started.expect_err("an incomplete cut unexpectedly started");
        assert!(error.contains("missing state snapshot"), "{error}");
        let tasks = runtime.tasks.lock().await.len();
        let read = probe.feed.read.load(Ordering::SeqCst);
        let acked = probe.feed.acked.load(Ordering::SeqCst);
        let rows = probe.feed.rows.lock().unwrap().clone();
        assert!(tasks == 0 && !read && !acked && rows.is_empty());
        put(
            phase.join(format!("rejected-{part}.json")),
            json!({"error":error,"tasks":tasks,"read":read,"acked":acked,"rows":rows}),
        );
        manager.shutdown();
        network.abort();
        return;
    }
    started.unwrap();
    let initial = state(&runtime).await;
    barrier(&phase, width, part, "restored", initial).await;
    probe.feed.release.store(true, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(90), async {
        while !probe.feed.acked.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
            let failures = runtime.take_finished().await;
            assert!(failures.is_empty(), "premature kernel exit: {failures:?}");
        }
    })
    .await
    .expect("source batch did not receive a real end-to-end ACK");
    barrier(&phase, width, part, "acked", json!(true)).await;
    barrier(&phase, width, part, "tcp", witness_tcp(addr, destination)).await;
    let cut = format!("cut-{epoch}");
    runtime
        .checkpoint(JOB, &cut, generation, false, name)
        .await
        .unwrap();
    let final_state = state(&runtime).await;
    let rows = probe.feed.rows.lock().unwrap().clone();
    barrier(
        &phase,
        width,
        part,
        "snapshot",
        json!({"state":final_state,"rows":rows}),
    )
    .await;
    if part == 0 {
        runtime
            .aggregate_checkpoint(JOB, &cut, generation, false, &nodes, &tasks)
            .await
            .unwrap();
        put(phase.join("committed.json"), json!({"cut":cut}));
    }
    wait_for(&phase.join("committed.json")).await;
    runtime.stop_all().await;
    manager.shutdown();
    network.abort();
}
