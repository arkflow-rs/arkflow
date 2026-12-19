//! Replayable test connectors and bounded Hub/Agent tasks. Recovery artifacts
//! are produced exclusively by the real Agent kernels, never by this fixture.

use arkflow_core::checkpoint::SourcePosition;
use arkflow_core::codec::Codec;
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder};
use arkflow_core::output::{register_output_builder, Output, OutputBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, Resource};
use arkflow_server::agent::{self, NodeAgentConfig};
use arkflow_server::hub::{AgentCommand, AgentOperation, Hub, HubConfig};
use arkflow_server::storage::{ControlPlaneStore, JobRecord, StorageActor};
use arkflow_server::{hub_router, ServerConfig};
use async_trait::async_trait;
use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::middleware::{self, Next};
use axum::response::Response;
use datafusion::arrow::array::{Int64Array, StringArray, UInt64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Feed {
    available: AtomicU64,
    acknowledged: AtomicU64,
    rows: Mutex<Vec<(u64, i64)>>,
    restored: Mutex<Vec<u64>>,
}

/// Each reader starts at zero and can only reach its previous cursor through
/// Input::restore_positions. New records can be published while it is paused.
#[derive(Clone)]
pub(super) struct ReplayFixture {
    pub input_type: String,
    pub output_type: String,
    keys_per_feed: u64,
    feeds: BTreeMap<String, Arc<Feed>>,
}

impl ReplayFixture {
    pub fn register(job_id: &str) -> Self {
        Self::register_with_keys(job_id, 1)
    }

    pub fn register_with_keys(job_id: &str, keys_per_feed: u64) -> Self {
        assert!(keys_per_feed > 0);
        let fixture = Self {
            keys_per_feed,
            input_type: format!("{job_id}-replay"),
            output_type: format!("{job_id}-collect"),
            feeds: ["source-a", "source-b"]
                .into_iter()
                .map(|source| (source.to_owned(), Arc::new(Feed::default())))
                .collect(),
        };
        register_input_builder(&fixture.input_type, Arc::new(fixture.clone())).unwrap();
        register_output_builder(&fixture.output_type, Arc::new(fixture.clone())).unwrap();
        fixture
    }

    fn feed(&self, config: &Option<serde_json::Value>) -> (String, Arc<Feed>) {
        let source = config.as_ref().unwrap()["source"].as_str().unwrap();
        (source.to_owned(), self.feeds[source].clone())
    }

    pub fn publish_through(&self, count: u64) {
        for feed in self.feeds.values() {
            feed.available.store(count, Ordering::SeqCst);
        }
    }

    pub fn settled(&self, count: u64) -> bool {
        self.feeds.values().all(|feed| {
            let rows = feed.rows.lock().unwrap();
            feed.acknowledged.load(Ordering::SeqCst) == count
                && (0..count).all(|sequence| rows.iter().any(|row| row.0 == sequence))
        })
    }

    pub fn diagnostics(&self) -> serde_json::Value {
        self.feeds
            .iter()
            .map(|(source, feed)| {
                (
                    source.clone(),
                    serde_json::json!({
                        "available": feed.available.load(Ordering::SeqCst),
                        "acknowledged": feed.acknowledged.load(Ordering::SeqCst),
                        "rows": *feed.rows.lock().unwrap(),
                        "restored": *feed.restored.lock().unwrap(),
                    }),
                )
            })
            .collect::<serde_json::Map<_, _>>()
            .into()
    }

    /// The capture-to-stop window is the documented replay boundary: a row
    /// processed there may be delivered again after resume. Assert no loss,
    /// in-order delivery, and monotonic keyed counts instead of exactly-once.
    pub fn assert_rows(&self, count: u64) {
        for (source, feed) in &self.feeds {
            let rows = feed.rows.lock().unwrap();
            for sequence in 0..count {
                assert!(
                    rows.iter().any(|row| row.0 == sequence),
                    "{source}: sequence {sequence} was never delivered: {rows:?}"
                );
            }
            assert!(
                rows.iter().all(|row| row.0 < count),
                "{source}: delivered a row beyond the published frontier: {rows:?}"
            );
            assert!(
                rows.windows(2).all(|pair| pair[0].0 <= pair[1].0),
                "{source}: out-of-order delivery: {rows:?}"
            );
            assert!(
                rows.windows(2).all(|pair| pair[0].1 <= pair[1].1),
                "{source}: keyed state count regressed: {rows:?}"
            );
            assert!(
                rows.last().is_none_or(|row| row.1 >= count as i64),
                "{source}: keyed state did not advance to the published frontier: {rows:?}"
            );
        }
    }

    pub fn assert_restored(&self, offsets: &[u64]) {
        for (source, feed) in &self.feeds {
            assert_eq!(
                *feed.restored.lock().unwrap(),
                offsets,
                "{source}: each new reader must restore the selected manifest cursor"
            );
        }
    }
}

struct ReplayInput {
    source: String,
    keys_per_feed: u64,
    feed: Arc<Feed>,
    next: AtomicU64,
    acknowledged: Arc<AtomicU64>,
}

struct SequenceAck {
    next: u64,
    acknowledged: Arc<AtomicU64>,
    feed: Arc<Feed>,
}

#[async_trait]
impl Ack for SequenceAck {
    async fn ack(&self) -> Result<(), Error> {
        // One FIFO source -> processor -> sink path per component: successful
        // sink writes acknowledge in sequence, including across a barrier.
        self.acknowledged.fetch_max(self.next, Ordering::SeqCst);
        self.feed
            .acknowledged
            .fetch_max(self.next, Ordering::SeqCst);
        Ok(())
    }
}

#[async_trait]
impl Input for ReplayInput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        loop {
            // The only await precedes cursor mutation: a checkpoint or stop
            // cancelling this read cannot consume a record without delivery.
            tokio::time::sleep(Duration::from_millis(5)).await;
            let sequence = self.next.load(Ordering::SeqCst);
            if sequence >= self.feed.available.load(Ordering::SeqCst) {
                continue;
            }
            let key = if self.keys_per_feed == 1 {
                self.source.clone()
            } else {
                format!("{}-{}", self.source, sequence % self.keys_per_feed)
            };
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("key", DataType::Utf8, false),
                    Field::new("sequence", DataType::UInt64, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![key.as_str()])),
                    Arc::new(UInt64Array::from(vec![sequence])),
                ],
            )
            .map_err(|error| Error::Read(error.to_string()))?;
            self.next.store(sequence + 1, Ordering::SeqCst);
            return Ok((
                Arc::new(MessageBatch::new_arrow(batch)),
                Arc::new(SequenceAck {
                    next: sequence + 1,
                    acknowledged: self.acknowledged.clone(),
                    feed: self.feed.clone(),
                }),
            ));
        }
    }

    async fn current_positions(&self) -> Result<Vec<SourcePosition>, Error> {
        Ok(vec![SourcePosition {
            topic: Some(self.source.clone()),
            partition: 0,
            offset: self.acknowledged.load(Ordering::SeqCst),
        }])
    }

    async fn restore_positions(&self, positions: &[SourcePosition]) -> Result<(), Error> {
        let position = positions
            .iter()
            .find(|position| {
                position.topic.as_deref() == Some(self.source.as_str()) && position.partition == 0
            })
            .ok_or_else(|| Error::Process(format!("missing cursor for {}", self.source)))?;
        self.next.store(position.offset, Ordering::SeqCst);
        self.acknowledged.store(position.offset, Ordering::SeqCst);
        self.feed.restored.lock().unwrap().push(position.offset);
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

impl InputBuilder for ReplayFixture {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        let (source, feed) = self.feed(config);
        Ok(Arc::new(ReplayInput {
            source,
            keys_per_feed: self.keys_per_feed,
            feed,
            next: AtomicU64::new(0),
            acknowledged: Arc::new(AtomicU64::new(0)),
        }))
    }
}

struct CollectOutput(Arc<Feed>);

#[async_trait]
impl Output for CollectOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, batch: MessageBatchRef) -> Result<(), Error> {
        let record = batch.record_batch();
        let sequences = record
            .column_by_name("sequence")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let counts = record
            .column_by_name("__arkflow_state_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut rows = self.0.rows.lock().unwrap();
        for index in 0..record.num_rows() {
            rows.push((sequences.value(index), counts.value(index)));
        }
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

impl OutputBuilder for ReplayFixture {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(CollectOutput(self.feed(config).1)))
    }
}

/// Abort on unwinding as well as on a bounded graceful-shutdown timeout.
/// Nothing spawned by these tests may survive a failing assertion.
pub(super) struct SmokeTask {
    cancellation: CancellationToken,
    task: JoinHandle<()>,
}

impl SmokeTask {
    fn spawn(
        cancellation: CancellationToken,
        future: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Self {
        Self {
            cancellation,
            task: tokio::spawn(future),
        }
    }

    pub async fn shutdown(mut self) {
        self.cancellation.cancel();
        match tokio::time::timeout(Duration::from_secs(15), &mut self.task).await {
            Ok(result) => result.expect("smoke task panicked"),
            Err(_) => {
                self.task.abort();
                let _ = (&mut self.task).await;
                panic!("smoke task did not shut down within 15 seconds");
            }
        }
    }
}

impl Drop for SmokeTask {
    fn drop(&mut self) {
        self.cancellation.cancel();
        self.task.abort();
    }
}

pub(super) fn start_agents(hub_url: &str) -> Vec<SmokeTask> {
    start_named_agents(hub_url, &["node-a", "node-b"])
}

pub(super) fn start_named_agents(hub_url: &str, nodes: &[&str]) -> Vec<SmokeTask> {
    nodes
        .iter()
        .copied()
        .map(|node_id| {
            let cancellation = CancellationToken::new();
            let agent_stop = cancellation.clone();
            let config = NodeAgentConfig {
                hub_url: hub_url.to_owned(),
                hub_urls: vec![hub_url.to_owned()],
                api_prefix: "/api/v1".into(),
                node_id: node_id.into(),
                node_token: String::new(),
                boot_id: format!("pause-smoke-{node_id}"),
                heartbeat_interval: Duration::from_millis(50),
                report_interval: Duration::from_millis(50),
                poll_interval: Duration::from_millis(20),
                data_port: None,
                data_host: None,
                node_credential_file: None,
                tls_ca: None,
                tls_cert: None,
                tls_key: None,
            };
            SmokeTask::spawn(cancellation, async move {
                agent::run(super::empty_control_plane(), config, agent_stop)
                    .await
                    .unwrap();
            })
        })
        .collect()
}

/// Hold a real Hub poll response after the operation is leased but before
/// the Agent can receive it. The harness does not edit responses or fake
/// observations. A blocked poll can briefly delay that Agent's heartbeat.
pub(super) struct CommandDeliveryGate {
    operation: AgentOperation,
    node_id: String,
    armed: AtomicBool,
    entered: Notify,
    release: CancellationToken,
}

impl CommandDeliveryGate {
    pub(super) fn new(node_id: &str, operation: AgentOperation) -> Self {
        Self {
            operation,
            node_id: node_id.into(),
            armed: AtomicBool::new(false),
            entered: Notify::new(),
            release: CancellationToken::new(),
        }
    }

    pub(super) fn arm(&self) {
        assert!(!self.armed.swap(true, Ordering::SeqCst));
    }

    pub(super) async fn wait_until_entered(&self) {
        tokio::time::timeout(Duration::from_secs(60), self.entered.notified())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "{} never leased on {}",
                    self.operation.as_str(),
                    self.node_id
                )
            });
    }

    pub(super) fn release(&self) {
        self.release.cancel();
    }

    async fn before_delivery(&self, polled: &[AgentCommand]) {
        if !self.release.is_cancelled()
            && self.armed.load(Ordering::SeqCst)
            && polled.iter().any(|command| {
                command.node_id == self.node_id && command.operation == self.operation
            })
        {
            self.entered.notify_one();
            self.release.cancelled().await;
        }
    }
}

pub(super) struct HubHarness {
    pub hub: Hub,
    pub address: SocketAddr,
    pub url: String,
    tasks: Vec<SmokeTask>,
}

impl HubHarness {
    pub async fn start(
        sqlite_path: &Path,
        address: SocketAddr,
        commands: Arc<Mutex<Vec<AgentCommand>>>,
    ) -> Self {
        Self::start_with_gates(sqlite_path, address, commands, Vec::new()).await
    }

    pub async fn start_with_gates(
        sqlite_path: &Path,
        address: SocketAddr,
        commands: Arc<Mutex<Vec<AgentCommand>>>,
        gates: Vec<Arc<CommandDeliveryGate>>,
    ) -> Self {
        Self::start_with_auth(sqlite_path, address, commands, gates, None).await
    }

    pub(super) async fn start_with_auth(
        sqlite_path: &Path,
        address: SocketAddr,
        commands: Arc<Mutex<Vec<AgentCommand>>>,
        gates: Vec<Arc<CommandDeliveryGate>>,
        auth: Option<(&str, &str)>,
    ) -> Self {
        // A new backend and actor on every invocation, including restart. No
        // in-memory Job, session, checkpoint or operation cache is reused.
        let store = ControlPlaneStore::open(sqlite_path.to_str().unwrap())
            .await
            .unwrap();
        let hub = Hub::with_storage(
            HubConfig {
                operator_token: auth.map(|(operator, _)| operator.to_owned()),
                node_token: auth.map(|(_, node)| node.to_owned()),
                insecure_local: auth.is_none(),
                lease_ttl_ms: 2_000,
                poll_interval_ms: 20,
                session_ttl_ms: 2_000,
                approval_required: false,
                approval_ttl_ms: arkflow_server::hub::default_approval_ttl_ms(),
            },
            StorageActor::start(store, 128),
        );
        hub.recover_persisted_state().await.unwrap();
        let listener = TcpListener::bind(address).await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = hub_router(hub.clone(), &ServerConfig::default()).layer(middleware::from_fn(
            move |request: Request, next: Next| {
                let commands = commands.clone();
                let gates = gates.clone();
                async move {
                    let capture = request.uri().path() == "/api/v1/agent/commands";
                    let response = next.run(request).await;
                    if !capture || !response.status().is_success() {
                        return response;
                    }
                    // Observe exactly what the real Agent receives; neither
                    // steal a poll nor synthesize a command or result.
                    let (parts, body) = response.into_parts();
                    let bytes = to_bytes(body, 4 * 1024 * 1024).await.unwrap();
                    let polled: Vec<AgentCommand> = serde_json::from_slice(&bytes).unwrap();
                    commands.lock().unwrap().extend(polled.iter().cloned());
                    for gate in &gates {
                        gate.before_delivery(&polled).await;
                    }
                    Response::from_parts(parts, Body::from(bytes))
                }
            },
        ));
        let cancellation = CancellationToken::new();
        let server_stop = cancellation.clone();
        let server = SmokeTask::spawn(cancellation, async move {
            axum::serve(listener, app.into_make_service())
                .with_graceful_shutdown(server_stop.cancelled_owned())
                .await
                .unwrap();
        });
        let cancellation = CancellationToken::new();
        let reconcile_stop = cancellation.clone();
        let reconcile_hub = hub.clone();
        let reconcile = SmokeTask::spawn(cancellation, async move {
            let mut tick = tokio::time::interval(Duration::from_millis(20));
            loop {
                tokio::select! {
                    _ = reconcile_stop.cancelled() => return,
                    _ = tick.tick() => {
                        // Match production ordering. These tests create only
                        // pause artifacts, without competing periodic rounds.
                        let _ = reconcile_hub.reconcile_jobs().await;
                        let _ = reconcile_hub.reconcile_job_pauses().await;
                        let _ = reconcile_hub.expire_stale_job_operations().await;
                    }
                }
            }
        });
        Self {
            hub,
            address,
            url: format!("http://{address}"),
            tasks: vec![reconcile, server],
        }
    }

    pub async fn action(&self, client: &reqwest::Client, job_id: &str, action: &str) -> JobRecord {
        let response = client
            .post(format!(
                "{}/api/v1/jobs/{job_id}/actions/{action}",
                self.url
            ))
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body = response.text().await.unwrap();
        assert_eq!(status, reqwest::StatusCode::ACCEPTED, "{action}: {body}");
        serde_json::from_str(&body).unwrap()
    }

    pub async fn shutdown(self) {
        for task in self.tasks {
            task.shutdown().await;
        }
    }
}
