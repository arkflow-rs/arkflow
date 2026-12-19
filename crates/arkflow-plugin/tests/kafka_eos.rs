/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

//! End-to-end exactly-once integration tests against a real Kafka broker.
//!
//! Spins up a single-node Confluent Kafka (KRaft) broker via `testcontainers`,
//! then drives `KafkaOutput` (exactly_once + transactional_id) through the
//! public `Output::write_batch` contract and verifies the transactional
//! semantics with a `read_committed` rdkafka consumer.
//! For an engine-process SIGKILL at the L3 commit boundary and a no-crash
//! control, see the standalone `kafka_l3_recovery.md` fixture next to this file.
//!
//! Broker choice: the spec/design name redpanda as the example broker. These
//! tests use `confluentinc/cp-kafka` because (a) it is the Kafka reference
//! implementation for transactions, (b) it is reliably pullable in CI, and
//! (c) redpanda is wire-compatible — the EOS semantics under test (atomic
//! commit, zombie fencing, the post-commit duplicate window) are identical.
//! `tasks.md` 3.1 explicitly permits a broker fallback.
//!
//! These tests are NOT `#[ignore]` — testcontainers manages the broker
//! lifecycle, so `cargo test --test kafka_eos` works wherever Docker is
//! available. All cases share one broker (fixed host port 9092) and run
//! serially; each isolates by unique topic / transactional id / group.
//!
//! Container hygiene: on hosts without a working testcontainers reaper the
//! broker container leaks when the `static` holding it is never dropped, and
//! the leftover keeps host port 9092 allocated so the NEXT run cannot start
//! its broker. Every test therefore holds a [`BrokerLease`]; the last lease
//! released removes the container (and the next lease starts a fresh one),
//! and a fresh start first sweeps leftover testcontainers cp-kafka
//! containers, which also recovers from crashed runs.

use arkflow_core::input::InputConfig;
use arkflow_core::output::{Output, OutputConfig};
use arkflow_core::{MessageBatch, MessageBatchRef, Resource};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;
use testcontainers::core::IntoContainerPort;
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

/// KRaft cluster id: must be a base64-encoded UUID (16 bytes → 22 chars,
/// no padding). An arbitrary UUID string is rejected by cp-kafka and the
/// container exits(1) before opening the Kafka port.
const CLUSTER_ID: &str = "1RlfgIc1TZWvdfLySKufPw";
/// Fixed host port so the broker's advertised listener matches where clients
/// connect (KRaft `KAFKA_ADVERTISED_LISTENERS` is baked in at startup, so the
/// host port cannot be dynamic).
const KAFKA_HOST_PORT: u16 = 9092;

/// Shared broker — started once, reused by every test to avoid the
/// fixed-port release race between back-to-back containers. Held in a
/// restart-capable slot: after the last [`BrokerLease`] releases and removes
/// the container, the next `broker_lease()` call starts a fresh one instead
/// of reusing the dead handle.
static BROKER: LazyLock<tokio::sync::Mutex<Option<ContainerAsync<GenericImage>>>> =
    LazyLock::new(|| tokio::sync::Mutex::new(None));
static ACTIVE: AtomicUsize = AtomicUsize::new(0);

/// RAII lease on the shared broker: every test acquires one; when the LAST
/// lease drops, the container is removed so a reaper-less host does not
/// leak it with host port 9092 still bound. The counter is incremented
/// while holding the broker slot lock, and the last-out cleanup re-checks
/// the counter under that same lock, so a lease can never be counted
/// against a container the cleanup just removed (or vice versa).
struct BrokerLease;

async fn broker_lease() -> Option<BrokerLease> {
    let mut broker = BROKER.lock().await;
    if broker.is_none() {
        if !docker_available() {
            eprintln!(
                "skipping kafka_eos tests: Docker is unavailable (no reachable daemon socket)"
            );
            return None;
        }
        sweep_leftover_brokers();
        *broker = Some(start_broker().await);
    }
    ACTIVE.fetch_add(1, Ordering::SeqCst);
    Some(BrokerLease)
}

impl Drop for BrokerLease {
    fn drop(&mut self) {
        ACTIVE.fetch_sub(1, Ordering::SeqCst);
        remove_shared_broker();
    }
}

/// Remove the shared broker container once no lease remains. `Drop` runs
/// inside the test's async execution context where blocking is forbidden
/// (`blocking_lock` panics), so the slot is taken with a bounded `try_lock`
/// spin; the counter is re-checked under the lock so a concurrently
/// acquired lease wins over the removal. The removal itself is async and
/// runs on a dedicated thread with its own runtime, bounded by the channel
/// receive so a wedged daemon cannot hang the test run. On failure the
/// leftover stays behind — harmless, the next run's sweep removes it.
/// Emptying the slot is what lets a later `broker_lease()` call start a
/// fresh container.
fn remove_shared_broker() {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let container = loop {
        match BROKER.try_lock() {
            Ok(mut broker) => {
                if ACTIVE.load(Ordering::SeqCst) != 0 {
                    return;
                }
                break broker.take();
            }
            Err(_) if std::time::Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(_) => return,
        }
    };
    let Some(container) = container else {
        return;
    };
    let (done, released) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            return;
        };
        if let Err(error) = runtime.block_on(container.rm()) {
            eprintln!("kafka_eos: broker container removal failed: {error}");
        }
        let _ = done.send(());
    });
    let _ = released.recv_timeout(Duration::from_secs(15));
}

/// Best-effort removal of cp-kafka testcontainers containers leaked by
/// earlier (crashed or reaper-less) runs — a leftover holding host port
/// 9092 makes every later broker start fail with "port is already
/// allocated". Filtering by testcontainers' managed-by label plus the
/// broker image keeps user containers safe; a missing `docker` CLI or
/// daemon error is silently ignored.
fn sweep_leftover_brokers() {
    let Ok(listing) = std::process::Command::new("docker")
        .args([
            "ps",
            "-aq",
            "--filter",
            "label=org.testcontainers.managed-by=testcontainers",
            "--filter",
            "ancestor=confluentinc/cp-kafka:7.5.0",
        ])
        .output()
    else {
        return;
    };
    if !listing.status.success() {
        return;
    }
    for id in String::from_utf8_lossy(&listing.stdout).split_whitespace() {
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", id])
            .output();
    }
}

/// Skip one case loudly. A green run of this suite must never mean "zero
/// assertions ran": when `ARKFLOW_REQUIRE_DOCKER` is set (CI), an unavailable
/// engine fails the case instead of passing it silently.
fn skip_without_docker(case: &str) {
    if std::env::var_os("ARKFLOW_REQUIRE_DOCKER").is_some() {
        panic!(
            "{case}: Docker is required (ARKFLOW_REQUIRE_DOCKER is set) but no daemon is reachable"
        );
    }
    eprintln!("--- SKIPPED {case}: Docker is unavailable ---");
}

/// Probe for a usable container engine: the default Unix socket or an
/// explicitly configured non-unix DOCKER_HOST.
fn docker_available() -> bool {
    if let Ok(host) = std::env::var("DOCKER_HOST") {
        // A non-unix endpoint names a reachable daemon; a unix:// endpoint
        // names the socket to probe below.
        if host.starts_with("tcp://") || host.starts_with("http://") {
            return true;
        }
        if let Some(path) = host.strip_prefix("unix://") {
            return std::path::Path::new(path).exists();
        }
    }
    // The default socket plus the paths Docker Desktop, Colima, Rancher, and
    // podman publish. A probe that only knew /var/run/docker.sock reported a
    // running daemon as absent and silently skipped every case.
    ["/var/run/docker.sock", "/run/docker.sock"]
        .iter()
        .any(|path| std::path::Path::new(path).exists())
        || std::env::var_os("HOME").is_some_and(|home| {
            let home = std::path::PathBuf::from(home);
            [
                ".docker/run/docker.sock",
                ".colima/default/docker.sock",
                ".rd/docker.sock",
                ".local/share/containers/podman/machine/podman.sock",
            ]
            .iter()
            .any(|relative| home.join(relative).exists())
        })
}

/// Register all output builders exactly once.
static INIT: std::sync::Once = std::sync::Once::new();
fn ensure_init() {
    INIT.call_once(|| {
        arkflow_plugin::input::init().expect("plugin input init");
        arkflow_plugin::output::init().expect("plugin output init");
    });
}

fn resource() -> Resource {
    Resource {
        temporary: HashMap::new(),
        input_names: std::cell::RefCell::new(vec![]),
    }
}

/// A single-row binary `MessageBatch` whose payload is the given bytes. The
/// column is `__value__` (`DEFAULT_BINARY_VALUE_FIELD`), so the default
/// no-codec encode path emits exactly one Kafka message per batch.
fn binary_batch(payload: &[u8]) -> MessageBatchRef {
    Arc::new(MessageBatch::new_binary(vec![payload.to_vec()]).expect("binary batch"))
}

/// Read one delivery from an input, retrying the input's own retryable
/// disconnections — exactly what the engine's source loop does. Freshly
/// (re)started brokers routinely surface one `Disconnection` on the first
/// read while the group join is still settling.
async fn read_with_retry(
    input: &std::sync::Arc<dyn arkflow_core::input::Input>,
) -> (
    MessageBatchRef,
    std::sync::Arc<dyn arkflow_core::input::Ack>,
) {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match tokio::time::timeout(Duration::from_secs(30), input.read()).await {
            Ok(Ok(delivery)) => return delivery,
            Ok(Err(arkflow_core::Error::Disconnection)) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "input read kept disconnecting for 30s"
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Ok(Err(error)) => panic!("input read failed: {error}"),
            Err(_) => panic!("input read blocked for 30s (no delivery arrived)"),
        }
    }
}

/// Start a single-node KRaft Kafka broker on fixed host port 9092.
async fn start_broker() -> ContainerAsync<GenericImage> {
    let image = GenericImage::new("confluentinc/cp-kafka", "7.5.0")
        .with_env_var("CLUSTER_ID", CLUSTER_ID)
        .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env_var("KAFKA_NODE_ID", "1")
        .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:29093")
        .with_env_var(
            "KAFKA_LISTENERS",
            "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:29093",
        )
        .with_env_var("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://localhost:9092")
        .with_env_var(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        )
        .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
        .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env_var("KAFKA_LOG_DIRS", "/tmp/kraft-combined")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
        .with_mapped_port(KAFKA_HOST_PORT, KAFKA_HOST_PORT.tcp())
        .with_startup_timeout(Duration::from_secs(180));
    let container = image.start().await.expect("broker container start");
    wait_for_broker("localhost:9092").await;
    container
}

/// Poll broker metadata until a Kafka client can connect (or ~90s elapse).
/// cp-kafka's stdout "ready" log line varies across versions, so a metadata
/// probe is the source of truth.
async fn wait_for_broker(brokers: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(90);
    loop {
        let ok = ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("request.timeout.ms", "3000")
            .create::<rdkafka::producer::BaseProducer>()
            .and_then(|p| p.client().fetch_metadata(None, Duration::from_secs(3)))
            .is_ok();
        if ok {
            return;
        }
        if std::time::Instant::now() > deadline {
            panic!("Kafka broker not ready (metadata probe failed) within 90s");
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn l3_suffix() -> u32 {
    std::process::id()
}

/// Build a `KafkaOutput` via the public registry path. When `exactly_once` is
/// set, `tx_id` must be provided and is used as the stable transactional id.
async fn build_output(topic: &str, exactly_once: bool, tx_id: Option<&str>) -> Arc<dyn Output> {
    build_output_with_group(topic, exactly_once, tx_id, None).await
}

/// [`build_output`] plus an L3 `offset_commit_group` (requires exactly_once).
async fn build_output_with_group(
    topic: &str,
    exactly_once: bool,
    tx_id: Option<&str>,
    group: Option<&str>,
) -> Arc<dyn Output> {
    ensure_init();
    let mut cfg = serde_json::json!({
        "brokers": ["localhost:9092"],
        "topic": {"type": "value", "value": topic},
    });
    if exactly_once {
        cfg["exactly_once"] = serde_json::json!(true);
        cfg["transactional_id"] = serde_json::json!(tx_id.expect("tx id required"));
    }
    if let Some(group) = group {
        cfg["offset_commit_group"] = serde_json::json!(group);
    }
    let out = OutputConfig {
        on_error: None,
        output_type: "kafka".into(),
        name: None,
        codec: None,
        config: Some(cfg),
    }
    .build(&resource())
    .expect("build kafka output");
    out.connect().await.expect("kafka output connect");
    out
}

/// A raw transactional producer (for the fencing test, which must control
/// transaction boundaries directly rather than through `write_batch`).
fn txn_producer(tx_id: &str) -> FutureProducer {
    ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .set("transactional.id", tx_id)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("message.timeout.ms", "15000")
        .create()
        .expect("txn producer create")
}

/// `init_transactions` is a blocking broker round-trip — run it off the async
/// worker.
async fn txn_init(producer: FutureProducer) -> FutureProducer {
    let p = producer.clone();
    tokio::task::spawn_blocking(move || p.init_transactions(Duration::from_secs(30)))
        .await
        .expect("init_transactions join")
        .expect("init_transactions");
    producer
}

/// `begin_transaction` (blocking).
async fn txn_begin(producer: &FutureProducer) {
    let p = producer.clone();
    tokio::task::spawn_blocking(move || p.begin_transaction())
        .await
        .expect("begin join")
        .expect("begin_transaction");
}

/// `commit_transaction` (blocking).
async fn txn_commit(producer: &FutureProducer) {
    let p = producer.clone();
    tokio::task::spawn_blocking(move || p.commit_transaction(Duration::from_secs(30)))
        .await
        .expect("commit join")
        .expect("commit_transaction");
}

/// `flush` (blocking) — ensure queued records reach the broker.
async fn txn_flush(producer: &FutureProducer) {
    let p = producer.clone();
    tokio::task::spawn_blocking(move || p.flush(Duration::from_secs(15)))
        .await
        .expect("flush join")
        .expect("flush");
}

/// A `read_committed` consumer (the lens through which EOS is observed).
fn read_committed_consumer(group: &str) -> StreamConsumer {
    ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .set("group.id", group)
        .set("isolation.level", "read_committed")
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "earliest")
        .set("session.timeout.ms", "10000")
        .create()
        .expect("consumer create")
}

/// Subscribe, let the group rebalance, then count non-empty messages within
/// `timeout`.
async fn subscribe_and_drain(consumer: &StreamConsumer, topic: &str, timeout: Duration) -> usize {
    consumer.subscribe(&[topic]).expect("subscribe");
    // Allow the consumer group to rebalance and acquire a partition
    // assignment before draining.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut n = 0;
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_millis(500), consumer.recv()).await {
            Ok(Ok(m)) => {
                if m.payload().is_some() {
                    n += 1;
                }
            }
            Ok(Err(_)) => {} // transient (mid-rebalance); keep going
            Err(_) => {}     // per-poll timeout; keep going until overall deadline
        }
    }
    n
}

/// L3 with frontier-clamped offsets: the group position advances inside the
/// output's transactions, lagging one batch behind (a transaction may only
/// commit the contiguous acknowledged frontier, never this batch's own
/// still-unacknowledged offsets — the at-most-one-batch tail duplication
/// bound). After two sequential consume→write→ack rounds the committed
/// position covers the FIRST message: a fresh consumer of the same group
/// redelivers at most the tail (second) message and never re-delivers the
/// first — no skip, no full replay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn l3_transactional_offset_commit_advances_the_group() {
    ensure_init();
    let Some(_broker) = broker_lease().await else {
        skip_without_docker("l3_transactional_offset_commit_advances_the_group");
        return;
    };
    let source_topic = format!("l3-src-{}", l3_suffix());
    let sink_topic = format!("l3-dst-{}", l3_suffix());
    let group = format!("l3-group-{}", l3_suffix());

    // Seed two source records (offsets 0 and 1) with distinct payloads
    // through a committed transaction.
    let seeder = txn_producer(&format!("seeder-{}", l3_suffix()));
    let _ = txn_init(seeder.clone()).await;
    seeder.begin_transaction().expect("seed begin");
    for payload in [&b"l3-payload-0"[..], &b"l3-payload-1"[..]] {
        seeder
            .send(
                FutureRecord::<str, [u8]>::to(&source_topic).payload(payload),
                rdkafka::util::Timeout::Never,
            )
            .await
            .expect("seed send");
    }
    seeder
        .commit_transaction(rdkafka::util::Timeout::After(Duration::from_secs(10)))
        .expect("seed commit");

    // L3 input: transactional offsets, same group the output commits.
    let input = InputConfig {
        input_type: "kafka".into(),
        name: None,
        codec: None,
        config: Some(serde_json::json!({
            "brokers": ["localhost:9092"],
            "topics": [source_topic],
            "consumer_group": group,
            "start_from_latest": false,
            "transactional_offsets": true,
            // These tests settle offsets one message at a time to construct
            // exact frontier states (e.g. next=8 with 8..10 in flight);
            // per-message batches are the precise tool for that.
            "batch_max_rows": 1,
        })),
    }
    .build(&resource())
    .expect("build l3 input");
    input.connect().await.expect("l3 input connect");
    let out = build_output_with_group(
        &sink_topic,
        true,
        Some(&format!("l3-txn-{}", l3_suffix())),
        Some(&group),
    )
    .await;

    // Round 1: read message 0, write (the transaction commits the clamped
    // frontier — the anchor, covering everything before this batch), ack.
    let (batch0, ack0) = read_with_retry(&input).await;
    out.write_batch(std::slice::from_ref(&batch0))
        .await
        .expect("l3 write_batch 0 commits the clamped frontier");
    ack0.ack()
        .await
        .expect("ack 0 completes (frontier only, no local store)");

    // Round 2: read message 1, write — now the frontier covers message 0, so
    // this transaction commits next=1.
    let (batch1, _ack1) = read_with_retry(&input).await;
    out.write_batch(std::slice::from_ref(&batch1))
        .await
        .expect("l3 write_batch 1 commits the settled frontier");

    // The group's committed position advanced inside the transactions and
    // covers message 0 (the one-batch lag: the tail message may replay, the
    // settled prefix may not). Close the input first so the verification
    // consumer actually receives the partition (a second member of the same
    // group would otherwise get no assignment).
    drop(out);
    input.close().await.expect("close l3 input");
    let consumer = read_committed_consumer(&group);
    consumer.subscribe(&[&source_topic]).expect("subscribe");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut redelivered: Vec<String> = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(12);
    while std::time::Instant::now() < deadline {
        if let Ok(Ok(message)) =
            tokio::time::timeout(Duration::from_millis(500), consumer.recv()).await
        {
            if let Some(payload) = message.payload() {
                redelivered.push(String::from_utf8_lossy(payload).into_owned());
            }
        }
        if redelivered.len() >= 2 {
            break;
        }
    }
    assert_eq!(
        redelivered,
        vec!["l3-payload-1".to_string()],
        "committed position covers the settled prefix (message 0) and only the \
         tail message may redeliver — empty means skipped, two means no commit"
    );

    drop(input);
}

/// Spec "位点钳制到连续前沿": a routed/split batch claims a high offset
/// (10) while the input's contiguous frontier still stands at 8 — offsets
/// 8..10 are in flight in other branches. The transaction commits 8, never
/// 11: a fresh consumer of the group still delivers 8, 9, 10. Unclamped
/// commits would skip them permanently.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn l3_clamped_offsets_never_skip_in_flight_records() {
    ensure_init();
    let Some(_broker) = broker_lease().await else {
        skip_without_docker("l3_clamped_offsets_never_skip_in_flight_records");
        return;
    };
    let source_topic = format!("l3-clamp-src-{}", l3_suffix());
    let sink_topic = format!("l3-clamp-dst-{}", l3_suffix());
    let group = format!("l3-clamp-group-{}", l3_suffix());

    // Seed 11 messages (offsets 0..=10), one payload per offset.
    let seeder = txn_producer(&format!("clamp-seeder-{}", l3_suffix()));
    let _ = txn_init(seeder.clone()).await;
    seeder.begin_transaction().expect("seed begin");
    for offset in 0..=10u32 {
        seeder
            .send(
                FutureRecord::<str, [u8]>::to(&source_topic)
                    .payload(format!("m-{offset}").as_bytes()),
                rdkafka::util::Timeout::Never,
            )
            .await
            .expect("seed send");
    }
    seeder
        .commit_transaction(rdkafka::util::Timeout::After(Duration::from_secs(10)))
        .expect("seed commit");

    // L3 input: settle offsets 0..=8 (read + ack each; the frontier then
    // stands at next=8 — offsets 8, 9, 10 remain "in flight").
    let input = InputConfig {
        input_type: "kafka".into(),
        name: None,
        codec: None,
        config: Some(serde_json::json!({
            "brokers": ["localhost:9092"],
            "topics": [source_topic],
            "consumer_group": group,
            "start_from_latest": false,
            "transactional_offsets": true,
            // These tests settle offsets one message at a time to construct
            // exact frontier states (e.g. next=8 with 8..10 in flight);
            // per-message batches are the precise tool for that.
            "batch_max_rows": 1,
        })),
    }
    .build(&resource())
    .expect("build l3 input");
    input.connect().await.expect("l3 input connect");
    for _ in 0..8 {
        let (batch, ack) = read_with_retry(&input).await;
        drop(batch);
        ack.ack().await.expect("settle ack (frontier only)");
    }

    // A routed batch claiming partition 0 / offset 10 (next=11): the
    // transaction must clamp to the frontier (8), not commit 11.
    let out = build_output_with_group(
        &sink_topic,
        true,
        Some(&format!("clamp-txn-{}", l3_suffix())),
        Some(&group),
    )
    .await;
    out.write_batch(&[routed_meta_batch(0, 10)])
        .await
        .expect("clamped transactional write");

    // A fresh consumer of the same group must deliver exactly the in-flight
    // tail 8, 9, 10 — an unclamped commit (11) would skip them forever.
    // Close the input first so the fresh consumer receives the partition (a
    // second member of the same group would otherwise get no assignment).
    drop(out);
    input.close().await.expect("close l3 input");
    let consumer = read_committed_consumer(&group);
    consumer.subscribe(&[&source_topic]).expect("subscribe");
    tokio::time::sleep(Duration::from_secs(2)).await;
    let mut delivered: Vec<String> = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while std::time::Instant::now() < deadline {
        if let Ok(Ok(message)) =
            tokio::time::timeout(Duration::from_millis(500), consumer.recv()).await
        {
            if let Some(payload) = message.payload() {
                delivered.push(String::from_utf8_lossy(payload).into_owned());
            }
        }
        if delivered.len() >= 3 && delivered.last().is_some_and(|p| p == "m-10") {
            break;
        }
    }
    assert_eq!(
        delivered,
        vec!["m-8".to_string(), "m-9".to_string(), "m-10".to_string()],
        "the transaction committed the frontier (8): the in-flight records \
         8..=10 must redeliver, not be skipped"
    );

    drop(input);
}

/// Spec "配对输入的 undo 不触 store_offset": with `transactional_offsets`
/// neither the ack nor its compensation writes the broker group position
/// locally — only output transactions move it. After ack + undo and a full
/// auto-commit window (5s default), the group still has NO committed
/// offset. (A regressed undo calling `store_offset` would surface as a
/// committed offset here once the periodic auto-commit published it.)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn l3_undo_does_not_move_the_broker_group_offset() {
    ensure_init();
    let Some(_broker) = broker_lease().await else {
        skip_without_docker("l3_undo_does_not_move_the_broker_group_offset");
        return;
    };
    let source_topic = format!("l3-undo-src-{}", l3_suffix());
    let group = format!("l3-undo-group-{}", l3_suffix());

    // Seed one record through a committed transaction.
    let seeder = txn_producer(&format!("undo-seeder-{}", l3_suffix()));
    let _ = txn_init(seeder.clone()).await;
    seeder.begin_transaction().expect("seed begin");
    seeder
        .send(
            FutureRecord::<str, [u8]>::to(&source_topic).payload(b"undo-payload"),
            rdkafka::util::Timeout::Never,
        )
        .await
        .expect("seed send");
    seeder
        .commit_transaction(rdkafka::util::Timeout::After(Duration::from_secs(10)))
        .expect("seed commit");

    let input = InputConfig {
        input_type: "kafka".into(),
        name: None,
        codec: None,
        config: Some(serde_json::json!({
            "brokers": ["localhost:9092"],
            "topics": [source_topic],
            "consumer_group": group,
            "start_from_latest": false,
            "transactional_offsets": true,
            // These tests settle offsets one message at a time to construct
            // exact frontier states (e.g. next=8 with 8..10 in flight);
            // per-message batches are the precise tool for that.
            "batch_max_rows": 1,
        })),
    }
    .build(&resource())
    .expect("build l3 input");
    input.connect().await.expect("l3 input connect");
    let (_batch, ack) = read_with_retry(&input).await;
    // Ack (advances the in-memory frontier, no local store), then compensate
    // it (rewinds the frontier; must also not store).
    ack.ack().await.expect("ack (frontier only)");
    ack.undo().await.expect("undo (frontier rewind only)");

    // Outlive the consumer's periodic auto-commit window (default 5s): a
    // local store_offset from either path would be published by now.
    tokio::time::sleep(Duration::from_millis(6500)).await;

    // Probe the group's committed offset with an assigned consumer (no group
    // join, so the input's membership is untouched).
    let probe: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", "localhost:9092")
        .set("group.id", &group)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .create()
        .expect("probe consumer");
    let mut assignment = rdkafka::topic_partition_list::TopicPartitionList::new();
    assignment.add_partition(&source_topic, 0);
    probe.assign(&assignment).expect("probe assign");
    let committed = probe
        .committed_offsets(assignment, Duration::from_secs(10))
        .expect("committed offsets");
    let elements = committed.elements();
    let element = elements
        .iter()
        .find(|element| element.topic() == source_topic && element.partition() == 0)
        .expect("the probed partition is present");
    assert_eq!(
        element.offset(),
        rdkafka::topic_partition_list::Offset::Invalid,
        "the group's broker position must be untouched by ack/undo (only \
         output transactions may move it); got {:?}",
        element.offset()
    );

    drop(input);
}

/// A single-row binary batch carrying L3 position metadata (`__meta_partition` /
/// `__meta_offset`) — the shape a routed batch brings to `write_batch` when
/// the rows claim positions beyond the input's settled frontier.
fn routed_meta_batch(partition: u32, offset: u64) -> MessageBatchRef {
    use arkflow_core::MessageBatch;
    let batch = MessageBatch::new_binary(vec![b"routed".to_vec()]).expect("binary batch");
    let record_batch: datafusion::arrow::record_batch::RecordBatch = batch.into();
    let record_batch =
        arkflow_core::metadata::with_partition(record_batch, partition).expect("partition meta");
    let record_batch =
        arkflow_core::metadata::with_offset(record_batch, offset).expect("offset meta");
    Arc::new(MessageBatch::new_arrow(record_batch))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn smoke_broker_and_roundtrip() {
    let Some(_broker) = broker_lease().await else {
        skip_without_docker("smoke_broker_and_roundtrip");
        return;
    };
    let topic = format!("eos-smoke-{}", std::process::id());
    let output = build_output(&topic, false, None).await;
    output
        .write_batch(&[binary_batch(b"one"), binary_batch(b"two")])
        .await
        .expect("non-txn write_batch");
    output.close().await.expect("output close");

    let consumer = read_committed_consumer(&topic);
    let received = subscribe_and_drain(&consumer, &topic, Duration::from_secs(20)).await;
    assert!(
        received >= 1,
        "smoke: expected at least one message, got {received}"
    );
}

/// 3.2 — One `write_batch` with N messages commits as one atomic unit: a
/// `read_committed` consumer observes all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn atomic_commit_observes_whole_batch() {
    let Some(_broker) = broker_lease().await else {
        skip_without_docker("atomic_commit_observes_whole_batch");
        return;
    };
    let topic = format!("eos-atomic-{}", std::process::id());
    let tx_id = format!("atomic-tx-{}", std::process::id());

    let output = build_output(&topic, true, Some(&tx_id)).await;
    output
        .write_batch(&[binary_batch(b"a"), binary_batch(b"b"), binary_batch(b"c")])
        .await
        .expect("transactional write_batch");
    output.close().await.expect("output close");

    let consumer = read_committed_consumer(&format!("{tx_id}-c"));
    let received = subscribe_and_drain(&consumer, &topic, Duration::from_secs(20)).await;
    assert_eq!(
        received, 3,
        "atomic commit: read_committed consumer must see all 3 messages, got {received}"
    );
}

/// 3.3 — Zombie fencing across a simulated restart. Producer 1 begins a
/// transaction and sends "zombie", then "crashes" (dropped without
/// committing). Producer 2 reuses the same `transactional.id`; its
/// `init_transactions` bumps the broker epoch and fences producer 1's
/// in-flight (uncommitted) transaction. Producer 2 then commits "winner". A
/// `read_committed` consumer sees only "winner" — the fenced "zombie" write
/// is never visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn zombie_fenced_across_restart() {
    let Some(_broker) = broker_lease().await else {
        skip_without_docker("zombie_fenced_across_restart");
        return;
    };
    let topic = format!("eos-fence-{}", std::process::id());
    let tx_id = format!("fence-tx-{}", std::process::id());

    // Producer 1: begin + send + flush, then "crash" (drop, no commit).
    let p1 = txn_init(txn_producer(&tx_id)).await;
    txn_begin(&p1).await;
    p1.send_result(FutureRecord::<(), _>::to(&topic).payload(b"zombie"))
        .expect("zombie send_result");
    txn_flush(&p1).await;
    drop(p1); // crash

    // Producer 2 (same tx_id) fences producer 1, then commits "winner".
    let p2 = txn_init(txn_producer(&tx_id)).await;
    txn_begin(&p2).await;
    p2.send_result(FutureRecord::<(), _>::to(&topic).payload(b"winner"))
        .expect("winner send_result");
    txn_commit(&p2).await;
    txn_flush(&p2).await;

    let consumer = read_committed_consumer(&format!("{tx_id}-c"));
    let received = subscribe_and_drain(&consumer, &topic, Duration::from_secs(20)).await;
    assert_eq!(
        received, 1,
        "fencing: only producer 2's committed message should be visible (zombie fenced), got {received}"
    );
}

/// 3.4 — Honest L2 boundary. Producer commits a batch, then the process
/// "crashes" before the source offset is committed; on recovery the same
/// `transactional.id` replays the identical batch. Both writes are visible
/// to a `read_committed` consumer — i.e. L2 does NOT eliminate this
/// duplicate window (downstream idempotency / future L3 is required).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial]
async fn post_commit_crash_duplicates() {
    let Some(_broker) = broker_lease().await else {
        skip_without_docker("post_commit_crash_duplicates");
        return;
    };
    let topic = format!("eos-dup-{}", std::process::id());
    let tx_id = format!("dup-tx-{}", std::process::id());

    // First commit, then "crash" before the source offset commits.
    let out1 = build_output(&topic, true, Some(&tx_id)).await;
    out1.write_batch(&[binary_batch(b"x")])
        .await
        .expect("first commit");
    drop(out1); // crash — source offset never committed

    // Recovery: same tx_id, replay the identical batch.
    let out2 = build_output(&topic, true, Some(&tx_id)).await;
    out2.write_batch(&[binary_batch(b"x")])
        .await
        .expect("replay commit");
    out2.close().await.expect("output close");

    let consumer = read_committed_consumer(&format!("{tx_id}-c"));
    let received = subscribe_and_drain(&consumer, &topic, Duration::from_secs(20)).await;
    assert_eq!(
        received, 2,
        "L2 honest boundary: post-commit crash must duplicate (both writes visible), got {received}"
    );
}
