//! L2 acceptance: drive the shipped `arkflow-agent` against a real
//! same-version Hub. The Hub runs as a subprocess (ARKFLOW_SERVER_BIN — in
//! CI, the same-commit `arkflow-server` build) with a temporary SQLite
//! store, explicit credentials and per-scenario approval policy. Nodes are
//! minimal HTTP speakers of the public agent protocol (register, heartbeat,
//! report, command poll, command result). Everything cleans up: the Hub
//! process is killed on drop and every scenario owns a temporary directory.
//!
//! The tests skip (with a note) when ARKFLOW_SERVER_BIN is unset so a plain
//! sandboxed `cargo test` still passes; the dedicated CI job provides the
//! binary and a built agent.
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const ADMIN_TOKEN: &str = "e2e-admin-secret";
const NODE_TOKEN: &str = "e2e-node-secret";
const AGENT_SOFTWARE_VERSION: &str = "e2e-agent";
const COMMAND_VERSION: &str = "cfg-e2e-v1";
/// The command poll must not spin hot, but a rollout round trip has to fit
/// comfortably inside the CLI's own HTTP timeouts.
const POLL_INTERVAL: Duration = Duration::from_millis(50);
const WAIT_BUDGET: Duration = Duration::from_secs(45);

fn server_bin() -> Option<PathBuf> {
    match std::env::var("ARKFLOW_SERVER_BIN") {
        Ok(path) if !path.trim().is_empty() => Some(PathBuf::from(path)),
        _ => {
            eprintln!("skipping: ARKFLOW_SERVER_BIN is not set");
            None
        }
    }
}

fn http() -> reqwest::blocking::Client {
    reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind an ephemeral port")
        .local_addr()
        .expect("ephemeral listener address")
        .port()
}

/// A per-scenario scratch directory removed on drop (the test process owns
/// its cleanup; no external dependency).
struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "arkflow-agent-e2e-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Per-node durable credentials minted at first registration; a restart of
/// the Hub (phase A -> phase B) must re-register with the minted per-node
/// credential instead of bootstrapping again.
type NodeCredentials = Arc<Mutex<BTreeMap<String, String>>>;

/// A real `arkflow-server` Hub subprocess with a pinned scenario config.
struct Hub {
    child: Mutex<Child>,
    base: String,
    logs: Arc<Mutex<String>>,
    /// Kept for cleanup: dropping the Hub removes its scratch directory.
    #[allow(dead_code)]
    dir: TempDir,
}

impl Hub {
    fn start(tag: &str, approval_required: bool, storage: Option<&TempDir>) -> Self {
        let server = server_bin().expect("ARKFLOW_SERVER_BIN must be set");
        let port = free_port();
        let dir = TempDir::new(tag);
        let mut cmd = Command::new(&server);
        cmd.env_clear()
            .env("ARKFLOW_HUB_ADDRESS", format!("127.0.0.1:{port}"))
            .env(
                "ARKFLOW_OPERATOR_TOKEN",
                format!("admin|admin|{ADMIN_TOKEN}"),
            )
            .env("ARKFLOW_NODE_TOKEN", NODE_TOKEN)
            .env(
                "ARKFLOW_APPROVAL_REQUIRED",
                if approval_required { "1" } else { "0" },
            )
            .env("ARKFLOW_APPROVAL_TTL_MS", "120000")
            .env("ARKFLOW_LOG_LEVEL", "warn")
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        if let Some(store) = storage {
            // ARKFLOW_HUB_STORAGE takes a bare SQLite path (or a postgres://
            // URL); unlike the migrate CLI there is no sqlite: prefix here.
            cmd.env(
                "ARKFLOW_HUB_STORAGE",
                store.0.join("hub.db").display().to_string(),
            );
        }
        let mut child = cmd.spawn().expect("start arkflow-server");
        let logs = Arc::new(Mutex::new(String::new()));
        let stderr = child.stderr.take().expect("hub stderr");
        let sink = Arc::clone(&logs);
        thread::spawn(move || {
            let collected = std::io::BufReader::new(stderr)
                .lines()
                .map_while(Result::ok)
                .collect::<Vec<_>>()
                .join("\n");
            sink.lock().unwrap().push_str(&collected);
        });
        let base = format!("http://127.0.0.1:{port}");
        let hub = Self {
            child: Mutex::new(child),
            base,
            logs,
            dir,
        };
        hub.await_ready();
        hub
    }

    fn await_ready(&self) {
        let client = http();
        let until = Instant::now() + WAIT_BUDGET;
        loop {
            if let Ok(reply) = client
                .get(format!("{}/api/v1/status", self.base))
                .bearer_auth(ADMIN_TOKEN)
                .send()
            {
                if reply.status().is_success() {
                    return;
                }
            }
            let exited = self
                .child
                .lock()
                .unwrap()
                .try_wait()
                .expect("probe hub state")
                .is_some();
            assert!(
                !exited,
                "arkflow-server exited during startup:\n{}",
                self.logs()
            );
            assert!(Instant::now() < until, "Hub did not become ready in time");
            thread::sleep(POLL_INTERVAL);
        }
    }

    /// Operator-API call made by the test itself (the Hub side of the
    /// story: user management and approval decisions live in ArkFlow,
    /// never inside the agent).
    fn operator(&self, token: &str, method: &str, path: &str, body: Option<Value>) -> Value {
        self.operator_with(token, method, path, body, &[])
    }

    fn operator_with(
        &self,
        token: &str,
        method: &str,
        path: &str,
        body: Option<Value>,
        headers: &[(&str, &str)],
    ) -> Value {
        let url = format!("{}{}", self.base, path);
        let request = match method {
            "POST" => http().post(&url),
            "PUT" => http().put(&url),
            _ => http().get(&url),
        };
        let request = request.bearer_auth(token);
        let request = headers.iter().fold(request, |request, (name, value)| {
            request.header(*name, *value)
        });
        let request = if let Some(data) = body {
            request
                .header("Content-Type", "application/json")
                .body(serde_json::to_vec(&data).unwrap())
        } else {
            request
        };
        let reply = request.send().expect("operator API reachable");
        let status = reply.status();
        let text = reply.text().expect("operator API body");
        assert!(
            status.is_success(),
            "operator call {method} {path} failed: {status} {text}"
        );
        if text.trim().is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&text).expect("operator API JSON")
        }
    }

    /// Create a user and mint a managed credential: the second principal
    /// required by the approval segregation rule.
    fn issue_user_token(&self, user_id: &str, role: &str) -> String {
        self.operator(
            ADMIN_TOKEN,
            "POST",
            "/api/v1/users",
            Some(json!({"user_id": user_id, "role": role, "scopes": []})),
        );
        let issued = self.operator(
            ADMIN_TOKEN,
            "POST",
            &format!("/api/v1/users/{user_id}/credentials"),
            Some(json!({"label": "e2e"})),
        );
        issued["token"].as_str().expect("issued token").to_owned()
    }

    fn logs(&self) -> String {
        self.logs.lock().unwrap().clone()
    }
}

impl Drop for Hub {
    fn drop(&mut self) {
        if let Ok(mut child) = self.child.lock() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// A minimal compute node speaking the public agent protocol over HTTP.
struct FakeNode {
    node_id: &'static str,
    session_token: Mutex<String>,
    base: String,
    report_seq: AtomicU64,
    /// The node-local version the next report advertises.
    observed: Mutex<String>,
    /// Known node-local version ids (metadata only).
    versions: Mutex<Vec<String>>,
    stopping: Arc<AtomicBool>,
    worker: Mutex<Option<thread::JoinHandle<()>>>,
}

impl FakeNode {
    fn register(&self, credentials: &NodeCredentials) {
        let mut body = json!({
            "node_id": self.node_id,
            "boot_id": format!("{}-boot", self.node_id),
            "protocol_version": "v1",
            "capabilities": ["job_runtime", "state_backend", "configuration"],
        });
        let mut minted = credentials.lock().unwrap();
        match minted.get(self.node_id).cloned() {
            Some(credential) => body["node_token"] = json!(credential),
            None => body["node_token"] = json!(NODE_TOKEN),
        }
        let reply = http()
            .post(format!("{}/api/v1/agent/register", self.base))
            .header("Content-Type", "application/json")
            .body(serde_json::to_vec(&body).unwrap())
            .send()
            .expect("node register reachable");
        let reply: Value =
            serde_json::from_str(&reply.text().expect("register body")).expect("register JSON");
        let token = reply["session_token"].as_str().expect("session token");
        if let Some(credential) = reply["node_credential"].as_str() {
            minted.insert(self.node_id.to_owned(), credential.to_owned());
        }
        *self.session_token.lock().unwrap() = token.to_owned();
    }

    /// Advertise the observed configuration version and known node-local
    /// version metadata (ids only, never content).
    fn report(&self) {
        let seq = self.report_seq.fetch_add(1, Ordering::SeqCst);
        let observed = self.observed.lock().unwrap().clone();
        let versions: Vec<String> = self.versions.lock().unwrap().clone();
        let rows: Vec<Value> = versions
            .iter()
            .map(|id| json!({"id": id, "created_at_ms": 1u64, "format": "yaml"}))
            .collect();
        let reply = http()
            .post(format!("{}/api/v1/agent/report", self.base))
            .header("Content-Type", "application/json")
            .body(
                serde_json::to_vec(&json!({
                    "node_id": self.node_id,
                    "session_token": self.session_token.lock().unwrap().clone(),
                    "version": AGENT_SOFTWARE_VERSION,
                    "state": "running",
                    "boot_id": format!("{}-boot", self.node_id),
                    "report_seq": seq,
                    "configuration_version": observed,
                    "config_versions": rows,
                    "configuration": {"format": "yaml", "content": "streams: []"},
                    "capabilities": ["job_runtime", "state_backend", "configuration"],
                }))
                .unwrap(),
            )
            .send()
            .expect("node report reachable");
        assert!(
            reply.status().is_success(),
            "node report rejected: {reply:?}"
        );
    }

    fn heartbeat(&self) {
        let reply = http()
            .post(format!("{}/api/v1/agent/heartbeat", self.base))
            .header("Content-Type", "application/json")
            .body(
                serde_json::to_vec(&json!({
                    "node_id": self.node_id,
                    "session_token": self.session_token.lock().unwrap().clone(),
                    "state": "running",
                }))
                .unwrap(),
            )
            .send()
            .expect("node heartbeat reachable");
        assert!(reply.status().is_success(), "node heartbeat rejected");
    }

    fn read_command_result(&self, command: &Value) -> Value {
        let operation = command["operation"].as_str().unwrap_or_default();
        let mut result = json!({
            "command_id": command["id"],
            "operation_id": command["operation_id"],
            "state": "succeeded",
            "progress": 100u8,
            "error": Value::Null,
            "correlation_id": command["correlation_id"],
            "generation": command["generation"],
        });
        match operation {
            "validate_configuration" => {
                result["result"] = json!({"valid": true, "errors": []});
            }
            "diff_configuration" => {
                result["result"] = json!({
                    "from": command["payload"]["from"],
                    "to": command["payload"]["to"],
                    "changed": true,
                    "from_format": "yaml",
                    "to_format": "yaml",
                });
            }
            "apply_configuration" => {
                result["config_version_id"] = command["config_version_id"].clone();
            }
            other => panic!("fake node sees unexpected operation {other:?}"),
        }
        result
    }

    /// Start the background poll loop: answer read-only diagnostics and
    /// configuration applies, keep heartbeats alive so the Hub considers
    /// the node online for rollout observations.
    fn serve_commands(self: &Arc<Self>, credentials: &NodeCredentials) {
        let stopping = Arc::clone(&self.stopping);
        let node = Arc::clone(self);
        let credentials = Arc::clone(credentials);
        let handle = thread::spawn(move || {
            let mut next_heartbeat = Instant::now();
            while !stopping.load(Ordering::SeqCst) {
                if Instant::now() >= next_heartbeat {
                    node.heartbeat();
                    next_heartbeat = Instant::now() + Duration::from_secs(1);
                }
                let commands: Value = match http()
                    .get(format!("{}/api/v1/agent/commands", node.base))
                    .query(&[("node_id", node.node_id)])
                    .bearer_auth(node.session_token.lock().unwrap().clone())
                    .send()
                {
                    Ok(reply) if reply.status().is_success() => {
                        serde_json::from_str(&reply.text().unwrap_or_default())
                            .unwrap_or(Value::Null)
                    }
                    Ok(reply) => {
                        let status = reply.status();
                        assert!(
                            stopping.load(Ordering::SeqCst),
                            "command poll rejected: {status}"
                        );
                        break;
                    }
                    Err(_) => break, // Hub torn down; exit through the flag
                };
                for command in commands.as_array().unwrap_or(&Vec::new()) {
                    let command_id = command["id"].as_str().expect("command id").to_owned();
                    if command["operation"] == "apply_configuration" {
                        // Observe the applied version like a real Agent: the
                        // next report advertises the applied node-local id.
                        let applied = command["config_version_id"]
                            .as_str()
                            .expect("apply carries a version id")
                            .to_owned();
                        *node.observed.lock().unwrap() = applied.clone();
                        node.versions.lock().unwrap().push(applied);
                    }
                    let result = node.read_command_result(command);
                    let reply = http()
                        .post(format!(
                            "{}/api/v1/agent/commands/{command_id}/result?node_id={}",
                            node.base, node.node_id
                        ))
                        .bearer_auth(node.session_token.lock().unwrap().clone())
                        .header("Content-Type", "application/json")
                        .body(serde_json::to_vec(&result).unwrap())
                        .send()
                        .expect("command result reachable");
                    let status = reply.status();
                    let body = reply.text().unwrap_or_default();
                    assert!(
                        status.is_success(),
                        "command result rejected: {status} {body} for {result}"
                    );
                    if command["operation"] == "apply_configuration" {
                        // A real Agent reports the new node-local observation
                        // once the apply settled; the Hub's rollout reconcile
                        // reads it to converge the target.
                        node.report();
                    }
                }
                thread::sleep(POLL_INTERVAL);
            }
            let _ = credentials; // kept alive for phase B re-registration
        });
        *self.worker.lock().unwrap() = Some(handle);
    }

    fn stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
        if let Some(worker) = self.worker.lock().unwrap().take() {
            worker.join().expect("fake node worker");
        }
    }
}

/// One registered, reporting fake node bound to a Hub.
struct RegisteredNode(Arc<FakeNode>);

impl RegisteredNode {
    fn online(hub: &Hub, credentials: &NodeCredentials, node_id: &'static str) -> Self {
        let node = Arc::new(FakeNode {
            node_id,
            session_token: Mutex::new(String::new()),
            base: hub.base.clone(),
            report_seq: AtomicU64::new(1),
            observed: Mutex::new("cfg-seed".to_owned()),
            versions: Mutex::new(vec!["cfg-seed".to_owned()]),
            stopping: Arc::new(AtomicBool::new(false)),
            worker: Mutex::new(None),
        });
        node.register(credentials);
        node.report();
        node.serve_commands(credentials);
        Self(node)
    }

    fn observed(&self) -> String {
        self.0.observed.lock().unwrap().clone()
    }

    fn stop(&self) {
        self.0.stop();
    }
}

/// Run the shipped CLI with an explicit environment; stdout carries exactly
/// one JSON document.
fn run_agent(env: &[(&str, &str)], args: &[&str], stdin: &str) -> (bool, String, String) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_arkflow-agent"));
    cmd.args(args)
        .env_clear()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (key, value) in env {
        cmd.env(key, value);
    }
    let mut child = cmd.spawn().expect("start arkflow-agent");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(stdin.as_bytes())
        .unwrap();
    let out = child.wait_with_output().unwrap();
    (
        out.status.success(),
        String::from_utf8(out.stdout).unwrap(),
        String::from_utf8(out.stderr).unwrap(),
    )
}

fn call_tool(hub: &Hub, token: &str, tool: &str, args: Value, opt_in: bool) -> Value {
    let env: Vec<(String, String)> = vec![
        ("ARKFLOW_HUB_URL".to_owned(), hub.base.clone()),
        ("ARKFLOW_TOKEN".to_owned(), token.to_owned()),
        ("ARKFLOW_TIMEOUT_SECONDS".to_owned(), "10".to_owned()),
        (
            "ARKFLOW_ALLOW_APPROVAL_REQUESTS".to_owned(),
            if opt_in { "1" } else { "0" }.to_owned(),
        ),
    ];
    let env_ref: Vec<(&str, &str)> = env.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
    let (ok, stdout, stderr) = run_agent(&env_ref, &["call", tool], &args.to_string());
    assert!(
        stderr.is_empty(),
        "agent stderr for {tool}: {stderr} / hub log: {}",
        hub.logs()
    );
    let reply: Value = serde_json::from_str(&stdout).expect("agent JSON reply");
    assert_eq!(
        ok,
        !reply.get("error").is_some(),
        "agent exit status must match the reply envelope for {tool}: {reply}"
    );
    reply
}

fn wait_until<F>(mut condition: F, what: &str) -> Value
where
    F: FnMut() -> Option<Value>,
{
    let until = Instant::now() + WAIT_BUDGET;
    loop {
        if let Some(value) = condition() {
            return value;
        }
        assert!(Instant::now() < until, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(200));
    }
}

/// Phase A: with the approval policy off, a direct configuration apply
/// stores a durable Hub config version the approval flow can pin later. The
/// single-target rollout must reach its terminal state before shutdown so
/// the phase-B approval rollout is the only non-terminal one for the
/// version.
fn seed_hub_config_version(hub: &Hub, node: &RegisteredNode) {
    // Pin the version id so the rest of the flow can reference COMMAND_VERSION.
    hub.operator_with(
        ADMIN_TOKEN,
        "POST",
        "/api/v1/nodes/node-a/configuration/apply",
        Some(json!({"format": "yaml", "content": "streams: []"})),
        &[("X-Config-Version", COMMAND_VERSION)],
    );
    let until = Instant::now() + WAIT_BUDGET;
    loop {
        if node.observed() == COMMAND_VERSION {
            break;
        }
        assert!(
            Instant::now() < until,
            "timed out waiting for node-a to observe; hub log:\n{}",
            hub.logs()
        );
        thread::sleep(Duration::from_millis(500));
    }
    wait_until(
        || {
            let rollouts = hub.operator(ADMIN_TOKEN, "GET", "/api/v1/rollouts", None);
            rollouts["items"]
                .as_array()?
                .iter()
                .find(|row| row["config_version_id"] == COMMAND_VERSION)
                .filter(|row| row["state"] == "converged")
                .cloned()
        },
        "the seeding rollout to converge",
    );
}

#[test]
fn agent_drives_a_real_same_version_hub_end_to_end() {
    let Some(_server) = server_bin() else { return };
    let store = TempDir::new("lifecycle-store");
    let credentials: NodeCredentials = Arc::new(Mutex::new(BTreeMap::new()));

    // ----- Phase A: approval policy off; store one Hub config version.
    let phase_a = Hub::start("phase-a", false, Some(&store));
    let node_a = RegisteredNode::online(&phase_a, &credentials, "node-a");
    let node_b = RegisteredNode::online(&phase_a, &credentials, "node-b");
    seed_hub_config_version(&phase_a, &node_a);
    // Agent opt-in does not override a Hub with approval policy disabled.
    let off = call_tool(
        &phase_a,
        ADMIN_TOKEN,
        "request_config_approval",
        json!({"config_version": COMMAND_VERSION, "node_ids": ["node-a"], "batch_size": 1}),
        true,
    );
    assert_eq!(off["error"]["http_status"], 400, "{off}");
    assert_eq!(off["error"]["code"], "invalid_approval_request", "{off}");
    node_a.stop();
    node_b.stop();
    drop(node_a);
    drop(node_b);
    drop(phase_a); // killed; the durable store survives the restart

    // ----- Phase B: approval policy on; the agent drives the whole flow.
    let hub = Hub::start("phase-b", true, Some(&store));
    // ApproveRollouts is admin-only; the segregation rule guards on the
    // principal id, which differs from the static admin credential's id.
    let approver_token = hub.issue_user_token("e2e-approver", "admin");

    let node_a = RegisteredNode::online(&hub, &credentials, "node-a");
    let node_b = RegisteredNode::online(&hub, &credentials, "node-b");

    // Read-only inspection through the real Hub.
    let fleet = call_tool(&hub, ADMIN_TOKEN, "fleet_status", json!({}), false);
    assert_eq!(fleet["state"], "running");
    let nodes = call_tool(
        &hub,
        ADMIN_TOKEN,
        "list_nodes",
        json!({"page": 1, "page_size": 10}),
        false,
    );
    let ids: Vec<&str> = nodes["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, vec!["node-a", "node-b"]);
    let jobs = call_tool(&hub, ADMIN_TOKEN, "list_jobs", json!({}), false);
    assert_eq!(jobs["total"], 0);

    // Job validation: a well-formed spec is a successful read, an unknown
    // target is reported through missing_node_ids, and `valid` alone is
    // never the whole verdict.
    let spec = json!({
        "id": "e2e-job",
        "version": 1,
        "operators": [
            {"id": "source-a", "kind": "source", "config": {}},
            {"id": "sink-a", "kind": "sink", "config": {}}
        ],
        "edges": [{"id": "edge-a", "from": "source-a", "to": "sink-a"}],
        "sources": [{
            "operator_id": "source-a",
            "input_type": "generate",
            "config": {"context": "e2e", "interval": "10ms", "batch_size": 1},
            "time": {"mode": "processing_time"}
        }],
        "sinks": [{"operator_id": "sink-a", "output_type": "drop", "config": {}}],
        "rebalance": null
    });
    let check = call_tool(
        &hub,
        ADMIN_TOKEN,
        "validate_job",
        json!({"spec": spec, "node_ids": ["node-a", "ghost"]}),
        false,
    );
    assert_eq!(check["missing_node_ids"], json!(["ghost"]));
    assert_eq!(check["all_requested_compatible"], false);

    // A present node lacking the required execution capabilities is a
    // successful validation read with valid:false, not an error envelope.
    hub.operator(
        ADMIN_TOKEN,
        "POST",
        "/api/v1/agent/register",
        Some(json!({
            "node_id": "diagnostics-only", "boot_id": "diagnostics-only-boot",
            "protocol_version": "v1", "node_token": NODE_TOKEN, "capabilities": ["configuration"]
        })),
    );
    let incompatible = call_tool(
        &hub,
        ADMIN_TOKEN,
        "validate_job",
        json!({"spec": spec, "node_ids": ["diagnostics-only"]}),
        false,
    );
    assert_eq!(incompatible["valid"], false, "{incompatible}");
    assert_eq!(incompatible["all_requested_compatible"], false);
    assert_eq!(incompatible["missing_node_ids"], json!([]));
    assert_eq!(incompatible["nodes"][0]["node_id"], "diagnostics-only");
    assert_eq!(incompatible["nodes"][0]["compatible"], false);

    // Node diagnostics queue a read-only command and settle through
    // get_operation.
    let receipt = call_tool(
        &hub,
        ADMIN_TOKEN,
        "validate_node_config",
        json!({"node_id": "node-a", "format": "yaml", "content": "streams: []"}),
        false,
    );
    assert_eq!(receipt["state"], "queued");
    let operation_id = receipt["id"].as_str().unwrap().to_owned();
    let report = wait_until(
        || {
            let reply = call_tool(
                &hub,
                ADMIN_TOKEN,
                "get_operation",
                json!({"operation_id": operation_id}),
                false,
            );
            (reply["state"] == "succeeded").then_some(reply)
        },
        "validate operation to succeed",
    );
    assert_eq!(report["result"]["valid"], true);
    let diff = call_tool(
        &hub,
        ADMIN_TOKEN,
        "diff_node_config",
        json!({"node_id": "node-a", "from_version": "cfg-seed", "to_version": COMMAND_VERSION}),
        false,
    );
    let diff_id = diff["id"].as_str().unwrap().to_owned();
    let diff_report = wait_until(
        || {
            let reply = call_tool(
                &hub,
                ADMIN_TOKEN,
                "get_operation",
                json!({"operation_id": diff_id}),
                false,
            );
            (reply["state"] == "succeeded").then_some(reply)
        },
        "diff operation to succeed",
    );
    assert_eq!(diff_report["result"]["changed"], true);

    // The opt-in gate hides the approval-request tool from a default agent
    // process; an opt-in process can submit exactly one request.
    let submission = json!({
        "config_version": COMMAND_VERSION,
        "node_ids": ["node-a", "node-b"],
        "batch_size": 1
    });
    let disabled = call_tool(
        &hub,
        ADMIN_TOKEN,
        "request_config_approval",
        submission.clone(),
        false,
    );
    assert_eq!(disabled["error"]["code"], "unknown_tool");
    let submitted = call_tool(
        &hub,
        ADMIN_TOKEN,
        "request_config_approval",
        submission,
        true,
    );
    assert_eq!(submitted["status"], "pending");
    assert_eq!(submitted["config_version_id"], COMMAND_VERSION);
    let request_id = submitted["request_id"].as_str().unwrap().to_owned();

    // Read it back before the decision; approval is not convergence.
    let read_back = call_tool(
        &hub,
        ADMIN_TOKEN,
        "get_approval",
        json!({"request_id": request_id}),
        false,
    );
    assert_eq!(read_back["status"], "pending");

    // The requester's own principal must not be able to approve its own
    // request; a different principal decides in ArkFlow.
    let self_decision = http()
        .post(format!(
            "{}/api/v1/config-approvals/{request_id}/decide",
            hub.base
        ))
        .bearer_auth(ADMIN_TOKEN)
        .header("Content-Type", "application/json")
        .body(
            serde_json::to_vec(&json!({"decision": "approve", "note": "self approval must fail"}))
                .unwrap(),
        )
        .send()
        .unwrap();
    // The exact status is the Hub's business (400/422 families); the
    // invariant under test is that the requester cannot approve its own
    // request.
    assert!(
        self_decision.status().is_client_error(),
        "self approval must fail: {self_decision:?}"
    );
    let decision = hub.operator(
        &approver_token,
        "POST",
        &format!("/api/v1/config-approvals/{request_id}/decide"),
        Some(json!({"decision": "approve", "note": "e2e"})),
    );
    assert!(
        decision["status"] == "approving" || decision["status"] == "approved",
        "{decision}"
    );

    // batch_size=1: the first target must be observed on the pinned version
    // before the rollout advances to the second.
    let rollout_id = wait_until(
        || {
            let reply = call_tool(
                &hub,
                ADMIN_TOKEN,
                "get_approval",
                json!({"request_id": request_id}),
                false,
            );
            reply["rollout_id"].as_str().map(|id| json!(id))
        },
        "the approval to create a rollout",
    );
    let rollout_id = rollout_id.as_str().unwrap().to_owned();
    let converged = wait_until(
        || {
            let reply = call_tool(
                &hub,
                ADMIN_TOKEN,
                "get_rollout",
                json!({"rollout_id": rollout_id}),
                false,
            );
            let state = reply["rollout"]["state"].as_str().unwrap_or_default();
            let targets = reply["targets"].as_array()?;
            // Convergence is per-target: every requested node reports the
            // pinned version. A summary state alone is not evidence.
            let mut ids: Vec<_> = targets
                .iter()
                .map(|target| target["node_id"].as_str())
                .collect();
            ids.sort_unstable();
            let all_observed = ids == [Some("node-a"), Some("node-b")]
                && targets
                    .iter()
                    .all(|target| target["observed_config_version"] == COMMAND_VERSION);
            (state == "converged" && all_observed).then_some(reply)
        },
        "the rollout to converge on both targets",
    );
    assert_eq!(converged["rollout"]["batch_size"], 1);
    assert_eq!(converged["rollout"]["total_targets"], 2);
    assert_eq!(converged["rollout"]["current_batch"], 2);

    // Reconciliation: the finished request is visible under `approved`, and
    // nothing is left pending.
    let approved = call_tool(
        &hub,
        ADMIN_TOKEN,
        "list_approvals",
        json!({"status": "approved", "page": 1, "page_size": 25}),
        false,
    );
    let approved_ids: Vec<&str> = approved["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["request_id"].as_str().unwrap())
        .collect();
    assert!(approved_ids.contains(&request_id.as_str()), "{approved}");
    let pending = call_tool(
        &hub,
        ADMIN_TOKEN,
        "list_approvals",
        json!({"status": "pending"}),
        false,
    );
    assert_eq!(pending["total"], 0, "{pending}");

    node_a.stop();
    node_b.stop();
}

#[test]
fn real_hub_error_paths_stay_structured() {
    let Some(_server) = server_bin() else { return };
    let store = TempDir::new("error-store");
    // Approval policy on: this is the policy set a reconciliation request
    // would face. No node or seeded version is needed — every path below is
    // rejected before touching node state.
    let hub = Hub::start("errors", true, Some(&store));

    // 401: a wrong bearer is denied with the bounded error envelope.
    let unauthorized = call_tool(&hub, "not-the-token", "fleet_status", json!({}), false);
    assert_eq!(unauthorized["error"]["code"], "unauthorized");
    assert_eq!(unauthorized["error"]["http_status"], 401);

    // 403: a viewer may read the fleet but not queue node diagnostics.
    let viewer_token = hub.issue_user_token("e2e-viewer-403", "viewer");
    let forbidden = call_tool(
        &hub,
        &viewer_token,
        "validate_node_config",
        json!({"node_id": "node-a", "format": "yaml", "content": "streams: []"}),
        false,
    );
    assert_eq!(forbidden["error"]["code"], "forbidden");
    assert_eq!(forbidden["error"]["http_status"], 403);

    // Unknown node: the Hub rejects the diagnostic without queuing anything.
    let ghost = call_tool(
        &hub,
        ADMIN_TOKEN,
        "validate_node_config",
        json!({"node_id": "ghost", "format": "yaml", "content": "streams: []"}),
        false,
    );
    assert_eq!(ghost["error"]["code"], "node_unavailable");

    // An ambiguous submission against a stalled transport fails once with a
    // correlation id; the real Hub must show zero submissions afterwards.
    let stall = TcpListener::bind("127.0.0.1:0").unwrap();
    let stall_addr = stall.local_addr().unwrap();
    let stopping = Arc::new(AtomicBool::new(false));
    let halt = Arc::clone(&stopping);
    stall.set_nonblocking(true).unwrap();
    let stalled_peer = thread::spawn(move || {
        let mut held = Vec::new();
        loop {
            match stall.accept() {
                // Keep sockets alive without answering until the process
                // exits. A dropped connection would exercise a different error.
                Ok((stream, _)) => held.push(stream),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if halt.load(Ordering::SeqCst) {
                        return held.len();
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(e) => panic!("accept stalled connection: {e}"),
            }
        }
    });
    let env = [
        ("ARKFLOW_HUB_URL", format!("http://{stall_addr}")),
        ("ARKFLOW_TOKEN", ADMIN_TOKEN.to_owned()),
        ("ARKFLOW_TIMEOUT_SECONDS", "0.1".to_owned()),
        ("ARKFLOW_ALLOW_APPROVAL_REQUESTS", "1".to_owned()),
    ];
    let env_ref: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let (ok, stdout, _stderr) = run_agent(
        &env_ref,
        &["call", "request_config_approval"],
        &json!({"config_version": COMMAND_VERSION, "node_ids": ["node-a"], "batch_size": 1})
            .to_string(),
    );
    stopping.store(true, Ordering::SeqCst);
    assert_eq!(
        stalled_peer.join().unwrap(),
        1,
        "expected one submission attempt"
    );
    assert!(!ok, "an ambiguous submission must exit nonzero");
    let reply: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(reply["error"]["code"], "transport_error");
    assert!(reply["error"]["correlation_id"].is_string(), "{reply}");

    // The Hub never received a submission, and the read-only reconciliation
    // confirms it: no duplicate, nothing pending.
    let pending = call_tool(
        &hub,
        ADMIN_TOKEN,
        "list_approvals",
        json!({"status": "pending"}),
        false,
    );
    assert_eq!(pending["total"], 0, "{pending}");
    let approvals = call_tool(&hub, ADMIN_TOKEN, "list_approvals", json!({}), false);
    assert_eq!(approvals["total"], 0, "{approvals}");
}
