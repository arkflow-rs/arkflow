//! Supervisor protocol for the opt-in Docker split recovery tests.
//! Only commands, observations and checkpoint artifacts use the shared volume;
//! the actual Hub, Agents and shuffle sockets use their own network namespaces.
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

const ROLES: [&str; 3] = ["node-a", "node-b", "node-c"];
const ENV: &str = "ARKFLOW_ACCEPTANCE_ROOT";

#[derive(Deserialize)]
struct Endpoint {
    ip: Ipv4Addr,
    port: u16,
}

impl Endpoint {
    fn socket(&self) -> SocketAddr {
        SocketAddr::from((self.ip, self.port))
    }
}

#[derive(Deserialize)]
struct Layout {
    mode: String,
    binary_sha256: String,
    hub: Endpoint,
    nodes: BTreeMap<String, Endpoint>,
    operator_token: String,
    node_token: String,
    state_root: PathBuf,
}

#[derive(Deserialize)]
struct WorkerReady {
    node_id: String,
    endpoint: String,
    kernel_sha256: String,
    netns: String,
    binary_sha256: String,
    worker_pid: u32,
}

pub(super) struct DockerTopology {
    root: PathBuf,
    layout: Layout,
}

fn file_digest(path: &Path) -> String {
    let mut r = BufReader::new(File::open(path).unwrap());
    let mut result = Sha256::new();
    let mut bytes = [0_u8; 65_536];
    loop {
        let n = r.read(&mut bytes).unwrap();
        if n == 0 {
            return result
                .finalize()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
        }
        result.update(&bytes[..n]);
    }
}

fn take<T: serde::de::DeserializeOwned>(path: &Path, timeout: Duration) -> T {
    let until = Instant::now() + timeout;
    loop {
        match fs::read(path) {
            Ok(bytes) => return serde_json::from_slice(&bytes).unwrap(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && Instant::now() < until => {
                thread::sleep(Duration::from_millis(25));
            }
            Err(e) => panic!("Docker fixture missing {}: {e}", path.display()),
        }
    }
}

fn put(path: &Path, value: Value) -> std::io::Result<()> {
    let temp = path.with_extension(format!("pending.{}", std::process::id()));
    fs::write(&temp, serde_json::to_vec(&value)?)?;
    fs::rename(temp, path)
}

impl DockerTopology {
    pub(super) fn from_env() -> Self {
        let root = PathBuf::from(
            std::env::var_os(ENV).expect("run this ignored test via the Docker recovery harness"),
        );
        assert!(
            root.is_absolute() && root.is_dir(),
            "{ENV} must be a fresh absolute run directory"
        );
        let layout: Layout =
            serde_json::from_slice(&fs::read(root.join("topology.json")).unwrap()).unwrap();
        assert_eq!(layout.mode, "container");
        assert_eq!(
            layout.nodes.keys().map(String::as_str).collect::<Vec<_>>(),
            ROLES
        );
        let addresses: Vec<_> = std::iter::once(&layout.hub)
            .chain(layout.nodes.values())
            .map(|e| {
                assert!(e.port >= 1024);
                assert!(e.ip.is_private(), "Docker fixture must bind private IPv4");
                e.ip
            })
            .collect();
        assert_eq!(addresses.iter().collect::<BTreeSet<_>>().len(), 4);
        assert!(layout.operator_token.len() >= 24 && layout.node_token.len() >= 24);
        assert_ne!(layout.operator_token, layout.node_token);
        assert!(layout.state_root.is_absolute());
        assert_eq!(
            layout.binary_sha256,
            file_digest(&std::env::current_exe().unwrap())
        );
        // A Docker run selects one scenario and one controller.
        fs::create_dir(root.join("controller.lock")).expect("Docker run directory already used");

        let hub_kernel = file_digest(Path::new("/proc/sys/kernel/random/boot_id"));
        let mut kernel_ids = BTreeSet::from([hub_kernel.clone()]);
        let hub_net = fs::read_link("/proc/self/ns/net").unwrap();
        let mut namespaces = BTreeSet::from([hub_net.display().to_string()]);
        eprintln!(
            "Docker Hub bound target {}; kernel={} netns={}",
            layout.hub.socket(),
            &hub_kernel[..12],
            hub_net.display()
        );
        for node in ROLES {
            let probe: WorkerReady = take(
                &root.join(format!("ready-{node}.json")),
                Duration::from_secs(30),
            );
            assert_eq!(probe.node_id, node);
            assert_eq!(probe.binary_sha256, layout.binary_sha256);
            assert_eq!(probe.endpoint, layout.nodes[node].socket().to_string());
            assert!(
                probe.kernel_sha256.len() == 64
                    && probe.kernel_sha256.bytes().all(|b| b.is_ascii_hexdigit())
            );
            assert!(probe.worker_pid > 1 && !probe.netns.is_empty());
            eprintln!(
                "Docker Agent {node} target {}; kernel={} netns={} worker={}",
                probe.endpoint,
                &probe.kernel_sha256[..12],
                probe.netns,
                probe.worker_pid
            );
            kernel_ids.insert(probe.kernel_sha256);
            namespaces.insert(probe.netns);
        }
        assert_eq!(kernel_ids.len(), 1, "Docker fixture runs on one kernel");
        assert_eq!(
            namespaces.len(),
            4,
            "Docker fixture requires four network namespaces before any job starts"
        );
        Self { root, layout }
    }

    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    pub(super) fn record_result(&self, result: Value) {
        put(&self.root.join("recovery-result.json"), result).unwrap();
    }

    pub(super) fn state_root(&self) -> &Path {
        &self.layout.state_root
    }

    pub(super) fn hub_address(&self) -> SocketAddr {
        self.layout.hub.socket()
    }

    pub(super) fn auth(&self) -> (&str, &str) {
        (&self.layout.operator_token, &self.layout.node_token)
    }

    pub(super) fn assert_endpoints(&self, advertised: &BTreeMap<String, String>) {
        let expected = self
            .layout
            .nodes
            .iter()
            .map(|(node, endpoint)| (node.clone(), endpoint.socket().to_string()))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(
            *advertised, expected,
            "Hub must advertise the independently configured Agent endpoints"
        );
    }

    pub(super) fn start(&self, boot: &str, job: &str, keys: u64) -> DockerAgent {
        let node = boot.split_once('.').unwrap().0;
        assert!(ROLES.contains(&node));
        let request = self.root.join(format!("start-{node}.json"));
        assert!(!request.exists(), "one Agent boot per Docker role");
        put(&request, json!({"boot_id":boot,"job_id":job,"keys":keys})).unwrap();
        DockerAgent {
            root: self.root.clone(),
            node: node.into(),
            stopped: false,
        }
    }
}

pub(super) struct DockerAgent {
    root: PathBuf,
    node: String,
    stopped: bool,
}

impl DockerAgent {
    pub(super) fn assert_fresh(&self) {
        let observed: Value = take(
            &self.root.join(format!("launched-{}.json", self.node)),
            Duration::from_secs(5),
        );
        assert_eq!(
            observed["fresh_local_state"], true,
            "replacement already had local state"
        );
    }

    fn request_stop(&self, reason: &str) -> std::io::Result<()> {
        put(
            &self.root.join(format!("stop-{}.json", self.node)),
            json!({"reason":reason}),
        )
    }

    pub(super) fn crash(&mut self) {
        self.request_stop("hard-kill")
            .expect("request SIGKILL from the agent's own worker");
        self.stopped = true;
        let observed: Value = take(
            &self.root.join(format!("ended-{}.json", self.node)),
            Duration::from_secs(15),
        );
        assert_eq!(observed["reason"], "hard-kill");
        assert_eq!(observed["returncode"], -9);
        eprintln!(
            "{} first boot terminated: signal: 9 (SIGKILL), observed by worker",
            self.node
        );
    }
}

impl Drop for DockerAgent {
    fn drop(&mut self) {
        if !self.stopped {
            let _ = self.request_stop("shutdown");
        }
    }
}
