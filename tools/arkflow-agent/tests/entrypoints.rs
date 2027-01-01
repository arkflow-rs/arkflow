//! Drive the shipped binary, not a second dispatch implementation.
use serde_json::{json, Value};
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
const TOKEN: &str = "local-fixture-bearer";
fn run(origin: &str, args: &[&str], stdin: &str, allow: bool) -> (bool, String) {
    let mut p = Command::new(env!("CARGO_BIN_EXE_arkflow-agent"))
        .args(args)
        .env_clear()
        .env("ARKFLOW_HUB_URL", origin)
        .env("ARKFLOW_TOKEN", TOKEN)
        .env("ARKFLOW_TIMEOUT_SECONDS", "2")
        .env(
            "ARKFLOW_ALLOW_APPROVAL_REQUESTS",
            if allow { "1" } else { "0" },
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    p.stdin.take().unwrap().write_all(stdin.as_bytes()).unwrap();
    let out = p.wait_with_output().unwrap();
    assert!(
        out.stderr.is_empty(),
        "unexpected diagnostic: {:?}",
        out.stderr
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(!stdout.contains(TOKEN));
    (out.status.success(), stdout)
}
fn accept(listener: &TcpListener) -> TcpStream {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        match listener.accept() {
            Ok((s, _)) => return s,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(e) => panic!("missing fixture request: {e}"),
        }
    }
}
struct Exchange(&'static str, Option<Value>, u16, Value);
fn fixture(cases: Vec<Exchange>) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        for Exchange(want, body, status, response) in cases {
            let mut s = accept(&listener);
            s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut read = BufReader::new(&s);
            let mut line = String::new();
            read.read_line(&mut line).unwrap();
            assert_eq!(line.trim(), format!("{want} HTTP/1.1"));
            let (mut auth, mut correlation, mut len) = (false, false, 0usize);
            loop {
                line.clear();
                read.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                let (k, v) = line.trim_end().split_once(':').unwrap();
                match k.to_ascii_lowercase().as_str() {
                    "authorization" => auth = v.trim() == format!("Bearer {TOKEN}"),
                    "x-correlation-id" => correlation = !v.trim().is_empty(),
                    "content-length" => len = v.trim().parse().unwrap(),
                    _ => (),
                }
            }
            assert!(auth && correlation);
            let mut bytes = vec![0; len];
            read.read_exact(&mut bytes).unwrap();
            assert_eq!(
                if len > 0 {
                    Some(serde_json::from_slice::<Value>(&bytes).unwrap())
                } else {
                    None
                },
                body
            );
            let data = response.to_string();
            write!(s,"HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",data.len()).unwrap();
        }
    });
    (origin, server)
}
fn call(origin: &str, tool: &str, args: Value, ok: bool, allow: bool) -> Value {
    let (success, s) = run(origin, &["call", tool], &args.to_string(), allow);
    assert_eq!(success, ok, "{s}");
    serde_json::from_str(&s).unwrap()
}
#[test]
fn validate_diff_and_observe() {
    let req = json!({"config_version":"hub-v2","node_ids":["edge"],"batch_size":1});
    let (url, s) = fixture(vec![
        Exchange(
            "POST /api/v1/nodes/edge/configuration/validate",
            Some(json!({"format":"yaml","content":"streams: []"})),
            202,
            json!({"id":"op-a","command_id":"wrong-id","operation":"validate_configuration","state":"queued"}),
        ),
        Exchange(
            "GET /api/v1/operations/op-a",
            None,
            200,
            json!({"id":"op-a","operation":"validate_configuration","state":"succeeded","result":{"valid":false,"errors":[{"path":"streams[0]","message":TOKEN}]}}),
        ),
        Exchange(
            "GET /api/v1/nodes/edge/configuration/diff?from=v1&to=v2",
            None,
            202,
            json!({"id":"op-b","operation":"diff_configuration","state":"queued"}),
        ),
        Exchange(
            "GET /api/v1/operations/op-b",
            None,
            200,
            json!({"id":"op-b","operation":"diff_configuration","state":"succeeded","result":{"from":"v1","to":"v2","changed":true,"draft":TOKEN}}),
        ),
        Exchange(
            "POST /api/v1/jobs/validate",
            Some(json!({"spec":{},"node_ids":["edge","missing"]})),
            200,
            json!({"valid":true,"nodes":[{"node_id":"edge","compatible":true}],"warnings":[]}),
        ),
        Exchange(
            "POST /api/v1/config-approvals",
            Some(req.clone()),
            201,
            json!({"request_id":"req","status":"pending","targets":["edge"]}),
        ),
        Exchange(
            "GET /api/v1/config-approvals/req",
            None,
            200,
            json!({"request_id":"req","status":"approved","rollout_id":"roll","targets":["edge"]}),
        ),
        Exchange(
            "GET /api/v1/rollouts/roll",
            None,
            200,
            json!({"rollout":{"rollout_id":"roll","config_version_id":"hub-v2","state":"applying"},"targets":[{"node_id":"edge","state":"pending","observed_config_version":null}]}),
        ),
    ]);
    let op = call(
        &url,
        "validate_node_config",
        json!({"node_id":"edge","format":"yaml","content":"streams: []"}),
        true,
        false,
    );
    assert_eq!(op["id"], "op-a");
    assert!(op.get("result").is_none());
    let report = call(
        &url,
        "get_operation",
        json!({"operation_id":op["id"]}),
        true,
        false,
    );
    assert_eq!(
        report["result"],
        json!({"valid":false,"errors":[{"path":"streams[0]"}]})
    );
    let diff = call(
        &url,
        "diff_node_config",
        json!({"node_id":"edge","from_version":"v1","to_version":"v2"}),
        true,
        false,
    );
    assert_eq!(
        call(
            &url,
            "get_operation",
            json!({"operation_id":diff["id"]}),
            true,
            false
        )["result"],
        json!({"changed":true,"from":"v1","to":"v2"})
    );
    let check = call(
        &url,
        "validate_job",
        json!({"spec":{},"node_ids":["edge","missing"]}),
        true,
        false,
    );
    assert_eq!(check["all_requested_compatible"], false);
    assert_eq!(check["missing_node_ids"], json!(["missing"]));
    assert_eq!(
        call(&url, "request_config_approval", req.clone(), false, false)["error"]["code"],
        "unknown_tool"
    );
    let submitted = call(&url, "request_config_approval", req, true, true);
    assert_eq!(submitted["status"], "pending");
    let read = call(
        &url,
        "get_approval",
        json!({"request_id":submitted["request_id"]}),
        true,
        false,
    );
    let roll = call(
        &url,
        "get_rollout",
        json!({"rollout_id":read["rollout_id"]}),
        true,
        false,
    );
    assert_eq!(roll["rollout"]["state"], "applying");
    assert_eq!(
        roll["targets"][0].get("observed_config_version"),
        Some(&Value::Null)
    );
    s.join().unwrap();
}
#[test]
fn stdio_keeps_working_after_upstream_errors() {
    let (url, s) = fixture(vec![
        Exchange(
            "GET /api/v1/nodes?page=1&page_size=25",
            None,
            200,
            json!({"page":1,"page_size":25,"total":1,"items":[{"id":{"bad":true}}]}),
        ),
        Exchange(
            "GET /api/v1/status",
            None,
            403,
            json!({"code":"forbidden","message":TOKEN}),
        ),
        Exchange(
            "GET /api/v1/status",
            None,
            200,
            json!({"state":"running","unknown":TOKEN}),
        ),
    ]);
    let mut seq = vec![
        json!({"id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{}}}),
        json!({"method":"notifications/initialized"}),
        json!({"id":2,"method":"tools/list"}),
        json!({"method":"tools/call","params":{"name":"fleet_status"}}),
    ];
    for (i, name) in ["list_nodes", "fleet_status", "fleet_status"]
        .iter()
        .enumerate()
    {
        seq.push(json!({"id":i+3,"method":"tools/call","params":{"name":name}}));
    }
    let input = seq
        .into_iter()
        .map(|mut v| {
            v["jsonrpc"] = json!("2.0");
            v.to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    let (ok, data) = run(&url, &["stdio"], &input, false);
    assert!(ok);
    let rows: Vec<Value> = data
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[1]["result"]["tools"].as_array().unwrap().len(), 9);
    assert_eq!(
        rows[2]["result"]["structuredContent"]["error"]["code"],
        "invalid_hub_response"
    );
    assert_eq!(
        rows[3]["result"]["structuredContent"]["error"]["http_status"],
        403
    );
    let good = &rows[4]["result"];
    assert_eq!(good["isError"], false);
    assert_eq!(
        serde_json::from_str::<Value>(good["content"][0]["text"].as_str().unwrap()).unwrap(),
        good["structuredContent"]
    );
    s.join().unwrap();
}
#[test]
fn rejects_unbounded_inputs_without_a_hub() {
    let url = "http://127.0.0.1:9";
    for (tool, args) in [
        ("list_jobs", json!({"page":true})),
        ("get_operation", json!({"operation_id":"../oops"})),
        (
            "request_config_approval",
            json!({"config_version":"known","node_ids":[],"batch_size":1}),
        ),
        (
            "request_config_approval",
            json!({"config_version":"known","node_ids":["a","a"],"batch_size":1}),
        ),
        ("fleet_status", json!({"arbitrary":"path"})),
    ] {
        assert_eq!(
            call(url, tool, args, false, true)["error"]["code"],
            "invalid_argument"
        );
    }
    let (ok, out) = run(url, &["list"], "", true);
    assert!(ok);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap()["tools"]
            .as_array()
            .unwrap()
            .len(),
        10
    );
    assert_eq!(
        call(
            "http://example.com",
            "fleet_status",
            json!({}),
            false,
            false
        )["error"]["code"],
        "invalid_connection"
    );
}
