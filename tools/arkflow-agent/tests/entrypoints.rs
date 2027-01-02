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
// The heavy stdio and large-transfer tests spawn subprocesses and saturate
// loopback in parallel with every other test; on a loaded machine their
// fixed 2s fixtures starve. Serialize them the way two_node_job_smoke does.
static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());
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
            Ok((s, _)) => {
                // Accepted sockets inherit the listener's non-blocking mode;
                // restore blocking so reads honor the 2s timeout and a
                // large response body can flow past the socket buffer.
                let _ = s.set_nonblocking(false);
                return s;
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(10))
            }
            Err(e) => panic!("missing fixture request: {e}"),
        }
    }
}
fn expect_request(s: &TcpStream, want: &str, body: Option<Value>) {
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut read = BufReader::new(s);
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
}
fn respond(mut s: TcpStream, status: u16, response: Value) {
    let data = response.to_string();
    // The peer may stop reading once a reply exceeds its local cap and
    // exit with a structured error; ignore the write outcome so the
    // fixture never blocks or panics on a truncated consumer.
    let _ = write!(
        s,
        "HTTP/1.1 {status} Fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",
        data.len()
    );
}
struct Exchange(&'static str, Option<Value>, u16, Value);
fn fixture(cases: Vec<Exchange>) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        for Exchange(want, body, status, response) in cases {
            let s = accept(&listener);
            expect_request(&s, want, body);
            respond(s, status, response);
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
    let mut child = Command::new(env!("CARGO_BIN_EXE_arkflow-agent"))
        .arg("stdio")
        .env_clear()
        .env("ARKFLOW_HUB_URL", &url)
        .env("ARKFLOW_TOKEN", TOKEN)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            if tx.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    // A real client keeps the pipe open until all matching responses are read.
    // The SDK may service protocol messages concurrently, so never assume
    // responses to pipelined requests arrive in submission order.
    let mut send = |mut msg: Value| {
        msg["jsonrpc"] = json!("2.0");
        writeln!(input, "{msg}").unwrap();
        input.flush().unwrap();
        if msg.get("id").is_none() {
            return Value::Null;
        }
        let line = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("missing MCP response");
        assert!(!line.contains(TOKEN));
        let response: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["id"], msg["id"]);
        response
    };
    let init = send(
        json!({"id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25",
        "capabilities":{},"clientInfo":{"name":"test-client","version":"1"}}}),
    );
    assert_eq!(init["result"]["protocolVersion"], "2025-11-25");
    assert_eq!(init["result"]["serverInfo"]["name"], "arkflow-agent");
    send(json!({"method":"notifications/initialized"}));
    let list = send(json!({"id":2,"method":"tools/list"}));
    assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 10);
    let unknown =
        send(json!({"id":3,"method":"tools/call","params":{"name":"request_config_approval"}}));
    assert_eq!(unknown["error"]["code"], -32602);
    let bad = send(json!({"id":4,"method":"tools/call","params":{"name":"list_nodes"}}));
    assert_eq!(
        bad["result"]["structuredContent"]["error"]["code"],
        "invalid_hub_response"
    );
    assert_eq!(bad["result"]["isError"], true);
    let forbidden = send(json!({"id":5,"method":"tools/call","params":{"name":"fleet_status"}}));
    assert_eq!(
        forbidden["result"]["structuredContent"]["error"]["http_status"],
        403
    );
    let last = send(json!({"id":6,"method":"tools/call","params":{"name":"fleet_status"}}));
    let good = &last["result"];
    assert_eq!(good["isError"], false);
    assert_eq!(
        serde_json::from_str::<Value>(good["content"][0]["text"].as_str().unwrap()).unwrap(),
        good["structuredContent"]
    );
    drop(input);
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
    reader.join().unwrap();
    s.join().unwrap();
}
#[test]
fn rejects_unbounded_inputs_without_a_hub() {
    let url = "http://127.0.0.1:9";
    for (tool, args) in [
        ("list_jobs", json!({"page":true})),
        ("list_approvals", json!({"status":"bogus"})),
        (
            "list_approvals",
            json!({"status":null,"page":1,"page_size":101}),
        ),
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
        11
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

#[test]
fn stdio_cancellation_does_not_dispatch_queued_approval() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mut child = Command::new(env!("CARGO_BIN_EXE_arkflow-agent"))
        .arg("stdio")
        .env_clear()
        .env("ARKFLOW_HUB_URL", &url)
        .env("ARKFLOW_TOKEN", TOKEN)
        .env("ARKFLOW_ALLOW_APPROVAL_REQUESTS", "1")
        .env("ARKFLOW_TIMEOUT_SECONDS", "15")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            if tx.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    let mut send = |mut msg: Value| {
        msg["jsonrpc"] = json!("2.0");
        writeln!(input, "{msg}").unwrap();
        input.flush().unwrap();
    };
    let receive = |id: u32| -> Value {
        let line = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("missing MCP response");
        assert!(!line.contains(TOKEN));
        let msg: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(msg["id"], id, "unexpected response: {msg}");
        assert!(msg.get("result").is_some(), "{msg}");
        msg["result"].clone()
    };
    let read = |id| json!({"id":id,"method":"tools/call","params":{"name":"fleet_status"}});
    let args = json!({"config_version":"hub-v2","node_ids":["edge"],"batch_size":1});
    let approval = |id| json!({"id":id,"method":"tools/call","params":{"name":"request_config_approval","arguments":args}});
    let ping = |id| json!({"id":id,"method":"ping"});
    let cancel = |id| json!({"method":"notifications/cancelled","params":{"requestId":id,"reason":"test cancellation"}});
    let status = json!({"state":"running"});

    send(
        json!({"id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"cancel-test","version":"1"}}}),
    );
    assert_eq!(receive(1)["protocolVersion"], "2025-11-25");
    send(json!({"method":"notifications/initialized"}));

    // Stall a real Hub read so the approval cannot acquire the serial turn.
    send(read(2));
    let first = accept(&listener);
    expect_request(&first, "GET /api/v1/status", None);
    send(approval(3));
    send(ping(4));
    receive(4);
    // The second ping confirms the SDK has processed the earlier cancellation.
    // No sleeps or guessed request duration are used to release the first call.
    send(cancel(3));
    send(ping(5));
    receive(5);
    respond(first, 200, status.clone());
    assert_eq!(receive(2)["isError"], false);

    send(read(6));
    let next = accept(&listener);
    // On the old implementation this is a POST made by cancelled request 3.
    expect_request(&next, "GET /api/v1/status", None);
    respond(next, 200, status.clone());
    assert_eq!(receive(6)["isError"], false);

    // Once dispatch has begun, cancellation cannot undo the received HTTP write.
    send(approval(7));
    let started = accept(&listener);
    expect_request(
        &started,
        "POST /api/v1/config-approvals",
        Some(args.clone()),
    );
    send(cancel(7));
    send(ping(8));
    receive(8);
    respond(
        started,
        201,
        json!({"request_id":"req","status":"pending","targets":["edge"]}),
    );

    send(read(9));
    let final_read = accept(&listener);
    expect_request(&final_read, "GET /api/v1/status", None);
    respond(final_read, 200, status);
    assert_eq!(receive(9)["isError"], false);

    drop(input);
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
    reader.join().unwrap();
    assert!(
        matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "unexpected additional Hub request"
    );
}

#[test]
fn version_prints_without_launcher_environment() {
    let out = Command::new(env!("CARGO_BIN_EXE_arkflow-agent"))
        .arg("--version")
        .env_clear()
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    assert!(out.stderr.is_empty());
    let stdout = String::from_utf8(out.stdout).unwrap();
    let version = env!("CARGO_PKG_VERSION");
    assert_eq!(stdout.trim(), format!("arkflow-agent {version}"));
    // The short flag behaves the same; neither form requires a Hub URL or
    // token, so install scripts can smoke the binary before configuration.
    let short = Command::new(env!("CARGO_BIN_EXE_arkflow-agent"))
        .arg("-V")
        .env_clear()
        .output()
        .unwrap();
    assert!(short.status.success());
}

#[test]
fn list_approvals_projects_page_metadata_only() {
    let (url, s) = fixture(vec![
        Exchange(
            "GET /api/v1/config-approvals?page=1&page_size=25",
            None,
            200,
            json!({"page":1,"page_size":25,"total":1,"items":[
                {"request_id":"req-1","status":"pending","targets":["edge"],
                 "config_version_id":"hub-v2","batch_size":1,"requester_id":"operator",
                 "rollout_id":null,"created_at_ms":1,"updated_at_ms":2,
                 "expires_at_ms":3,"correlation_id":"arkflow-client-x","content":{"secret":TOKEN}}
            ]}),
        ),
        Exchange(
            "GET /api/v1/config-approvals?status=pending&page=2&page_size=5",
            None,
            200,
            json!({"page":2,"page_size":5,"total":0,"items":[]}),
        ),
    ]);
    let page = call(&url, "list_approvals", json!({}), true, false);
    assert_eq!(page["total"], 1);
    let item = &page["items"][0];
    assert_eq!(item["request_id"], "req-1");
    assert_eq!(item["config_version_id"], "hub-v2");
    assert_eq!(item["status"], "pending");
    // The allowlist projection drops unknown fields such as raw content.
    assert!(item.get("content").is_none());
    assert!(!page.to_string().contains(TOKEN));
    let filtered = call(
        &url,
        "list_approvals",
        json!({"status":"pending","page":2,"page_size":5}),
        true,
        false,
    );
    assert_eq!(filtered["items"].as_array().unwrap().len(), 0);
    s.join().unwrap();
}

#[test]
fn timeout_returns_transport_error_without_resubmitting() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mut child = Command::new(env!("CARGO_BIN_EXE_arkflow-agent"))
        .args(["call", "request_config_approval"])
        .env_clear()
        .env("ARKFLOW_HUB_URL", &url)
        .env("ARKFLOW_TOKEN", TOKEN)
        // The request must give up before the fixture answers anything.
        .env("ARKFLOW_TIMEOUT_SECONDS", "0.1")
        .env("ARKFLOW_ALLOW_APPROVAL_REQUESTS", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(
            json!({"config_version":"hub-v2","node_ids":["edge"],"batch_size":1})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(!out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    let reply: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(reply["error"]["code"], "transport_error");
    assert!(reply["error"]["correlation_id"].is_string(), "{reply}");
    // Exactly one request reached the Hub: the agent never retries a
    // submission whose receipt was lost.
    let first = accept(&listener);
    expect_request(
        &first,
        "POST /api/v1/config-approvals",
        Some(json!({"config_version":"hub-v2","node_ids":["edge"],"batch_size":1})),
    );
    thread::sleep(Duration::from_millis(500));
    assert!(
        matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "the agent resubmitted after a timeout"
    );
}

#[test]
fn oversized_hub_reply_is_rejected_locally() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    let padding = "x".repeat(4 * 1024 * 1024 + 64);
    let (url, s) = fixture(vec![Exchange(
        "GET /api/v1/status",
        None,
        200,
        json!({"state":"running","padding":padding}),
    )]);
    let reply = call(&url, "fleet_status", json!({}), false, false);
    assert_eq!(reply["error"]["code"], "response_too_large");
    assert!(reply["error"]["correlation_id"].is_string(), "{reply}");
    s.join().unwrap();
}

#[test]
fn stdio_call_budget_is_bounded() {
    let _serial = ONE_AT_A_TIME.lock().unwrap_or_else(|e| e.into_inner());
    // The number of legitimate refills depends on elapsed time. Serve status
    // requests until the agent actually reports exhaustion, counting Hub hits.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = std::sync::mpsc::channel();
    listener.set_nonblocking(true).unwrap();
    let s = thread::spawn(move || {
        let mut served = 0;
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).unwrap();
                    expect_request(&stream, "GET /api/v1/status", None);
                    respond(stream, 200, json!({"state":"running"}));
                    served += 1;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if stopped.recv_timeout(Duration::from_millis(1))
                        != Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                    {
                        return served;
                    }
                }
                Err(e) => panic!("accept status request: {e}"),
            }
        }
    });
    let mut child = Command::new(env!("CARGO_BIN_EXE_arkflow-agent"))
        .arg("stdio")
        .env_clear()
        .env("ARKFLOW_HUB_URL", &url)
        .env("ARKFLOW_TOKEN", TOKEN)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = thread::spawn(move || {
        for line in BufReader::new(output).lines() {
            if tx.send(line.unwrap()).is_err() {
                break;
            }
        }
    });
    let mut send = |mut msg: Value| {
        msg["jsonrpc"] = json!("2.0");
        writeln!(input, "{msg}").unwrap();
        input.flush().unwrap();
        if msg.get("id").is_none() {
            return Value::Null;
        }
        let line = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("missing MCP response");
        let response: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["id"], msg["id"]);
        response
    };
    send(
        json!({"id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25",
        "capabilities":{},"clientInfo":{"name":"budget-test","version":"1"}}}),
    );
    send(json!({"method":"notifications/initialized"}));
    // Wait for each reply before the next call: the 30-slot pending queue
    // cannot be full. Only the per-session token bucket can reject this
    // bounded sequence. Allow refills on a loaded runner.
    let mut succeeded = 0;
    let mut limited = false;
    let started = Instant::now();
    for id in 2..122 {
        let response =
            send(json!({"id":id,"method":"tools/call","params":{"name":"fleet_status"}}));
        if response["result"]["structuredContent"]["error"]["code"] == "rate_limited" {
            assert_eq!(response["result"]["isError"], true);
            limited = true;
            break;
        }
        assert_eq!(response["result"]["isError"], false, "{response}");
        succeeded += 1;
    }
    assert!(
        limited && (30..=30 + started.elapsed().as_secs()).contains(&succeeded),
        "expected the initial 30 calls before exhaustion; successful calls: {succeeded}"
    );
    stop.send(()).unwrap();
    assert_eq!(
        s.join().unwrap(),
        succeeded,
        "a rejected call reached the Hub"
    );
    drop(input);
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success() && out.stderr.is_empty(), "{out:?}");
    reader.join().unwrap();
}
