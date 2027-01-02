//! L1 acceptance: launch the real `arkflow-agent stdio` subprocess using
//! each external MCP host's actual stdio configuration shape (command,
//! args, env) taken from `acceptance/`. The fixtures carry placeholders
//! only — no tokens — and the test substitutes the local binary and a
//! loopback fixture Hub. Tool discovery and a read-only call must behave
//! identically under every host shape, with the opt-in approval-request
//! tool absent from the default catalogue.
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

const TOKEN: &str = "host-shape-bearer";

/// The per-host stdio server entry: command, args and env, exactly the
/// fields each host's config declares.
struct HostShape {
    host: &'static str,
    command: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
}

fn load_shape(host: &'static str, file: &str) -> HostShape {
    let raw: Value = serde_json::from_str(
        &std::fs::read_to_string(file).unwrap_or_else(|error| panic!("read {file}: {error}")),
    )
    .unwrap();
    // Claude Code and Cursor group servers under `mcpServers`; Codex uses
    // `mcp_servers` (TOML tables, mirrored here as JSON).
    let entry = &raw["mcpServers"]["arkflow"];
    let entry = if entry.is_object() {
        entry
    } else {
        &raw["mcp_servers"]["arkflow"]
    };
    assert!(entry.is_object(), "{file}: no arkflow server entry");
    let substitute = |value: &str| -> String {
        value
            .replace("<ARKFLOW_AGENT_BIN>", env!("CARGO_BIN_EXE_arkflow-agent"))
            .replace("<ARKFLOW_HUB_URL>", "http://placeholder.invalid")
            .replace("<ARKFLOW_TOKEN>", TOKEN)
    };
    let mut env = BTreeMap::new();
    for (key, value) in entry["env"].as_object().expect("env object") {
        env.insert(
            key.clone(),
            substitute(value.as_str().expect("env string value")),
        );
    }
    HostShape {
        host,
        command: substitute(entry["command"].as_str().expect("command string")),
        args: entry["args"]
            .as_array()
            .expect("args array")
            .iter()
            .map(|arg| substitute(arg.as_str().expect("arg string")))
            .collect(),
        env,
    }
}

fn talk(shape: &HostShape, hub_url: &str, list_len: usize) {
    let mut child = Command::new(&shape.command)
        .args(&shape.args)
        .env_clear()
        .envs(&shape.env)
        .env("ARKFLOW_HUB_URL", hub_url)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap_or_else(|error| panic!("{}: spawn: {error}", shape.host));
    let mut input = child.stdin.take().unwrap();
    let output = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let mut send = |msg: Value| {
        writeln!(input, "{msg}").unwrap();
        input.flush().unwrap();
    };
    let receive = |id: u64| -> Value {
        let deadline = Duration::from_secs(5);
        let until = std::time::Instant::now() + deadline;
        loop {
            let line = rx
                .recv_timeout(until.saturating_duration_since(std::time::Instant::now()))
                .expect("missing MCP response");
            let response: Value = serde_json::from_str(&line).unwrap();
            if response.get("id").is_some_and(|value| *value == json!(id)) {
                return response;
            }
            // A different in-flight frame (e.g. a server-initiated message)
            // is not the answer to this request.
        }
    };
    send(
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"host-shape","version":"1"}}}),
    );
    let init = receive(1);
    assert_eq!(
        init["result"]["protocolVersion"], "2025-11-25",
        "{}",
        shape.host
    );
    assert_eq!(init["result"]["serverInfo"]["name"], "arkflow-agent");
    send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
    send(json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}));
    let list = receive(2);
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), list_len, "{}", shape.host);
    assert!(
        tools
            .iter()
            .all(|tool| tool["name"] != "request_config_approval"),
        "{}: default catalogue must not offer approval requests",
        shape.host
    );
    // One real read against the loopback fixture Hub.
    send(
        json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"list_nodes","arguments":{"page":1,"page_size":3}}}),
    );
    let call = receive(3);
    assert_eq!(call["result"]["isError"], false, "{}: {call}", shape.host);
    assert_eq!(
        call["result"]["structuredContent"]["page"],
        json!(1),
        "{}",
        shape.host
    );
    drop(input);
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success() && out.stderr.is_empty(),
        "{}: {out:?}",
        shape.host
    );
}

#[test]
fn host_stdio_shapes_behave_identically() {
    let shapes = [
        load_shape("claude-code", "acceptance/claude-code.json"),
        load_shape("cursor", "acceptance/cursor.json"),
        load_shape("codex", "acceptance/codex.json"),
    ];
    // Every shape runs against its own loopback fixture Hub so the reads
    // cannot interfere; the catalogue assertion is offline (no Hub needed).
    for shape in &shapes {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (mut stream, _) = loop {
                match listener.accept() {
                    Ok(pair) => break pair,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(10))
                    }
                    Err(e) => panic!("fixture accept: {e}"),
                }
            };
            let _ = stream.set_nonblocking(false);
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let mut length = 0usize;
            loop {
                line.clear();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                if let Some((key, value)) = line.trim_end().split_once(':') {
                    if key.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            let mut body = vec![0u8; length];
            reader.read_exact(&mut body).unwrap();
            let data = json!({"page":1,"page_size":3,"total":0,"items":[]}).to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}",
                data.len()
            )
            .unwrap();
        });
        talk(shape, &url, 10);
        server.join().unwrap();
    }
}

#[test]
fn offline_catalogue_matches_every_host_shape() {
    for (host, file) in [
        ("claude-code", "acceptance/claude-code.json"),
        ("cursor", "acceptance/cursor.json"),
        ("codex", "acceptance/codex.json"),
    ] {
        let shape = load_shape(host, file);
        // The shape's env lacks a reachable Hub on purpose: tools/list must
        // not require one.
        let mut child = Command::new(&shape.command)
            .args(&shape.args)
            .env_clear()
            .envs(&shape.env)
            .env("ARKFLOW_HUB_URL", "http://127.0.0.1:9")
            .env("ARKFLOW_TOKEN", TOKEN)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let output = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(output).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        writeln!(input, r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{"protocolVersion":"2025-11-25","capabilities":{{}},"clientInfo":{{"name":"h","version":"1"}}}}}}"#).unwrap();
        writeln!(
            input,
            r#"{{"jsonrpc":"2.0","method":"notifications/initialized"}}"#
        )
        .unwrap();
        writeln!(input, r#"{{"jsonrpc":"2.0","id":2,"method":"tools/list"}}"#).unwrap();
        input.flush().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut list = None;
        while std::time::Instant::now() < deadline {
            let line = rx
                .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
                .expect("missing tools/list response");
            let response: Value = serde_json::from_str(&line).unwrap();
            if response.get("id").is_some_and(|value| *value == json!(2)) {
                list = Some(response);
                break;
            }
        }
        let list = list.expect("tools/list");
        let tools = list["result"]["tools"].as_array().unwrap();
        assert_eq!(tools.len(), 10, "{host}");
        drop(input);
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{host}: {out:?}");
    }
}
