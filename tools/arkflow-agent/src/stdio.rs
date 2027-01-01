//! MCP stdio: one bounded JSON-RPC message per line; no listener or background polling.
use crate::{Error, HubClient, FRAME_LIMIT};
use serde_json::{json, Value};
use std::{
    io::{self, BufRead, Write},
    time::Instant,
};

const VERSION: &str = "2025-11-25";
#[derive(PartialEq)]
enum Phase {
    New,
    Starting,
    Ready,
}
struct Session<'a> {
    hub: &'a HubClient,
    tools: Vec<Value>,
    phase: Phase,
    credits: f64,
    last: Instant,
}
fn rpc_error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}
impl Session<'_> {
    fn message(&mut self, doc: Value) -> Option<Value> {
        let method = match doc.get("method").and_then(Value::as_str) {
            Some(s) if doc["jsonrpc"] == "2.0" => s,
            _ => return Some(rpc_error(&Value::Null, -32600, "Invalid request.")),
        };
        let Some(id) = doc.get("id") else {
            if method == "notifications/initialized" && self.phase == Phase::Starting {
                self.phase = Phase::Ready;
            }
            return None;
        };
        if !(id.is_string() || id.is_u64() || id.is_i64()) {
            return Some(rpc_error(&Value::Null, -32600, "Invalid request id."));
        }
        let empty = json!({});
        let p = doc.get("params").unwrap_or(&empty);
        if !p.is_object() {
            return Some(rpc_error(id, -32602, "Expected object params."));
        }
        let result = match method {
            "ping" => json!({}),
            "initialize" => {
                if self.phase != Phase::New
                    || !p["protocolVersion"].is_string()
                    || !p["capabilities"].is_object()
                    || !p["clientInfo"].is_object()
                {
                    return Some(rpc_error(id, -32602, "Invalid initialization."));
                }
                self.phase = Phase::Starting;
                json!({"protocolVersion":VERSION,"capabilities":{"tools":{"listChanged":false}},"serverInfo":{"name":"arkflow-agent","version":env!("CARGO_PKG_VERSION")}})
            }
            _ if self.phase != Phase::Ready => {
                return Some(rpc_error(id, -32600, "Initialize the session first."))
            }
            "tools/list" => {
                if !p["cursor"].is_null() {
                    return Some(rpc_error(id, -32602, "Unknown cursor."));
                }
                json!({"tools":self.tools})
            }
            "tools/call" => {
                let args = p.get("arguments").unwrap_or(&empty);
                let Some(name) = p["name"]
                    .as_str()
                    .filter(|n| self.tools.iter().any(|t| t["name"] == *n) && args.is_object())
                else {
                    return Some(rpc_error(id, -32602, "Unknown tool or malformed call."));
                };
                let now = Instant::now();
                self.credits =
                    (self.credits + now.duration_since(self.last).as_secs_f64()).min(30.);
                self.last = now;
                let res = if self.credits < 1. {
                    Err(Error::new(
                        "rate_limited",
                        "Local call limit reached; wait before a new call.",
                    ))
                } else {
                    self.credits -= 1.;
                    self.hub.call(name, args.clone())
                };
                let failed = res.is_err();
                let value = res.unwrap_or_else(|e| json!({"error":e}));
                json!({"content":[{"type":"text","text":value.to_string()}],"structuredContent":value,"isError":failed})
            }
            _ => return Some(rpc_error(id, -32601, "Method not found.")),
        };
        Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
    }
}

/// Consume an entire oversized line without retaining it. The next message remains usable.
fn frame(input: &mut impl BufRead) -> io::Result<Option<std::result::Result<Vec<u8>, ()>>> {
    let mut buf = Vec::new();
    let mut overflow = false;
    loop {
        let chunk = input.fill_buf()?;
        if chunk.is_empty() {
            return Ok(if overflow {
                Some(Err(()))
            } else if buf.is_empty() {
                None
            } else {
                Some(Ok(buf))
            });
        }
        let nl = chunk.iter().position(|&c| c == b'\n');
        let n = nl.map_or(chunk.len(), |i| i + 1);
        if !overflow {
            if n > FRAME_LIMIT - buf.len() {
                overflow = true;
                buf.clear()
            } else {
                buf.extend_from_slice(&chunk[..n]);
            }
        }
        input.consume(n);
        if nl.is_some() {
            return Ok(Some(if overflow { Err(()) } else { Ok(buf) }));
        }
    }
}
pub fn serve(hub: &HubClient, mut input: impl BufRead, mut output: impl Write) -> io::Result<()> {
    let mut s = Session {
        hub,
        tools: hub.catalogue(),
        phase: Phase::New,
        credits: 30.,
        last: Instant::now(),
    };
    while let Some(next) = frame(&mut input)? {
        let reply = match next {
            Err(()) => Some(rpc_error(&Value::Null, -32600, "Message too large.")),
            Ok(b) => match serde_json::from_slice(&b) {
                Ok(d) => s.message(d),
                Err(_) => Some(rpc_error(&Value::Null, -32700, "Invalid JSON.")),
            },
        };
        if let Some(msg) = reply {
            serde_json::to_writer(&mut output, &msg)?;
            output.write_all(b"\n")?;
            output.flush()?
        }
    }
    Ok(())
}
