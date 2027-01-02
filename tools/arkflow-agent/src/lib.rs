//! Bounded ArkFlow operator API for programmatic Rust callers, the CLI and MCP.
pub mod model;
pub mod stdio;
pub mod tools;
use reqwest::{blocking::Client, header, Method, Url};
use serde::Serialize;
use serde_json::{json, Value};
use std::{
    env,
    io::Read,
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
pub use tools::Command;

pub const MAX_BODY: usize = 2 * 1024 * 1024;
const MAX_REPLY: usize = 4 * 1024 * 1024;
pub const FRAME_LIMIT: usize = 2 * MAX_BODY + 65536;

#[derive(Debug, Serialize)]
pub struct Error {
    pub code: String,
    pub message: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
}
pub type Result<T> = std::result::Result<T, Error>;
impl Error {
    pub fn new(code: &str, message: &'static str) -> Self {
        Self {
            code: code.into(),
            message,
            http_status: None,
            correlation_id: None,
        }
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for Error {}
pub fn invalid(s: &'static str) -> Error {
    Error::new("invalid_argument", s)
}
fn bad_response() -> Error {
    Error::new(
        "invalid_hub_response",
        "Hub did not return the expected result.",
    )
}
fn connection() -> Error {
    Error::new("invalid_connection","Use a bare HTTPS origin (HTTP only on loopback) and provide the operator token through ARKFLOW_TOKEN.")
}
static NEXT: AtomicU64 = AtomicU64::new(1);
fn correlation() -> String {
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!(
        "arkflow-client-{:x}-{stamp:x}-{:x}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}
fn redact(v: &mut Value, token: &str) {
    match v {
        Value::String(s) if s.contains(token) => *s = s.replace(token, "[redacted]"),
        Value::Array(a) => a.iter_mut().for_each(|v| redact(v, token)),
        Value::Object(o) => o.values_mut().for_each(|v| redact(v, token)),
        _ => {}
    }
}

pub struct HubClient {
    origin: Url,
    token: String,
    http: Client,
    approval_requests: bool,
}
impl HubClient {
    pub fn from_env() -> Result<Self> {
        let timeout = env::var("ARKFLOW_TIMEOUT_SECONDS")
            .unwrap_or_else(|_| "10".into())
            .parse::<f64>()
            .map_err(|_| invalid("ARKFLOW_TIMEOUT_SECONDS must be 0.1-30 seconds."))?;
        Self::new(
            &env::var("ARKFLOW_HUB_URL").unwrap_or_default(),
            env::var("ARKFLOW_TOKEN").unwrap_or_default(),
            timeout,
            env::var("ARKFLOW_ALLOW_APPROVAL_REQUESTS").as_deref() == Ok("1"),
        )
    }
    pub fn new(origin: &str, token: String, timeout: f64, approval_requests: bool) -> Result<Self> {
        let (_, authority) = origin.split_once("://").ok_or_else(connection)?;
        let authority = authority.strip_suffix('/').unwrap_or(authority);
        if authority.is_empty()
            || authority
                .bytes()
                .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || b"/@?#\\".contains(&b))
        {
            return Err(connection());
        }
        let origin = Url::parse(origin).map_err(|_| connection())?;
        let local = matches!(origin.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
        if origin.host().is_none()
            || !(origin.scheme() == "https" || origin.scheme() == "http" && local)
            || token.is_empty()
            || !token.bytes().all(|b| (33..=126).contains(&b))
        {
            return Err(connection());
        }
        if !(0.1..=30.0).contains(&timeout) {
            return Err(invalid("ARKFLOW_TIMEOUT_SECONDS must be 0.1-30 seconds."));
        }
        let http = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .http1_only()
            .pool_max_idle_per_host(0)
            .timeout(Duration::from_secs_f64(timeout))
            .build()
            .map_err(|_| connection())?;
        Ok(Self {
            origin,
            token,
            http,
            approval_requests,
        })
    }
    pub fn catalogue(&self) -> Vec<Value> {
        tools::catalogue(self.approval_requests)
    }
    pub fn call(&self, name: &str, args: Value) -> Result<Value> {
        self.dispatch(tools::decode(name, args, &self.catalogue())?)
    }
    fn exchange(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
        body: Option<Value>,
    ) -> Result<Value> {
        let mut url = self.origin.clone();
        url.set_path(&format!("/api/v1{path}"));
        if !query.is_empty() {
            url.query_pairs_mut().extend_pairs(query.iter().copied());
        }
        let cid = correlation();
        let transport = || {
            let mut e = Error::new(
                "transport_error",
                "No confirmed response; inspect Hub state before repeating a request.",
            );
            e.correlation_id = Some(cid.clone());
            e
        };
        let mut req = self
            .http
            .request(method, url)
            .bearer_auth(&self.token)
            .header(header::ACCEPT, "application/json")
            .header("X-Correlation-ID", &cid);
        if let Some(data) = body {
            let bytes = serde_json::to_vec(&data).map_err(|_| invalid("Invalid request body."))?;
            if bytes.len() > MAX_BODY {
                return Err(invalid("Request body exceeds the Hub's 2 MiB limit."));
            }
            req = req
                .header(header::CONTENT_TYPE, "application/json")
                .body(bytes);
        }
        let res = req.send().map_err(|_| transport())?;
        let status = res.status();
        let mut bytes = Vec::new();
        res.take(MAX_REPLY as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| transport())?;
        if !status.is_success() {
            let code = if bytes.len() <= MAX_REPLY {
                serde_json::from_slice::<Value>(&bytes)
                    .ok()
                    .and_then(|v| v.get("code")?.as_str().map(String::from))
            } else {
                None
            };
            let mut e = Error::new(
                "hub_http_error",
                if matches!(status.as_u16(), 401 | 403) {
                    "Hub denied access."
                } else {
                    "Hub rejected the request."
                },
            );
            if let Some(c) = code.filter(|s| {
                !s.contains(&self.token)
                    && (1..=81).contains(&s.len())
                    && s.as_bytes()[0].is_ascii_lowercase()
                    && s.bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            }) {
                e.code = c
            }
            e.http_status = Some(status.as_u16());
            e.correlation_id = Some(cid);
            return Err(e);
        }
        if bytes.len() > MAX_REPLY {
            let mut e = Error::new(
                "response_too_large",
                "Hub result exceeded the 4 MiB local limit.",
            );
            e.correlation_id = Some(cid);
            return Err(e);
        }
        serde_json::from_slice(&bytes).map_err(|_| bad_response())
    }

    /// Typed SDK entry point. Both frontends share the same validation and projections.
    pub fn execute(&self, cmd: Command) -> Result<model::Reply> {
        use model::{parse, Reply};
        let decode: fn(Value) -> Result<Reply> = match &cmd {
            Command::FleetStatus {} => |v| parse(v).map(Reply::Fleet),
            Command::ListNodes { .. } => |v| parse(v).map(Reply::Nodes),
            Command::ListJobs { .. } => |v| parse(v).map(Reply::Jobs),
            Command::ListApprovals { .. } => |v| parse(v).map(Reply::Approvals),
            Command::ValidateJob { .. } => |v| parse(v).map(Reply::Validation),
            Command::ValidateNodeConfig { .. }
            | Command::DiffNodeConfig { .. }
            | Command::GetOperation { .. } => |v| parse(v).map(Reply::Operation),
            Command::RequestConfigApproval { .. } | Command::GetApproval { .. } => {
                |v| parse(v).map(Reply::Approval)
            }
            Command::GetRollout { .. } => |v| parse(v).map(Reply::Rollout),
        };
        decode(self.dispatch(cmd)?)
    }
    fn dispatch(&self, cmd: Command) -> Result<Value> {
        use tools::{id, page, targets};
        use Command::*;
        let get = |p: &str| self.exchange(Method::GET, p, &[], None);
        let post = |p: &str, b| self.exchange(Method::POST, p, &[], Some(b));
        let list = |path: &str, p: u32, s: u32| {
            page(p, s)?;
            self.exchange(
                Method::GET,
                path,
                &[("page", &p.to_string()), ("page_size", &s.to_string())],
                None,
            )
        };
        let mut out = match cmd {
            FleetStatus {} => model::project::<model::Fleet>(get("/status")?)?,
            ListNodes { page, page_size } => {
                model::page::<model::Node>(list("/nodes", page, page_size)?)?
            }
            ListJobs { page, page_size } => {
                model::page::<model::Job>(list("/jobs", page, page_size)?)?
            }
            ListApprovals {
                status,
                page: list_page,
                page_size,
            } => {
                page(list_page, page_size)?;
                let page_s = list_page.to_string();
                let size_s = page_size.to_string();
                let mut query: Vec<(&str, String)> = vec![("page", page_s), ("page_size", size_s)];
                // Status leads the query string to mirror the documented
                // reconciliation shape: /config-approvals?status=...&page=...
                if let Some(status) = status {
                    query.insert(0, ("status", status.as_str().to_owned()));
                }
                let refs: Vec<(&str, &str)> = query
                    .iter()
                    .map(|(key, value)| (*key, value.as_str()))
                    .collect();
                model::page::<model::Approval>(self.exchange(
                    Method::GET,
                    "/config-approvals",
                    &refs,
                    None,
                )?)?
            }
            ValidateNodeConfig {
                node_id,
                format,
                content,
            } => {
                if !matches!(format.as_str(), "yaml" | "json" | "toml") || content.trim().is_empty()
                {
                    return Err(invalid("Supply a nonempty YAML, JSON, or TOML candidate."));
                }
                model::operation(post(
                    &format!("/nodes/{}/configuration/validate", id(&node_id)?),
                    json!({"format":format,"content":content}),
                )?)?
            }
            ValidateJob { spec, node_ids } => {
                targets(&node_ids)?;
                model::validate_job(
                    post("/jobs/validate", json!({"spec":spec,"node_ids":node_ids}))?,
                    &node_ids,
                )?
            }
            DiffNodeConfig {
                node_id,
                from_version,
                to_version,
            } => model::operation(self.exchange(
                Method::GET,
                &format!("/nodes/{}/configuration/diff", id(&node_id)?),
                &[("from", id(&from_version)?), ("to", id(&to_version)?)],
                None,
            )?)?,
            GetOperation { operation_id } => {
                model::operation(get(&format!("/operations/{}", id(&operation_id)?))?)?
            }
            RequestConfigApproval {
                config_version,
                node_ids,
                batch_size,
            } => {
                if !self.approval_requests {
                    return Err(Error::new(
                        "approval_requests_disabled",
                        "Submitting approval requests is disabled.",
                    ));
                }
                id(&config_version)?;
                targets(&node_ids)?;
                if !(1..=256).contains(&batch_size) {
                    return Err(invalid("Batch size must be 1-256."));
                }
                model::project::<model::Approval>(post(
                    "/config-approvals",
                    json!({"config_version":config_version,"node_ids":node_ids,"batch_size":batch_size}),
                )?)?
            }
            GetApproval { request_id } => model::project::<model::Approval>(get(&format!(
                "/config-approvals/{}",
                id(&request_id)?
            ))?)?,
            GetRollout { rollout_id } => {
                model::rollout(get(&format!("/rollouts/{}", id(&rollout_id)?))?)?
            }
        };
        redact(&mut out, &self.token);
        Ok(out)
    }
}
