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

//! HTTP input component
//!
//! Receive data from HTTP endpoints

use crate::DELIVERY_CHANNEL_CAPACITY;
use arkflow_core::codec::Codec;
use arkflow_core::component::{register_input_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder, NoopAck};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, Resource};
use async_trait::async_trait;
use axum::http::header;
use axum::http::header::HeaderMap;
use axum::{extract::State, http::StatusCode, routing::post, Router};
use base64::Engine;
use flume::{Receiver, Sender};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use subtle::ConstantTimeEq;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tower_http::cors::CorsLayer;

/// HTTP input configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthType {
    /// Basic authentication
    Basic { username: String, password: String },
    /// Bearer token authentication
    Bearer { token: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpInputConfig {
    /// Listening address
    pub address: String,
    /// Path
    pub path: String,
    /// Whether CORS is enabled
    pub cors_enabled: Option<bool>,
    /// Authentication configuration
    pub auth: Option<AuthType>,
}

/// HTTP input component
pub struct HttpInput {
    input_name: Option<String>,
    config: HttpInputConfig,
    address: SocketAddr,
    #[allow(clippy::type_complexity)]
    server_handle: Arc<Mutex<Option<tokio::task::JoinHandle<Result<(), Error>>>>>,
    sender: Arc<Sender<MessageBatch>>,
    receiver: Arc<Receiver<MessageBatch>>,
    /// Set when the listener task ends (error or abort). The input itself
    /// holds `sender`, so the channel NEVER disconnects by itself: without
    /// this signal a dead listener left `read` waiting forever instead of
    /// surfacing the disconnection the engine reconnects on.
    server_down: Arc<std::sync::atomic::AtomicBool>,
    server_down_notify: Arc<tokio::sync::Notify>,
    connected: AtomicBool,
    auth: Option<AuthType>,
    codec: Option<Arc<dyn Codec>>,
}

struct AppStateInner {
    sender: Sender<MessageBatch>,
    auth: Option<AuthType>,
    codec: Option<Arc<dyn Codec>>,
}

/// Publishes the listener's death on EVERY exit path — normal return, serve
/// error, task abort, and panic. `axum::serve(...).await` only returns on a
/// listener error; an aborted or panicking task never reaches code placed
/// after the await, and `read` would then stay parked on a channel whose
/// sender this input itself keeps alive.
struct ListenerDeathGuard {
    down: Arc<std::sync::atomic::AtomicBool>,
    notify: Arc<tokio::sync::Notify>,
}

impl Drop for ListenerDeathGuard {
    fn drop(&mut self) {
        self.down.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }
}

type AppState = Arc<AppStateInner>;

impl HttpInput {
    pub fn new(
        name: Option<&str>,
        config: HttpInputConfig,
        codec: Option<Arc<dyn Codec>>,
    ) -> Result<Self, Error> {
        let address = config.address.parse::<SocketAddr>().map_err(|error| {
            Error::Config(format!(
                "http input: invalid address {:?}: {error}",
                config.address
            ))
        })?;
        // Axum's Router::route panics on invalid input. Check its
        // leading-slash and legacy-segment rules, then use the same matcher
        // to check templates without rejecting valid captures or wildcards.
        if !config.path.starts_with('/')
            || config
                .path
                .split('/')
                .any(|part| part.starts_with([':', '*']))
        {
            return Err(Error::Config(format!(
                "http input: path {:?} must start with '/' and use braces for route parameters",
                config.path
            )));
        }
        matchit::Router::new()
            .insert(config.path.as_str(), ())
            .map_err(|error| {
                Error::Config(format!(
                    "http input: invalid path {:?}: {error}",
                    config.path
                ))
            })?;
        let (sender, receiver) = flume::bounded::<MessageBatch>(DELIVERY_CHANNEL_CAPACITY);
        let auth = config.auth.clone();

        Ok(Self {
            input_name: name.map(str::to_string),
            config,
            address,
            server_handle: Arc::new(Mutex::new(None)),
            connected: AtomicBool::new(false),
            sender: Arc::new(sender),
            receiver: Arc::new(receiver),
            server_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            server_down_notify: Arc::new(tokio::sync::Notify::new()),
            auth,
            codec,
        })
    }

    async fn handle_request(
        State(state): State<AppState>,
        headers: HeaderMap,
        body: axum::extract::Json<serde_json::Value>,
    ) -> StatusCode {
        if let Some(auth_config) = &state.auth {
            if !validate_auth(&headers, auth_config).await {
                return StatusCode::UNAUTHORIZED;
            }
        }

        // Convert JSON to bytes for codec processing
        let json_bytes = match serde_json::to_vec(&body.0) {
            Ok(bytes) => bytes,
            Err(_) => return StatusCode::BAD_REQUEST,
        };

        // Apply codec if configured
        let msg =
            match crate::input::codec_helper::apply_codec_to_payload(&json_bytes, &state.codec)
                .await
            {
                Ok(msg) => msg,
                Err(_) => return StatusCode::BAD_REQUEST,
            };

        match state.sender.send_async(msg).await {
            Ok(()) => StatusCode::OK,
            Err(_) => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
}

#[async_trait]
impl Input for HttpInput {
    async fn connect(&self) -> Result<(), Error> {
        if self.connected.load(Ordering::SeqCst) {
            // A listener that died leaves `connected` set: `read()` reports
            // the disconnection and the supervisor reconnects by calling
            // this again. Reap the dead listener and fall through to rebind
            // instead of short-circuiting — returning Ok here would keep
            // `server_down` set and every later read would report the same
            // disconnection forever.
            if !self.server_down.load(Ordering::SeqCst) {
                return Ok(());
            }
            let previous = self.server_handle.lock().await.take();
            self.connected.store(false, Ordering::SeqCst);
            if let Some(handle) = previous {
                handle.abort();
                // Wait until the dead task is dropped so its death guard
                // cannot flip the freshly cleared marker back to "down".
                let _ = handle.await;
            }
        }

        let path = self.config.path.clone();

        let app_state = Arc::new(AppStateInner {
            sender: self.sender.as_ref().clone(),
            auth: self.auth.clone(),
            codec: self.codec.clone(),
        });

        let app = Router::new()
            .route(&path, post(Self::handle_request))
            .with_state(app_state);

        let app = if self.config.cors_enabled.unwrap_or(false) {
            app.layer(CorsLayer::very_permissive())
        } else {
            app
        };

        let addr = self.address;

        // Bind inside connect so a port conflict fails THIS call: a bind
        // panic in a detached listener task would leave the input silently
        // "connected" with no server behind it and no error anywhere.
        let listener = TcpListener::bind(&addr)
            .await
            .map_err(|e| Error::Connection(format!("HTTP input failed to bind {addr}: {e}")))?;

        // A reconnect rebinds: clear the previous listener's down marker.
        self.server_down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let server_down = Arc::clone(&self.server_down);
        let server_down_notify = Arc::clone(&self.server_down_notify);
        let server_handle = tokio::spawn(async move {
            // Publishes the listener's death on return, error, abort, and
            // panic: `axum::serve(...).await` never returns when the task is
            // aborted, so a post-await store would miss that path.
            let _death = ListenerDeathGuard {
                down: server_down,
                notify: server_down_notify,
            };
            axum::serve(listener, app.into_make_service())
                .await
                .map_err(|e| Error::Connection(format!("HTTP server error: {}", e)))
        });

        let server_handle_arc = self.server_handle.clone();
        let mut server_handle_arc_mutex = server_handle_arc.lock().await;
        *server_handle_arc_mutex = Some(server_handle);
        self.connected.store(true, Ordering::SeqCst);

        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        if !self.connected.load(Ordering::SeqCst) {
            return Err(Error::Connection("The input is not connected".to_string()));
        }
        // A dead listener can never deliver again: report it up front (the
        // channel itself stays open because this input holds the sender).
        if self.server_down.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Error::Disconnection);
        }

        // Register for the death notification BEFORE the receive so a
        // listener exit between the check above and the wait is not missed.
        let mut down = std::pin::pin!(self.server_down_notify.notified());
        down.as_mut().enable();
        // Re-check AFTER enabling: `notify_waiters` does not buffer a permit,
        // so a death between the check above and `enable()` would otherwise
        // be lost and this wait would park forever.
        if self.server_down.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(Error::Disconnection);
        }
        tokio::select! {
            result = self.receiver.recv_async() => {
                if let Ok(mut msg) = result {
                    msg.set_input_name(self.input_name.clone());
                    Ok((Arc::new(msg), Arc::new(NoopAck)))
                } else {
                    // Only reachable once every sender is gone.
                    Err(Error::Disconnection)
                }
            }
            _ = &mut down => {
                // The listener task ended (error or abort).
                Err(Error::Disconnection)
            }
        }
    }

    async fn close(&self) -> Result<(), Error> {
        let mut server_handle_guard = self.server_handle.lock().await;
        if let Some(handle) = server_handle_guard.take() {
            handle.abort();
            // Wait until the aborted task is dropped: its death guard then
            // has already published the termination, so a reconnect cannot
            // clear the marker and be flipped back to "down" by the stale
            // guard afterwards.
            let _ = handle.await;
        }

        self.connected.store(false, Ordering::SeqCst);
        Ok(())
    }
}

pub(crate) struct HttpInputBuilder;
impl InputBuilder for HttpInputBuilder {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        reject_removed_client_keys(config)?;
        let config: HttpInputConfig = parse_config(config, "Http input")?;
        Ok(Arc::new(HttpInput::new(name, config, codec)?))
    }
}

/// Keys of the polling client mode the HTTP input no longer has. serde drops
/// unknown keys, so a config still carrying them would run as a server while
/// looking like a poller — fail loudly instead (spec:
/// component-config-honesty).
const REMOVED_CLIENT_KEYS: &[&str] = &["method", "interval"];

fn reject_removed_client_keys(config: &Option<serde_json::Value>) -> Result<(), Error> {
    for key in REMOVED_CLIENT_KEYS {
        if config
            .as_ref()
            .is_some_and(|config| config.get(key).is_some())
        {
            return Err(Error::Config(format!(
                "http input: `{key}` is not supported: the HTTP input only runs as a server that \
                 accepts POST requests on `path` (the polling client mode no longer exists). \
                 Remove `{key}` from the configuration."
            )));
        }
    }
    Ok(())
}

pub fn init() -> Result<(), Error> {
    register_input_builder("http", Arc::new(HttpInputBuilder))?;
    register_input_metadata(ComponentMetadata::with_schema(
        "http",
        "Receives data via HTTP: runs a server that accepts POST requests on `address` + `path` and forwards each request body into the stream.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "address": {"type": "string", "description": "Address to listen on, e.g. `0.0.0.0:8080`."},
                "path": {"type": "string", "description": "URL path that receives messages, e.g. `/data`."},
                "cors_enabled": {"type": "boolean", "default": false, "description": "Enable CORS for the server."},
                "auth": {"type": "object", "description": "Authentication configuration."}
            },
            "required": ["address", "path"]
        }),
    ).with_example(serde_json::json!({
        "address": "0.0.0.0:8080",
        "path": "/ingest",
        "cors_enabled": true
    })))
}

async fn validate_auth(headers: &HeaderMap, auth_config: &AuthType) -> bool {
    let Some(auth_header) = headers.get(header::AUTHORIZATION) else {
        return false;
    };

    match auth_config {
        AuthType::Basic { username, password } => {
            let Ok(auth_str) = auth_header.to_str() else {
                return false;
            };

            if !auth_str.starts_with("Basic ") {
                return false;
            }

            let credentials = auth_str.trim_start_matches("Basic ");
            let Ok(decoded) = base64::engine::general_purpose::STANDARD.decode(credentials) else {
                return false;
            };

            if let Ok(auth_string) = String::from_utf8(decoded) {
                let parts: Vec<&str> = auth_string.splitn(2, ':').collect();
                if parts.len() != 2 {
                    return false;
                }

                // 使用常量时间比较来防止时序攻击
                let user_bytes = parts[0].as_bytes();
                let pass_bytes = parts[1].as_bytes();
                let username_bytes = username.as_bytes();
                let password_bytes = password.as_bytes();

                let user_valid = user_bytes.ct_eq(username_bytes).into();
                let pass_valid = pass_bytes.ct_eq(password_bytes).into();

                return user_valid && pass_valid;
            }

            false
        }
        AuthType::Bearer { token } => {
            if let Ok(auth_str) = auth_header.to_str() {
                if auth_str.starts_with("Bearer ") {
                    let received_token = auth_str.trim_start_matches("Bearer ");
                    // 使用常量时间比较来防止时序攻击
                    let received_bytes = received_token.as_bytes();
                    let token_bytes = token.as_bytes();
                    return received_bytes.ct_eq(token_bytes).into();
                }
            }
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::Router;
    use serde_json::json;
    use tower::util::ServiceExt;
    // for `oneshot` method

    /// The polling client mode no longer exists: a config still carrying its
    /// keys must fail loudly instead of silently running as a server (spec:
    /// component-config-honesty).
    #[test]
    fn removed_client_mode_keys_fail_the_build() {
        let resource = Resource {
            temporary: Default::default(),
            input_names: std::cell::RefCell::new(Default::default()),
        };
        for key in REMOVED_CLIENT_KEYS {
            let key = *key;
            let config = json!({"address": "127.0.0.1:0", "path": "/data", key: "x"});
            let error = HttpInputBuilder
                .build(None, &Some(config), None, &resource)
                .err()
                .expect("a removed key must fail the build");
            let message = error.to_string();
            assert!(
                message.contains(&format!("`{key}` is not supported")),
                "error names the removed key: {message}"
            );
        }
        let valid = json!({"address": "127.0.0.1:0", "path": "/data"});
        assert!(
            HttpInputBuilder
                .build(None, &Some(valid), None, &resource)
                .is_ok(),
            "a config without the removed keys builds"
        );
    }

    /// Spec "端口占用使 connect 失败": a port conflict must fail `connect()`
    /// itself — pre-fix, the bind panicked inside a detached listener task
    /// and connect still reported success, leaving the input silently
    /// "connected" with no server behind it.
    #[test]
    fn invalid_listener_config_is_rejected_during_build() {
        let builder = HttpInputBuilder;
        let resource = Resource {
            temporary: Default::default(),
            input_names: Default::default(),
        };
        for (address, path) in [
            ("not-an-address", "/data"),
            ("127.0.0.1:0", ""),
            ("127.0.0.1:0", "data"),
            ("127.0.0.1:0", "/:id"),
            ("127.0.0.1:0", "/{bad"),
        ] {
            let config = serde_json::json!({"address": address, "path": path});
            assert!(matches!(
                builder.build(None, &Some(config), None, &resource),
                Err(Error::Config(_))
            ));
        }
    }

    #[tokio::test]
    async fn valid_route_patterns_still_bind() {
        for path in ["/data/{id}", "/data/{*rest}"] {
            let config = parse_config(
                &Some(serde_json::json!({"address": "127.0.0.1:0", "path": path})),
                "HTTP input test",
            )
            .unwrap();
            let input = HttpInput::new(None, config, None).unwrap();
            input.connect().await.unwrap();
            input.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn port_conflict_fails_connect_instead_of_silent_panic() {
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = occupied.local_addr().unwrap();

        let config = HttpInputConfig {
            address: addr.to_string(),
            path: "/test".to_string(),
            cors_enabled: Some(false),
            auth: None,
        };
        let input = HttpInput::new(None, config, None).unwrap();

        let error = input
            .connect()
            .await
            .expect_err("bind conflict must fail connect");
        let message = error.to_string();
        assert!(
            message.contains("bind"),
            "error names the bind failure: {message}"
        );

        // The input must not be marked connected: read refuses instead of
        // blocking forever on a queue no server will ever feed.
        assert!(
            input.read().await.is_err(),
            "read must refuse on an unconnected input"
        );
    }

    #[tokio::test]
    async fn test_handle_request_ok() {
        let config = HttpInputConfig {
            address: "127.0.0.1:3000".to_string(),
            path: "/test".to_string(),
            cors_enabled: Some(false),
            auth: None,
        };
        let input = HttpInput::new(None, config, None).unwrap();
        let app_state = Arc::new(AppStateInner {
            sender: input.sender.as_ref().clone(),
            auth: input.auth.clone(),
            codec: None,
        });

        let app = Router::new()
            .route("/test", axum::routing::post(HttpInput::handle_request))
            .with_state(app_state);

        let request = Request::builder()
            .method("POST")
            .uri("/test")
            .header("content-type", "application/json")
            .body(Body::from(json!({"key": "value"}).to_string()))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_handle_request_unauthorized() {
        let config = HttpInputConfig {
            address: "127.0.0.1:3000".to_string(),
            path: "/test".to_string(),
            cors_enabled: Some(false),
            auth: Some(AuthType::Basic {
                username: "user".to_string(),
                password: "pass".to_string(),
            }),
        };
        let input = HttpInput::new(None, config, None).unwrap();
        let app_state = Arc::new(AppStateInner {
            sender: input.sender.as_ref().clone(),
            auth: input.auth.clone(),
            codec: None,
        });

        let app = Router::new()
            .route("/test", axum::routing::post(HttpInput::handle_request))
            .with_state(app_state);

        let request = Request::builder()
            .method("POST")
            .uri("/test")
            .header("content-type", "application/json")
            .body(Body::from(json!({"key": "value"}).to_string()))
            .unwrap();

        let response = app.oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn test_constant_time_comparison() {
        use std::time::Instant;

        // 测试Basic认证的常量时间比较
        let auth = AuthType::Basic {
            username: "admin".to_string(),
            password: "password123".to_string(),
        };

        let credentials = base64::engine::general_purpose::STANDARD.encode("admin:password123");
        let auth_header_valid = HeaderMap::from_iter([(
            header::AUTHORIZATION,
            format!("Basic {}", credentials).parse().unwrap(),
        )]);

        let credentials_wrong = base64::engine::general_purpose::STANDARD.encode("admin:wrongpass");
        let auth_header_wrong = HeaderMap::from_iter([(
            header::AUTHORIZATION,
            format!("Basic {}", credentials_wrong).parse().unwrap(),
        )]);

        // 常量时间断言采用多次采样取中位数：单次采样包含调度与首次
        // 初始化噪声，在负载高的 CI 上 10ms 阈值会偶发误报。
        let sample_once = |header: HeaderMap| {
            let auth = &auth;
            async move {
                let start = Instant::now();
                let _ = validate_auth(&header, auth).await;
                start.elapsed()
            }
        };
        let mut valid_samples = Vec::new();
        let mut wrong_samples = Vec::new();
        for _ in 0..21 {
            valid_samples.push(sample_once(auth_header_valid.clone()).await);
            wrong_samples.push(sample_once(auth_header_wrong.clone()).await);
        }
        valid_samples.sort();
        wrong_samples.sort();
        let time_valid = valid_samples[10];
        let time_wrong = wrong_samples[10];

        let result_valid = validate_auth(&auth_header_valid, &auth).await;
        let result_wrong = validate_auth(&auth_header_wrong, &auth).await;
        // 验证结果正确性
        assert!(result_valid, "Valid credentials should pass");
        assert!(!result_wrong, "Wrong credentials should fail");

        // 验证时间差异在合理范围内（中位数差异 < 10ms）
        let time_diff = time_valid.abs_diff(time_wrong);
        assert!(
            time_diff.as_millis() < 10,
            "Time difference too large: {:?}",
            time_diff
        );

        // 测试Bearer认证的常量时间比较
        let bearer_auth = AuthType::Bearer {
            token: "secret_token_123".to_string(),
        };

        let auth_header_bearer_valid = HeaderMap::from_iter([(
            header::AUTHORIZATION,
            "Bearer secret_token_123".parse().unwrap(),
        )]);

        let auth_header_bearer_wrong = HeaderMap::from_iter([(
            header::AUTHORIZATION,
            "Bearer wrong_token_456".parse().unwrap(),
        )]);

        let result_bearer_valid = validate_auth(&auth_header_bearer_valid, &bearer_auth).await;
        let result_bearer_wrong = validate_auth(&auth_header_bearer_wrong, &bearer_auth).await;

        let sample_once_bearer = |header: HeaderMap| {
            let auth = &bearer_auth;
            async move {
                let start = Instant::now();
                let _ = validate_auth(&header, auth).await;
                start.elapsed()
            }
        };
        let mut bearer_valid_samples = Vec::new();
        let mut bearer_wrong_samples = Vec::new();
        for _ in 0..21 {
            bearer_valid_samples.push(sample_once_bearer(auth_header_bearer_valid.clone()).await);
            bearer_wrong_samples.push(sample_once_bearer(auth_header_bearer_wrong.clone()).await);
        }
        bearer_valid_samples.sort();
        bearer_wrong_samples.sort();
        let time_bearer_valid = bearer_valid_samples[10];
        let time_bearer_wrong = bearer_wrong_samples[10];

        // 验证结果正确性
        assert!(result_bearer_valid, "Valid bearer token should pass");
        assert!(!result_bearer_wrong, "Wrong bearer token should fail");

        // 验证时间差异在合理范围内（中位数差异 < 10ms）
        let time_diff = time_bearer_valid.abs_diff(time_bearer_wrong);
        assert!(
            time_diff.as_millis() < 10,
            "Bearer time difference too large: {:?}",
            time_diff
        );
    }
    /// Spec "合规实现零误报" (control case): the HTTP input already decodes in
    /// its request-handler task, so the same engine-shaped cancellation
    /// probe must deliver the message exactly once — proving the harness
    /// does not flag compliant inputs.
    #[tokio::test]
    async fn read_survives_cancellation_during_codec_decode() {
        use crate::input::codec_helper::contract::{
            cancel_pending_read_then_expect_delivery, gate,
        };
        use arkflow_core::input::Input;

        // Reserve then release an ephemeral port for the input's listener.
        let probe_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe_listener.local_addr().unwrap();
        drop(probe_listener);

        let (codec, gate_handle) = gate();
        let config = HttpInputConfig {
            address: addr.to_string(),
            path: "/ingest".to_string(),
            cors_enabled: Some(false),
            auth: None,
        };
        let input = HttpInput::new(None, config, Some(codec)).unwrap();
        input.connect().await.unwrap();

        // One POST whose body decodes inside the (gated) handler task.
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
            // The handler extracts an axum Json body, so the payload must
            // be valid JSON before the codec sees it.
            let body = br#"{"v":1}"#;
            let head = format!(
                "POST /ingest HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(body).await.unwrap();
            // Hold the connection open until the handler answers — closing
            // the write half immediately races axum's body read.
            let mut response = Vec::new();
            let _ = stream.read_to_end(&mut response).await;
        });

        let input: std::sync::Arc<dyn Input> = std::sync::Arc::new(input);
        let (batch, _ack) = cancel_pending_read_then_expect_delivery(input, &gate_handle)
            .await
            .expect("compliant http input must deliver through a cancelled read");
        assert_eq!(batch.len(), 1);
    }
}
