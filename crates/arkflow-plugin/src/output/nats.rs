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

//! NATS output component
//!
//! Send data to a NATS subject

use crate::expr::Expr;
use arkflow_core::component::{register_output_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::{
    codec::Codec,
    output::{register_output_builder, Output, OutputBuilder},
    Error, MessageBatchRef, Resource,
};
use async_nats::jetstream::Context;
use async_nats::{Client, ConnectOptions};
use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::error;

/// Shared deadline for enqueueing a whole JetStream batch and awaiting its
/// server acks (mirrors the Pulsar receipt window): one bounded window for
/// both phases so a single write cannot consume twice the budget.
const WRITE_RECEIPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

// Smaller than the client's default shared ack budget. Bound *this write* too:
// other writers may be consuming permits from the same JetStream context.
const JETSTREAM_ACK_WINDOW: usize = 64;

type JetStreamAck = futures::future::BoxFuture<'static, Result<(), Error>>;
type JetStreamAdmission = futures::future::BoxFuture<'static, Result<JetStreamAck, Error>>;

/// Give both phases concrete, Send future types at the Output trait boundary.
/// The nested async blocks cannot escape as compiler-inferred stream types.
fn admit_jetstream_row(
    jetstream: Arc<Context>,
    row: Result<(String, Vec<u8>), Error>,
) -> JetStreamAdmission {
    Box::pin(async move {
        let (subject, payload) = row?;
        let ack = jetstream
            .publish(subject.clone(), payload.into())
            .await
            .map_err(|e| jetstream_ack_error(&subject, &e))?;
        let receipt: JetStreamAck = Box::pin(async move {
            ack.await
                .map(|_| ())
                .map_err(|e| jetstream_ack_error(&subject, &e))
        });
        Ok(receipt)
    })
}

/// Admissions arrive in row order. Poll receipts even while the next admission
/// is waiting for a permit, then drain the last window before reporting success.
async fn wait_for_jetstream_batch<A>(
    admissions: impl futures::Stream<Item = Result<A, Error>>,
) -> Result<(), Error>
where
    A: std::future::Future<Output = Result<(), Error>>,
{
    let writes = admissions
        .try_buffer_unordered(JETSTREAM_ACK_WINDOW)
        .try_for_each(|()| futures::future::ready(Ok(())));
    tokio::time::timeout(WRITE_RECEIPT_TIMEOUT, writes)
        .await
        .map_err(|_| {
            error!("JetStream batch exceeded {WRITE_RECEIPT_TIMEOUT:?} during enqueue or ack");
            Error::Disconnection
        })?
}

/// NATS output configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
struct NatsOutputConfig {
    /// NATS server URL
    url: String,
    /// NATS mode
    mode: Mode,
    /// Authentication credentials (optional)
    auth: Option<NatsAuth>,
    /// Value field to use for message payload
    value_field: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Mode {
    /// Regular NATS mode
    Regular {
        /// NATS subject to publish to
        subject: Expr<String>,
    },
    /// JetStream mode
    JetStream {
        /// NATS subject to publish to
        subject: Expr<String>,
    },
}

/// NATS authentication configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
struct NatsAuth {
    /// Username (optional)
    pub username: Option<String>,
    /// Password (optional)
    pub password: Option<String>,
    /// Token (optional)
    pub token: Option<String>,
}

/// NATS output component
struct NatsOutput {
    config: NatsOutputConfig,
    client: Arc<RwLock<Option<Client>>>,
    js_stream: Arc<RwLock<Option<Context>>>,
    codec: Option<Arc<dyn Codec>>,
}

impl NatsOutput {
    /// Create a new NATS output component
    fn new(config: NatsOutputConfig, codec: Option<Arc<dyn Codec>>) -> Result<Self, Error> {
        Ok(Self {
            config,
            client: Arc::new(RwLock::new(None)),
            js_stream: Arc::new(RwLock::new(None)),
            codec,
        })
    }
}

/// Per-row destination alignment guard: a per-row subject vector shorter
/// than the payload list would silently drop the unmatched payloads (the
/// MQTT sibling's failure mode — payload.rs:15-21 forbids it). Scalar
/// subjects apply to every row and never misalign.
fn check_subject_alignment(
    subject: &crate::expr::EvaluateResult<String>,
    payload_count: usize,
) -> Result<(), Error> {
    match subject {
        crate::expr::EvaluateResult::Scalar(_) => Ok(()),
        crate::expr::EvaluateResult::Vec(subjects) if subjects.len() >= payload_count => Ok(()),
        crate::expr::EvaluateResult::Vec(subjects) => Err(Error::Process(format!(
            "nats output: per-row subject count ({}) is fewer than the payload count ({}); \
             publishing would silently drop the unmatched rows",
            subjects.len(),
            payload_count
        ))),
    }
}

#[async_trait]
impl Output for NatsOutput {
    async fn connect(&self) -> Result<(), Error> {
        // Configure connection options
        let mut options = ConnectOptions::new();

        // Apply authentication if provided
        if let Some(auth) = &self.config.auth {
            if let (Some(username), Some(password)) = (&auth.username, &auth.password) {
                options = options.user_and_password(username.clone(), password.clone());
            } else if let Some(token) = &auth.token {
                options = options.token(token.clone());
            }
        }

        // Connect to NATS server
        let client = options
            .connect(&self.config.url)
            .await
            .map_err(|e| Error::Connection(format!("Failed to connect to NATS server: {}", e)))?;

        // Store client
        let mut client_guard = self.client.write().await;
        *client_guard = Some(client.clone());

        // Setup JetStream if configured
        match &self.config.mode {
            Mode::Regular { .. } => {}
            Mode::JetStream { .. } => {
                let jetstream = async_nats::jetstream::new(client);
                // Store stream reference
                let mut stream_guard = self.js_stream.write().await;
                *stream_guard = Some(jetstream);
            }
        };

        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        // Check client connection
        let client_guard = self.client.read().await;
        let client = client_guard
            .as_ref()
            .ok_or_else(|| Error::Connection("NATS client not connected".to_string()))?;

        // Payload selection: an explicit `value_field` takes the named
        // column's value per row, otherwise the codec encoding applies.
        let owned_payloads: Vec<Vec<u8>> = if let Some(field) = &self.config.value_field {
            crate::output::payload::field_payloads("nats", &msg, field)?
        } else {
            crate::output::codec_helper::apply_codec_encode(&msg, &self.codec)
                .await?
                .into_iter()
                .map(|p| p.to_vec())
                .collect()
        };
        // Row-count validation BEFORE any early return: the default binary
        // encoding drops NULL rows, so an all-NULL batch arrives with zero
        // payloads for a non-zero row count. The previous `is_empty`
        // early-return marked such a batch delivered while publishing
        // nothing — full-NULL batches were silently dropped (partial-NULL
        // ones already failed the guard). A genuinely empty batch (0 rows)
        // passes the guard and correctly publishes nothing.
        crate::output::codec_helper::ensure_row_aligned(&owned_payloads, msg.num_rows(), "nats")?;
        if owned_payloads.is_empty() {
            return Ok(());
        }
        // Get subject
        let subject = match &self.config.mode {
            Mode::Regular { subject } | Mode::JetStream { subject } => {
                subject.evaluate_expr(&msg).await?
            }
        };

        // Per-row destination alignment: a shorter per-row subject vector
        // would silently drop the unmatched payloads (the MQTT sibling's
        // failure mode). Fail loudly before the first publish instead.
        check_subject_alignment(&subject, owned_payloads.len())?;

        // JetStream publishes require a server ack each. Clone the context
        // out of the guard so the slow ack waits below never hold the
        // `connect`/`close` write lock; a missing context fails loudly
        // instead of silently skipping every publish.
        let jetstream = if matches!(self.config.mode, Mode::JetStream { .. }) {
            Some(
                self.js_stream
                    .read()
                    .await
                    .as_ref()
                    .cloned()
                    .ok_or_else(|| {
                        Error::Connection("JetStream context not connected".to_string())
                    })?,
            )
        } else {
            None
        };
        let rows = owned_payloads.into_iter().enumerate().map(move |(i, payload)| {
            subject.get(i).cloned().map(|s| (s, payload)).ok_or_else(|| {
                Error::Process(format!(
                    "nats output: per-row subject {i} is missing (subject vector shorter than payload count)"
                ))
            })
        });
        if let Some(jetstream) = jetstream {
            let jetstream = Arc::new(jetstream);
            // .then admits rows in order. Each returned future waits for the
            // server ack, not just the local enqueue. Dropping it is not success.
            let admissions = futures::stream::iter(rows)
                .then(move |row| admit_jetstream_row(Arc::clone(&jetstream), row))
                .boxed();
            return wait_for_jetstream_batch(admissions).await;
        }

        for row in rows {
            let (subject, payload) = row?;
            if let Err(e) = client.publish(subject, payload.into()).await {
                // Only a send/transport failure is reconnect-worthy.
                return Err(match e.kind() {
                    async_nats::client::PublishErrorKind::Send => {
                        error!("Failed to publish message to NATS: {}", e);
                        Error::Disconnection
                    }
                    kind => {
                        error!("NATS publish rejected: {kind}: {e}");
                        Error::Process(format!("nats publish rejected: {kind}"))
                    }
                });
            }
        }

        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        // Take the locks in the SAME ORDER as `connect` (client, then
        // js_stream): this close took js_stream first and held both while a
        // reconnect's connect held client and waited for js_stream — a
        // classic ABBA deadlock on overlapping public calls.
        let mut client_guard = self.client.write().await;
        let mut js_stream_guard = self.js_stream.write().await;
        *js_stream_guard = None;

        // Close NATS client — a flush failure at close is a real delivery
        // loss signal, not a log line: propagate it like the other outputs.
        if let Some(client) = client_guard.take() {
            // Client will be dropped automatically
            client
                .flush()
                .await
                .map_err(|e| Error::Connection(format!("Failed to flush NATS client: {}", e)))?;
        }

        Ok(())
    }
}

struct NatsOutputBuilder;

impl OutputBuilder for NatsOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        let config: NatsOutputConfig = parse_config(config, "NatsOutput input")?;
        Ok(Arc::new(NatsOutput::new(config, codec)?))
    }
}

pub fn init() -> Result<(), Error> {
    register_output_builder("nats", Arc::new(NatsOutputBuilder))?;
    register_output_metadata(ComponentMetadata::with_schema(
        "nats",
        "Publishes to NATS, either to a regular subject or a JetStream stream.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "url": {"type": "string", "description": "NATS server URL."},
                "mode": {
                    "type": "object",
                    "description": "Select regular or JetStream publishing.",
                    "oneOf": [
                        {"properties": {"type": {"const": "regular"}, "subject": {"oneOf": [{"type": "object", "properties": {"type": {"const": "value"}, "value": {"type": "string"}}, "required": ["type", "value"], "additionalProperties": false}, {"type": "object", "properties": {"type": {"const": "expr"}, "expr": {"type": "string"}}, "required": ["type", "expr"], "additionalProperties": false}]}}, "required": ["type", "subject"]},
                        {"properties": {"type": {"const": "jet_stream"}, "subject": {"oneOf": [{"type": "object", "properties": {"type": {"const": "value"}, "value": {"type": "string"}}, "required": ["type", "value"], "additionalProperties": false}, {"type": "object", "properties": {"type": {"const": "expr"}, "expr": {"type": "string"}}, "required": ["type", "expr"], "additionalProperties": false}]}}, "required": ["type", "subject"]}
                    ]
                },
                "auth": {"type": "object", "description": "NATS authentication configuration."},
                "value_field": {"type": "string", "description": "Record field used as the payload."}
            },
            "required": ["url", "mode"]
        }),
    ).with_example(serde_json::json!({
        "url": "nats://localhost:4222",
        "mode": {"type": "regular", "subject": {"type": "value", "value": "events"}}
    })))
}

/// Map a JetStream server-ack failure onto the kernel error contract
/// (`connector-recovery-contract`): deterministic rejections (no stream,
/// dedup mismatches, payload limits) cannot be fixed by reconnecting —
/// fail the write as [`Error::Process`]; transient kinds (ack timed out,
/// transport broken, max-ack-pending pressure) are reconnect-worthy and
/// map to [`Error::Disconnection`].
fn jetstream_ack_error(subject: &str, e: &async_nats::jetstream::context::PublishError) -> Error {
    use async_nats::jetstream::{context::PublishErrorKind, Error as ServerError, ErrorCode};
    let reconnect_worthy = match e.kind() {
        PublishErrorKind::TimedOut
        | PublishErrorKind::BrokenPipe
        | PublishErrorKind::MaxAckPending => true,
        // async-nats reports most JetStream server errors as Other. Match the
        // typed error code, not the generic status or display text: only the
        // documented temporary outage must bypass deterministic DLQ/drop.
        PublishErrorKind::Other => std::error::Error::source(e)
            .and_then(|source| source.downcast_ref::<ServerError>())
            .is_some_and(|source| source.error_code() == ErrorCode::CLUSTER_NOT_AVAILABLE),
        _ => false,
    };
    if reconnect_worthy {
        error!("JetStream publish to {subject} failed transiently: {e}");
        return Error::Disconnection;
    }
    error!("JetStream publish to {subject} rejected: {e}");
    Error::Process(format!("nats jetstream publish rejected: {}", e.kind()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    fn create_test_resource() -> Resource {
        Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Default::default()),
        }
    }

    #[test]
    fn test_nats_output_config_regular_mode() {
        let config_json = serde_json::json!({
            "url": "nats://localhost:4222",
            "mode": {
                "type": "regular",
                "subject": {
                    "type": "expr",
                    "expr": "test.subject"
                }
            },
            "auth": null,
            "value_field": null
        });

        let config: NatsOutputConfig = serde_json::from_value(config_json).unwrap();
        assert_eq!(config.url, "nats://localhost:4222");
        assert!(config.auth.is_none());
        assert!(config.value_field.is_none());
        match config.mode {
            Mode::Regular { subject } => match subject {
                crate::expr::Expr::Expr { expr } => assert_eq!(expr, "test.subject"),
                _ => panic!("Expected Expr type"),
            },
            _ => panic!("Expected Regular mode"),
        }
    }

    #[test]
    fn test_nats_output_config_jetstream_mode() {
        let config_json = serde_json::json!({
            "url": "nats://localhost:4222",
            "mode": {
                "type": "jet_stream",
                "subject": {
                    "type": "value",
                    "value": "my.subject"
                }
            }
        });

        let config: NatsOutputConfig = serde_json::from_value(config_json).unwrap();
        assert_eq!(config.url, "nats://localhost:4222");
        match config.mode {
            Mode::JetStream { subject } => match subject {
                crate::expr::Expr::Value { value } => assert_eq!(value, "my.subject"),
                _ => panic!("Expected Value type"),
            },
            _ => panic!("Expected JetStream mode"),
        }
    }

    #[test]
    fn test_nats_output_config_with_auth() {
        let config_json = serde_json::json!({
            "url": "nats://localhost:4222",
            "mode": {
                "type": "regular",
                "subject": {
                    "type": "value",
                    "value": "test"
                }
            },
            "auth": {
                "username": "user",
                "password": "pass",
                "token": null
            },
            "value_field": "data"
        });

        let config: NatsOutputConfig = serde_json::from_value(config_json).unwrap();
        assert!(config.auth.is_some());
        let auth = config.auth.unwrap();
        assert_eq!(auth.username, Some("user".to_string()));
        assert_eq!(auth.password, Some("pass".to_string()));
        assert!(auth.token.is_none());
        assert_eq!(config.value_field, Some("data".to_string()));
    }

    #[test]
    fn test_nats_output_builder_without_config() {
        let builder = NatsOutputBuilder;
        let result = builder.build(None, &None, None, &create_test_resource());
        assert!(result.is_err());
        assert!(matches!(result, Err(Error::Config(_))));
    }

    #[test]
    fn test_nats_output_new() {
        let config = NatsOutputConfig {
            url: "nats://localhost:4222".to_string(),
            mode: Mode::Regular {
                subject: crate::expr::Expr::Value {
                    value: "test".to_string(),
                },
            },
            auth: None,
            value_field: None,
        };

        let output = NatsOutput::new(config, None);
        assert!(output.is_ok());
    }

    /// Spec: connector-recovery-contract — 输出连接器按行目的地错位 SHALL
    /// 失败而不静默丢行。A per-row subject vector shorter than the payload
    /// count fails with both counts named.
    #[test]
    fn subject_alignment_rejects_a_short_per_row_vector() {
        let subjects = crate::expr::EvaluateResult::Vec(vec!["a".to_string(), "b".to_string()]);
        let error = check_subject_alignment(&subjects, 3).unwrap_err();
        let message = format!("{error}");
        assert!(message.contains("subject count (2)"), "{message}");
        assert!(message.contains("payload count (3)"), "{message}");
        assert!(message.contains("silently drop"), "{message}");
    }

    /// Aligned per-row vectors and scalar subjects pass the guard.
    #[test]
    fn subject_alignment_accepts_aligned_vectors_and_scalars() {
        let subjects = crate::expr::EvaluateResult::Vec(vec!["a".to_string(), "b".to_string()]);
        check_subject_alignment(&subjects, 2).expect("aligned vector passes");
        check_subject_alignment(&subjects, 1).expect("longer vector passes");
        let scalar = crate::expr::EvaluateResult::Scalar("t".to_string());
        check_subject_alignment(&scalar, 7).expect("scalar applies to every row");
    }

    #[tokio::test(start_paused = true)]
    async fn jetstream_drains_acks_while_admitting_a_batch_larger_than_its_window() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        // Model the SDK permit owned by a PublishAckFuture. A shared context
        // can have fewer free permits than the per-write window.
        let capacity = JETSTREAM_ACK_WINDOW / 2;
        let permits = Arc::new(tokio::sync::Semaphore::new(capacity));
        let acked = AtomicUsize::new(0);
        let count = 5001;
        let admissions = futures::stream::iter(0..count).then(|_| {
            let permits = Arc::clone(&permits);
            let acked = &acked;
            async move {
                let permit = permits.acquire_owned().await.unwrap();
                Ok(async move {
                    tokio::task::yield_now().await;
                    drop(permit);
                    acked.fetch_add(1, Ordering::Relaxed);
                    Ok(())
                })
            }
        });
        wait_for_jetstream_batch(admissions).await.unwrap();
        assert_eq!(acked.load(Ordering::Relaxed), count);
        assert_eq!(permits.available_permits(), capacity);
    }

    #[tokio::test(start_paused = true)]
    async fn jetstream_uses_one_deadline_for_admission_and_ack() {
        // Both phases would pass separately; together they exceed the budget.
        let admissions = futures::stream::once(async {
            tokio::time::sleep(WRITE_RECEIPT_TIMEOUT * 2 / 3).await;
            Ok(async {
                tokio::time::sleep(WRITE_RECEIPT_TIMEOUT * 2 / 3).await;
                Ok(())
            })
        });
        let start = tokio::time::Instant::now();
        assert!(matches!(
            wait_for_jetstream_batch(admissions).await,
            Err(Error::Disconnection)
        ));
        assert_eq!(start.elapsed(), WRITE_RECEIPT_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn jetstream_bounds_stalled_admission() {
        let admissions =
            futures::stream::pending::<Result<futures::future::Ready<Result<(), Error>>, Error>>();
        assert!(matches!(
            wait_for_jetstream_batch(admissions).await,
            Err(Error::Disconnection)
        ));
    }

    #[tokio::test]
    async fn jetstream_propagates_a_rejection_after_enqueue() {
        let admissions = futures::stream::iter([Ok(futures::future::ready(Err(Error::Process(
            "no stream found for given subject".to_string(),
        ))))]);
        assert!(matches!(
            wait_for_jetstream_batch(admissions).await,
            Err(Error::Process(_))
        ));
    }

    /// JetStream server-ack classification: deterministic rejections fail
    /// the write as `Process` (reconnecting cannot fix them); transient
    /// kinds are `Disconnection` so the kernel retries on a fresh
    /// connection (connector-recovery-contract).
    #[test]
    fn jetstream_ack_errors_classify_by_recovery_contract() {
        use async_nats::jetstream::context::{PublishError, PublishErrorKind};
        let transient = [
            PublishErrorKind::TimedOut,
            PublishErrorKind::BrokenPipe,
            PublishErrorKind::MaxAckPending,
        ];
        for kind in transient {
            let e = PublishError::new(kind);
            assert!(
                matches!(jetstream_ack_error("s", &e), Error::Disconnection),
                "{kind:?} must be reconnect-worthy"
            );
        }
        let deterministic = [
            PublishErrorKind::StreamNotFound,
            PublishErrorKind::WrongLastMessageId,
            PublishErrorKind::WrongLastSequence,
            PublishErrorKind::MaxPayloadExceeded,
            PublishErrorKind::Other,
        ];
        for kind in deterministic {
            let e = PublishError::new(kind);
            match jetstream_ack_error("s", &e) {
                Error::Process(message) => {
                    assert!(
                        message.contains("rejected"),
                        "{kind:?} must surface as a deterministic process error"
                    );
                }
                other => panic!("{kind:?} classified as {other:?}, expected Process"),
            }
        }
    }

    #[test]
    fn jetstream_other_preserves_typed_server_error_classification() {
        use async_nats::jetstream::{
            context::{PublishError, PublishErrorKind},
            response::Response,
            ErrorCode,
        };
        // This is the same typed server error retained by PublishAckFuture
        // when decoding a rejected publish. A 503 alone or matching text
        // is insufficient to classify an unknown error as transient.
        for (code, transient) in [
            (ErrorCode::CLUSTER_NOT_AVAILABLE, true),
            (ErrorCode::STREAM_MESSAGE_EXCEEDS_MAXIMUM, false),
            (ErrorCode(99999), false),
        ] {
            let response: Response<serde_json::Value> = serde_json::from_value(serde_json::json!({
                "error": {"code": 503, "err_code": code, "description": "JetStream unavailable"}
            }))
            .unwrap();
            let Response::Err { error } = response else {
                panic!("expected a JetStream server error");
            };
            let publish_error = PublishError::with_source(PublishErrorKind::Other, error);
            let classified = jetstream_ack_error("s", &publish_error);
            if transient {
                assert!(matches!(classified, Error::Disconnection));
            } else {
                assert!(matches!(classified, Error::Process(_)));
            }
        }
        let other_source = PublishError::with_source(
            PublishErrorKind::Other,
            std::io::Error::other("JetStream system temporarily unavailable"),
        );
        assert!(matches!(
            jetstream_ack_error("s", &other_source),
            Error::Process(_)
        ));
    }

    /// An all-NULL batch: the default binary encoding drops every row
    /// (each `__value__` cell is NULL), producing ZERO payloads for a
    /// non-zero row count. `write` must fail the batch through the
    /// alignment guard — the pre-fix `is_empty` early-return returned Ok
    /// and marked the whole batch delivered while publishing nothing.
    #[tokio::test]
    async fn all_null_batch_fails_the_alignment_guard_instead_of_succeeding() {
        use arkflow_core::MessageBatch;
        use datafusion::arrow::array::BinaryArray;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::record_batch::RecordBatch;
        use std::sync::Arc as StdArc;

        let schema = StdArc::new(Schema::new(vec![Field::new(
            arkflow_core::DEFAULT_BINARY_VALUE_FIELD,
            DataType::Binary,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![StdArc::new(BinaryArray::from(vec![
                None::<&[u8]>,
                None::<&[u8]>,
                None::<&[u8]>,
            ]))],
        )
        .unwrap();
        let msg: MessageBatchRef = StdArc::new(MessageBatch::new_arrow(batch));
        let codec: Option<Arc<dyn Codec>> = None;
        let payloads = crate::output::codec_helper::apply_codec_encode(&msg, &codec)
            .await
            .unwrap();
        assert!(payloads.is_empty(), "all-NULL rows encode to nothing");
        let error =
            crate::output::codec_helper::ensure_row_aligned(&payloads, msg.num_rows(), "nats")
                .expect_err("a non-empty all-NULL batch must fail, not publish nothing");
        assert!(matches!(error, Error::Process(_)));
        // A genuinely empty batch (0 rows) is the only silent no-op.
        crate::output::codec_helper::ensure_row_aligned(&payloads, 0, "nats")
            .expect("a 0-row batch legitimately publishes nothing");
    }
}
