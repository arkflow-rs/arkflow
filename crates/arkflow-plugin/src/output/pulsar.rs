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

//! Pulsar output component
//!
//! Send data to a Pulsar topic

use crate::expr::Expr;
use crate::pulsar::{
    PulsarAuth, PulsarClient, PulsarClientUtils, PulsarConfigValidator, PulsarProducer,
};
use arkflow_core::component::{register_output_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::{
    codec::Codec,
    output::{register_output_builder, Output, OutputBuilder},
    Error, MessageBatchRef, Resource,
};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};

/// How long a single broker operation may take in `write` — both the
/// per-topic producer build and the receipt wait. The pulsar client
/// reconnects internally and retries operations without limit, so an
/// unbounded wait would hang `write` forever on broker loss instead of
/// surfacing an error.
const WRITE_RECEIPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Upper bound on cached per-topic producers. The topic expression may mint
/// an unbounded number of distinct values over a long run; each cached
/// producer pins a broker connection, so the cache evicts oldest-first
/// (dropping a producer only closes its connection when no in-flight send
/// still holds it).
const MAX_CACHED_PRODUCERS: usize = 1024;

/// Pulsar output configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PulsarOutputConfig {
    /// Pulsar service URL
    pub service_url: String,
    /// Topic to publish to
    pub topic: Expr<String>,
    /// Authentication (optional)
    pub auth: Option<PulsarAuth>,
    /// TLS configuration (optional)
    #[serde(default)]
    pub tls: Option<crate::pulsar::common::PulsarTlsConfig>,
    /// Value field to use for message payload
    pub value_field: Option<String>,
}

/// Pulsar output component
pub struct PulsarOutput {
    config: PulsarOutputConfig,
    client: Arc<RwLock<Option<PulsarClient>>>,
    /// Producers are topic-bound at build time in pulsar 6.x (a build
    /// without a topic fails with "topic not set"), and the topic is an
    /// expression that can change per batch — so build one producer per
    /// topic on first use and reuse it. Each producer gets its own lock:
    /// the map lock only guards get-or-build, so one stalled topic's
    /// bounded receipt wait cannot block sends to healthy topics.
    producers: Arc<Mutex<HashMap<String, Arc<Mutex<PulsarProducer>>>>>,
    /// Insertion order for the bounded cache (oldest first to evict).
    producer_order: Arc<Mutex<VecDeque<String>>>,
    codec: Option<Arc<dyn Codec>>,
}

impl PulsarOutput {
    /// Create a new Pulsar output component
    fn new(config: PulsarOutputConfig, codec: Option<Arc<dyn Codec>>) -> Result<Self, Error> {
        Ok(Self {
            config,
            client: Arc::new(RwLock::new(None)),
            producers: Arc::new(Mutex::new(HashMap::new())),
            producer_order: Arc::new(Mutex::new(VecDeque::new())),
            codec,
        })
    }

    /// Fetch (or build) the producer for a topic and send one payload,
    /// awaiting the broker receipt before returning.
    async fn producer_for(
        &self,
        client: &PulsarClient,
        topic: &str,
    ) -> Result<Arc<Mutex<PulsarProducer>>, Error> {
        let producer = {
            let mut producers = self.producers.lock().await;
            match producers.get(topic) {
                Some(producer) => Arc::clone(producer),
                None => {
                    // The build (topic lookup + handshake) is bounded too:
                    // pulsar retries operations without limit, so without
                    // this timeout a first write to a lost broker would
                    // hang before the receipt wait even starts.
                    let producer = tokio::time::timeout(
                        WRITE_RECEIPT_TIMEOUT,
                        client
                            .producer()
                            .with_topic(topic)
                            // Blocking admission: a full pending queue waits
                            // for the sender task instead of returning
                            // `SlowDown`, which failed the whole batch while
                            // already-admitted payloads could still reach the
                            // broker (a retry then duplicated them).
                            .with_options(pulsar::producer::ProducerOptions {
                                block_queue_if_full: true,
                                ..Default::default()
                            })
                            .build(),
                    )
                    .await
                    .map_err(|_| {
                        Error::Connection(format!(
                            "Timed out creating Pulsar producer for topic {topic}"
                        ))
                    })?
                    .map_err(|e| {
                        Error::Connection(format!(
                            "Failed to create Pulsar producer for topic {topic}: {e}"
                        ))
                    })?;
                    let producer = Arc::new(Mutex::new(producer));
                    producers.insert(topic.to_string(), Arc::clone(&producer));
                    drop(producers);
                    let mut order = self.producer_order.lock().await;
                    order.push_back(topic.to_string());
                    while order.len() > MAX_CACHED_PRODUCERS {
                        if let Some(oldest) = order.pop_front() {
                            self.producers.lock().await.remove(&oldest);
                        }
                    }
                    producer
                }
            }
        };

        Ok(producer)
    }
}

#[async_trait]
impl Output for PulsarOutput {
    async fn connect(&self) -> Result<(), Error> {
        // Validate configuration before connecting
        PulsarConfigValidator::validate_service_url(&self.config.service_url)?;

        if let Some(ref auth) = self.config.auth {
            PulsarConfigValidator::validate_auth_config(auth)?;
        }

        // Use shared client builder with authentication and optional TLS
        let mut builder =
            PulsarClientUtils::create_client_builder(&self.config.service_url, &self.config.auth)?;
        if let Some(tls) = &self.config.tls {
            if let Some(chain_file) = &tls.certificate_chain_file {
                builder = builder
                    .with_certificate_chain_file(chain_file)
                    .map_err(|e| {
                        Error::Config(format!("pulsar: failed to load certificate chain: {e}"))
                    })?;
            }
            if let Some(enabled) = tls.hostname_verification {
                builder = builder.with_tls_hostname_verification_enabled(enabled);
            }
        }

        // Connect to Pulsar
        let client = builder
            .build()
            .await
            .map_err(|e| Error::Connection(format!("Failed to connect to Pulsar: {}", e)))?;

        // Store client
        let mut client_guard = self.client.write().await;
        *client_guard = Some(client.clone());

        // Producers are built lazily per topic on first write; drop any
        // producers left over from a previous connection.
        self.producers.lock().await.clear();
        self.producer_order.lock().await.clear();

        Ok(())
    }

    async fn write(&self, msg: MessageBatchRef) -> Result<(), Error> {
        // Check client connection
        let client = {
            let client_guard = self.client.read().await;
            client_guard
                .as_ref()
                .cloned()
                .ok_or_else(|| Error::Connection("Pulsar client not connected".to_string()))?
        };

        // Payload selection: an explicit `value_field` takes the named
        // column's value per row (binary or string), otherwise the codec
        // (or the default binary-field) encoding applies.
        let owned_payloads: Vec<Vec<u8>> = if let Some(field) = &self.config.value_field {
            crate::output::payload::field_payloads("pulsar", &msg, field)?
        } else {
            let payloads =
                crate::output::codec_helper::apply_codec_encode(&msg, &self.codec).await?;
            payloads.into_iter().map(|p| p.to_vec()).collect()
        };
        // Row-count validation BEFORE any early return: the default binary
        // encoding drops NULL rows, so an all-NULL batch arrives with zero
        // payloads for a non-zero row count. The previous `is_empty`
        // early-return marked such a batch delivered while publishing
        // nothing — full-NULL batches were silently dropped (partial-NULL
        // ones already failed the guard). A genuinely empty batch (0 rows)
        // passes the guard and correctly publishes nothing.
        crate::output::codec_helper::ensure_row_aligned(&owned_payloads, msg.num_rows(), "pulsar")?;
        if owned_payloads.is_empty() {
            return Ok(());
        }

        // Resolve the topic per message, matching the kafka output's
        // expression semantics: a scalar sends every message to the same
        // topic, a vector is indexed per message.
        let topics = self.config.topic.evaluate_expr(&msg).await?;
        // Enqueue every payload first, then await ALL broker receipts
        // concurrently under ONE bounded window. Awaiting each receipt
        // inside the row loop cost one broker round trip per row — a
        // 1024-row batch at ~300 ms RTT blew through the kernel's
        // whole-batch timeout even on a healthy broker. `send_non_blocking`
        // only enqueues; the receipt future owns its state, so the producer
        // lock is released before any wait. The producer uses blocking
        // admission (`block_queue_if_full`), so enqueueing past its pending
        // queue waits for the sender task instead of failing the batch with
        // `SlowDown`. ONE deadline covers both phases: a separate full window
        // for each would let one write consume ~2× the budget.
        let deadline = tokio::time::Instant::now() + WRITE_RECEIPT_TIMEOUT;
        let receipts = tokio::time::timeout_at(deadline, async {
            let mut receipts = Vec::with_capacity(owned_payloads.len());
            for (index, payload) in owned_payloads.into_iter().enumerate() {
                let topic = match &topics {
                    crate::expr::EvaluateResult::Scalar(topic) => topic.clone(),
                    crate::expr::EvaluateResult::Vec(topics_vec) => topics_vec
                        .get(index)
                        .ok_or_else(|| {
                            Error::Config(format!(
                                "pulsar topic expression resolved to {} topics for {} messages",
                                topics_vec.len(),
                                index + 1
                            ))
                        })?
                        .clone(),
                };
                let producer = self.producer_for(&client, &topic).await?;
                let mut producer = producer.lock().await;
                let receipt = producer.send_non_blocking(payload).await.map_err(|e| {
                    Error::Process(format!("Failed to send to Pulsar topic {topic}: {e}"))
                })?;
                drop(producer);
                receipts.push((topic, receipt));
            }
            Ok::<_, Error>(receipts)
        })
        .await
        .map_err(|_| Error::Connection("Timed out enqueueing the Pulsar batch".to_string()))??;
        let waits =
            futures::future::join_all(receipts.into_iter().map(|(topic, receipt)| async move {
                receipt.await.map(|_| ()).map_err(|e| {
                    Error::Process(format!(
                        "Pulsar broker rejected message on topic {topic}: {e}"
                    ))
                })
            }));
        tokio::time::timeout_at(deadline, waits)
            .await
            .map_err(|_| {
                Error::Connection("Timed out waiting for Pulsar receipts for the batch".to_string())
            })?
            .into_iter()
            .collect::<Result<(), Error>>()
    }

    async fn close(&self) -> Result<(), Error> {
        // Close producers if active
        self.producers.lock().await.clear();
        self.producer_order.lock().await.clear();

        // Close Pulsar client
        let mut client_guard = self.client.write().await;
        if let Some(_client) = client_guard.take() {
            // Client will be dropped automatically
        }

        Ok(())
    }
}

pub struct PulsarOutputBuilder;

impl OutputBuilder for PulsarOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        crate::pulsar::common::reject_removed_ca_file(config)?;
        let config: PulsarOutputConfig = parse_config(config, "PulsarOutput input")?;

        // Validate configuration during build
        PulsarConfigValidator::validate_service_url(&config.service_url)?;

        // Note: We can't fully validate the topic here since it's an expression
        // that needs to be evaluated at runtime with a MessageBatch

        if let Some(ref auth) = config.auth {
            PulsarConfigValidator::validate_auth_config(auth)?;
        }

        Ok(Arc::new(PulsarOutput::new(config, codec)?))
    }
}

pub fn init() -> Result<(), Error> {
    register_output_builder("pulsar", Arc::new(PulsarOutputBuilder))?;
    register_output_metadata(ComponentMetadata::with_schema(
        "pulsar",
        "Produces messages to an Apache Pulsar topic.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "service_url": {"type": "string", "description": "Pulsar service URL."},
                "topic": {
                    "type": "object",
                    "description": "Destination topic expression: {\"type\":\"value\",\"value\":\"...\"} for a static topic or {\"type\":\"expr\",\"expr\":\"...\"} per message.",
                    "oneOf": [
                        {"type": "object", "additionalProperties": false, "properties": {"type": {"const": "value"}, "value": {"type": "string"}}, "required": ["type", "value"]},
                        {"type": "object", "additionalProperties": false, "properties": {"type": {"const": "expr"}, "expr": {"type": "string"}}, "required": ["type", "expr"]}
                    ]
                },
                "auth": {"type": "object", "description": "Pulsar authentication configuration."},
                "tls": {
                    "type": "object",
                    "additionalProperties": false,
                    "description": "TLS settings.",
                    "properties": {
                        "certificate_chain_file": {"type": "string", "description": "PEM certificate chain the broker certificate is verified against (the trust anchor of a private CA). It is not a client certificate."},
                        "hostname_verification": {"type": "boolean", "default": true, "description": "Verify the server hostname. Defaults to true."}
                    }
                },
                "value_field": {"type": "string", "description": "Record field used as the payload."}
            },
            "required": ["service_url", "topic"]
        }),
    ).with_example(serde_json::json!({
        "service_url": "pulsar://localhost:6650",
        "topic": {"type": "value", "value": "persistent://public/default/events"}
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::MessageBatch;
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};

    /// Regression (2026-11 review P1 #20): a config still carrying the
    /// removed `tls.ca_file` key must fail the build loudly, not silently
    /// drop it (serde drops unknown keys).
    #[test]
    fn build_rejects_removed_ca_file_key() {
        fn resource() -> Resource {
            Resource {
                temporary: Default::default(),
                input_names: std::cell::RefCell::new(Default::default()),
            }
        }
        let error = match PulsarOutputBuilder.build(
            None,
            &Some(serde_json::json!({
                "service_url": "pulsar://localhost:6650",
                "topic": {"type": "value", "value": "t"},
                "tls": {"ca_file": "/etc/ca.pem"}
            })),
            None,
            &resource(),
        ) {
            Err(error) => error,
            Ok(_) => panic!("removed key must fail the build"),
        };
        assert!(
            error.to_string().contains("ca_file"),
            "error must name the key: {error}"
        );
    }

    fn utf8_batch(rows: Vec<Option<&str>>) -> MessageBatchRef {
        let schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Utf8, true)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(StringArray::from(rows))])
            .expect("utf8 batch");
        Arc::new(MessageBatch::new_arrow(batch))
    }

    #[test]
    fn value_field_rejects_null_rows() {
        // Silently dropping nulls would shift later payloads onto the
        // previous row's topic when topics resolve per message.
        let error = match crate::output::payload::field_payloads(
            "pulsar",
            &utf8_batch(vec![Some("a"), None]),
            "col",
        ) {
            Err(error) => error,
            Ok(_) => panic!("null rows must be rejected"),
        };
        assert!(error.to_string().contains("null"));
    }

    #[test]
    fn value_field_rejects_unsupported_types() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64]))])
            .expect("int batch");
        let error = match crate::output::payload::field_payloads(
            "pulsar",
            &Arc::new(MessageBatch::new_arrow(batch)),
            "n",
        ) {
            Err(error) => error,
            Ok(_) => panic!("non-string/binary columns must be rejected"),
        };
        assert!(error.to_string().contains("unsupported type"));
    }
}
