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

//! Pulsar input component
//!
//! Receive data from a Pulsar topic

use crate::input::codec_helper::Delivery;
use crate::pulsar::{
    PulsarAuth, PulsarClientUtils, PulsarConfigValidator, RetryConfig, SubscriptionType,
};
use crate::DELIVERY_CHANNEL_CAPACITY;
use arkflow_core::codec::Codec;
use arkflow_core::component::{register_input_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder};
use arkflow_core::{Error, MessageBatchRef, Resource};
use async_trait::async_trait;
use flume::{Receiver, Sender};
use futures::StreamExt;
use pulsar::{Pulsar, SubType, TokioExecutor};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};

/// How long the consumer task may hold the shared consumer mutex while
/// waiting for the next message. `PulsarAck::ack` needs the same mutex
/// (pulsar's `Consumer::ack` takes `&mut self`), so an unbounded `next()`
/// wait would starve acknowledgements whenever the broker goes quiet.
/// Messages flowing normally return from `next()` immediately, so this
/// bound only affects the idle case.
const CONSUMER_LOCK_BOUND: std::time::Duration = std::time::Duration::from_millis(100);

/// Decode one received Pulsar message and forward it to the input channel.
/// The acknowledgement is paired BEFORE a channel slot is claimed, so a
/// dropped/dropped-close delivery cannot lose the message unacked.
async fn forward_pulsar_message(
    mut message: pulsar::consumer::Message<Vec<u8>>,
    consumer: Arc<Mutex<pulsar::Consumer<Vec<u8>, TokioExecutor>>>,
    codec: &Option<Arc<dyn Codec>>,
    input_name: Option<String>,
    sender: &Sender<Delivery>,
) {
    let payload = std::mem::take(&mut message.payload.data);
    let ack: Arc<dyn Ack> = Arc::new(PulsarAck::new(message, consumer));
    let delivery =
        crate::input::codec_helper::decode_delivery(&payload, codec, input_name, ack).await;
    if let Err(e) = sender.send_async(delivery).await {
        error!("Failed to send message to channel: {}", e);
    }
}

/// Pulsar input configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PulsarInputConfig {
    /// Pulsar service URL
    pub service_url: String,
    /// Topic to subscribe to
    pub topic: String,
    /// Subscription name
    pub subscription_name: String,
    /// Subscription type (optional, defaults to Exclusive)
    pub subscription_type: Option<SubscriptionType>,
    /// Authentication (optional)
    pub auth: Option<PulsarAuth>,
    /// Retry configuration (optional)
    pub retry_config: Option<RetryConfig>,
    /// TLS configuration (optional)
    #[serde(default)]
    pub tls: Option<crate::pulsar::common::PulsarTlsConfig>,
}

/// Pulsar message type for async processing
#[allow(clippy::large_enum_variant)]
// The channel carries finished `Delivery` values: the consumer task
// decodes and pairs the PulsarAck BEFORE claiming a slot (read no longer
// awaits the consumer lock to build the ack), so `read()` is a single
// await point — a dropped read future loses nothing
// (Input::read cancellation-safety contract).
/// Pulsar input component
pub struct PulsarInput {
    input_name: Option<String>,
    config: PulsarInputConfig,
    client: Arc<RwLock<Option<Pulsar<TokioExecutor>>>>,
    #[allow(clippy::type_complexity)]
    consumer:
        Arc<RwLock<Option<Arc<Mutex<pulsar::Consumer<Vec<u8>, pulsar::executor::TokioExecutor>>>>>>,
    sender: Sender<Delivery>,
    receiver: Receiver<Delivery>,
    cancellation_token: CancellationToken,
    codec: Option<Arc<dyn Codec>>,
}

impl PulsarInput {
    /// Create a new Pulsar input component
    pub fn new(
        name: Option<&str>,
        config: PulsarInputConfig,
        codec: Option<Arc<dyn Codec>>,
    ) -> Result<Self, Error> {
        let cancellation_token = CancellationToken::new();
        let (sender, receiver) = flume::bounded::<Delivery>(DELIVERY_CHANNEL_CAPACITY);
        Ok(Self {
            input_name: name.map(str::to_string),
            config,
            client: Arc::new(RwLock::new(None)),
            consumer: Arc::new(RwLock::new(None)),
            sender,
            receiver,
            cancellation_token,
            codec,
        })
    }
}

#[async_trait]
impl Input for PulsarInput {
    async fn connect(&self) -> Result<(), Error> {
        // Validate configuration before connecting
        PulsarConfigValidator::validate_service_url(&self.config.service_url)?;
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
        PulsarConfigValidator::validate_topic(&self.config.topic)?;
        PulsarConfigValidator::validate_subscription_name(&self.config.subscription_name)?;

        if let Some(ref auth) = self.config.auth {
            PulsarConfigValidator::validate_auth_config(auth)?;
        }

        if let Some(ref retry_config) = self.config.retry_config {
            PulsarConfigValidator::validate_retry_config(retry_config)?;
        }

        // Connect to Pulsar
        let client = builder
            .build()
            .await
            .map_err(|e| Error::Connection(format!("Failed to connect to Pulsar: {}", e)))?;

        // Store client — the write guard is released immediately: holding it
        // across the consumer build below serialized every read() against a
        // network call, and combined with close()'s reverse lock order
        // (consumer, then client) formed an ABBA deadlock on reconnect-vs-
        // close overlaps.
        {
            let mut client_guard = self.client.write().await;
            *client_guard = Some(client.clone());
        }

        // Configure consumer
        let subscription_type = self.config.subscription_type.clone().unwrap_or_default();

        // Create consumer
        let consumer = client
            .consumer()
            .with_topic(&self.config.topic)
            .with_subscription(&self.config.subscription_name)
            .with_subscription_type(match subscription_type {
                SubscriptionType::Exclusive => SubType::Exclusive,
                SubscriptionType::Shared => SubType::Shared,
                SubscriptionType::Failover => SubType::Failover,
                SubscriptionType::KeyShared => SubType::KeyShared,
            })
            // pulsar-rust's default initial position is Latest, which would
            // silently skip the existing backlog on a fresh subscription —
            // the kafka input consumes from earliest by default, so match
            // that at-least-once behavior here.
            .with_options(
                pulsar::consumer::ConsumerOptions::default()
                    .with_initial_position(pulsar::consumer::InitialPosition::Earliest),
            )
            .build()
            .await
            .map_err(|e| Error::Connection(format!("Failed to create consumer: {}", e)))?;

        // Store consumer
        let consumer_arc = Arc::new(Mutex::new(consumer));
        let mut consumer_guard = self.consumer.write().await;
        *consumer_guard = Some(consumer_arc.clone());

        // Clone sender for async tasks
        let sender_clone = self.sender.clone();
        let cancellation_token_clone = self.cancellation_token.clone();
        let codec_clone = self.codec.clone();
        let input_name_clone = self.input_name.clone();
        // The configured retry policy governs transient receive failures
        // before the connection is declared lost (the policy was validated
        // and then never applied).
        let retry_config = self.config.retry_config.clone().unwrap_or_default();

        // Start background task for message processing
        tokio::spawn(async move {
            let consumer = consumer_arc;
            'receive: loop {
                tokio::select! {
                    _ = cancellation_token_clone.cancelled() => {
                        break;
                    }
                    result = async {
                        // The ack path shares this mutex (pulsar's
                        // `Consumer::ack` needs `&mut self`), so the wait
                        // for the next message must be bounded: park on
                        // `next()` for at most CONSUMER_LOCK_BOUND, then
                        // release the lock and re-check cancellation.
                        let mut consumer = consumer.lock().await;
                        tokio::time::timeout(CONSUMER_LOCK_BOUND, consumer.next()).await
                    } => {
                        match result {
                            Ok(Some(Ok(message))) => {
                                forward_pulsar_message(
                                    message,
                                    consumer.clone(),
                                    &codec_clone,
                                    input_name_clone.clone(),
                                    &sender_clone,
                                )
                                .await;
                            }
                            Ok(Some(Err(e))) => {
                                warn!("Failed to receive Pulsar message: {}", e);
                                // Transient receive failures retry under the
                                // configured policy before declaring the
                                // connection lost. A bounded lock wait that
                                // observes no message is NOT a stream end:
                                // keep polling without consuming an attempt.
                                let mut attempts = 0u32;
                                // Backoff BASE (capped, unjittered) tracked
                                // separately from the jittered sleep so a
                                // shrunk sleep never compounds into later
                                // waits.
                                let mut backoff_base_ms = retry_config.initial_delay_ms as f64;
                                let mut delay = std::time::Duration::from_millis(
                                    retry_config.initial_delay_ms,
                                );
                                loop {
                                    if cancellation_token_clone.is_cancelled() {
                                        break 'receive;
                                    }
                                    let mut consumer_guard = consumer.lock().await;
                                    let probe = tokio::time::timeout(
                                        CONSUMER_LOCK_BOUND,
                                        consumer_guard.next(),
                                    )
                                    .await;
                                    drop(consumer_guard);
                                    match probe {
                                        Ok(Some(Ok(message))) => {
                                            forward_pulsar_message(
                                                message,
                                                consumer.clone(),
                                                &codec_clone,
                                                input_name_clone.clone(),
                                                &sender_clone,
                                            )
                                            .await;
                                            break;
                                        }
                                        Ok(None) => {
                                            // The stream really ended. This is
                                            // an unbounded subscription source:
                                            // classify as Disconnection so the
                                            // kernel reconnects instead of
                                            // ending the whole job as if the
                                            // data had legitimately ended
                                            // (connector-recovery-contract).
                                            if let Err(e) = sender_clone
                                                .send_async(Delivery::Err(
                                                    Error::Disconnection,
                                                ))
                                                .await
                                            {
                                                error!(
                                                    "Failed to send stream-end error to channel: {}",
                                                    e
                                                );
                                            }
                                            break 'receive;
                                        }
                                        Ok(Some(Err(error))) => {
                                            attempts += 1;
                                            if attempts >= retry_config.max_attempts {
                                                warn!(
                                                    "Pulsar receive retries exhausted: {error}"
                                                );
                                                if let Err(e) = sender_clone
                                                    .send_async(Delivery::Err(
                                                        Error::Disconnection,
                                                    ))
                                                    .await
                                                {
                                                    error!(
                                                        "Failed to send error to channel: {}",
                                                        e
                                                    );
                                                }
                                                // Break the loop to allow reconnection to
                                                // create a new consumer task
                                                break 'receive;
                                            }
                                            warn!(
                                                "Attempt {} for receiving Pulsar message failed, retrying in {:?}: {}",
                                                attempts, delay, error
                                            );
                                            tokio::select! {
                                                _ = cancellation_token_clone.cancelled() => {
                                                    break 'receive;
                                                }
                                                _ = tokio::time::sleep(delay) => {}
                                            }
                                            // Shared backoff schedule
                                            // (cap + optional jitter) —
                                            // the receive loop itself stays
                                            // select-aware for cancellation
                                            // and the idle lock budget.
                                            backoff_base_ms = crate::retry::advance_backoff(
                                                backoff_base_ms,
                                                &retry_config,
                                            );
                                            delay = crate::retry::sleep_duration(
                                                backoff_base_ms,
                                                &retry_config,
                                                || rand::RngExt::random(&mut rand::rng()),
                                            );
                                        }
                                        Err(_lock_budget_elapsed) => {
                                            // Idle within the lock budget: keep
                                            // polling and leave the retry budget
                                            // untouched.
                                            continue;
                                        }
                                    }
                                }
                            }
                            Ok(None) => {
                                // Stream ended: unbounded subscription source —
                                // Disconnection, not EOF (connector-recovery-
                                // contract); EOF would broadcast EOS and end
                                // the whole job silently.
                                if let Err(e) = sender_clone
                                    .send_async(Delivery::Err(Error::Disconnection))
                                    .await
                                {
                                    error!("Failed to send stream-end error to channel: {}", e);
                                }
                                break;
                            }
                            Err(_lock_budget_elapsed) => {
                                // No message arrived within the lock budget:
                                // loop back with the lock released so a
                                // pending ack can proceed.
                                continue;
                            }
                        }
                    }
                }
            }
        });

        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        // Check client connection
        let client_guard = self.client.read().await;
        if client_guard.is_none() {
            return Err(Error::Connection("Pulsar client not connected".to_string()));
        }

        // Get cancellation token for potential cancellation
        let cancellation_token = self.cancellation_token.clone();

        // Use tokio::select to handle both message receiving and cancellation
        tokio::select! {
            // Deliveries arrive pre-decoded with the ack paired (built by
            // the consumer task), so this recv is the single await point —
            // a dropped read loses nothing and never touches the consumer
            // lock.
            result = self.receiver.recv_async() => {
                match result {
                    Ok(Delivery::Data(batch, ack)) => Ok((batch, ack)),
                    Ok(Delivery::Err(e)) => Err(e),
                    Err(_) => {
                        // contract-eof: teardown — the channel closes only on
                        // shutdown; abnormal stream ends arrive as
                        // Delivery::Err and keep their own variant.
                        Err(Error::EOF)
                    }
                }
            },
            _ = cancellation_token.cancelled() => {
                // contract-eof: teardown
                Err(Error::EOF)
            }
        }
    }

    async fn close(&self) -> Result<(), Error> {
        // Send cancellation signal
        self.cancellation_token.cancel();

        // Lock in the SAME order as connect (client, then consumer): the
        // previous consumer-first order deadlocked against a reconnect's
        // connect holding client across the consumer build.
        {
            let mut client_guard = self.client.write().await;
            let mut consumer_guard = self.consumer.write().await;
            *consumer_guard = None;
            if let Some(_client) = client_guard.take() {
                // Client will be dropped automatically
            }
        }

        Ok(())
    }
}

pub struct PulsarInputBuilder;

impl InputBuilder for PulsarInputBuilder {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        crate::pulsar::common::reject_removed_ca_file(config)?;
        let config: PulsarInputConfig = parse_config(config, "Pulsar input")?;

        // Validate configuration during build
        PulsarConfigValidator::validate_service_url(&config.service_url)?;
        PulsarConfigValidator::validate_topic(&config.topic)?;
        PulsarConfigValidator::validate_subscription_name(&config.subscription_name)?;

        if let Some(ref auth) = config.auth {
            PulsarConfigValidator::validate_auth_config(auth)?;
        }

        if let Some(ref retry_config) = config.retry_config {
            PulsarConfigValidator::validate_retry_config(retry_config)?;
        }

        Ok(Arc::new(PulsarInput::new(name, config, codec)?))
    }
}

/// Pulsar message acknowledgment
pub struct PulsarAck {
    // Store the full message for acknowledgment
    message: Option<pulsar::consumer::Message<Vec<u8>>>,
    // Reference to consumer for acknowledgment
    #[allow(clippy::type_complexity)]
    consumer: Option<Arc<Mutex<pulsar::Consumer<Vec<u8>, pulsar::executor::TokioExecutor>>>>,
}

impl PulsarAck {
    pub fn new(
        message: pulsar::consumer::Message<Vec<u8>>,
        consumer: Arc<Mutex<pulsar::Consumer<Vec<u8>, pulsar::executor::TokioExecutor>>>,
    ) -> Self {
        Self {
            message: Some(message),
            consumer: Some(consumer),
        }
    }
}

#[async_trait]
impl Ack for PulsarAck {
    async fn ack(&self) -> Result<(), Error> {
        if let (Some(consumer), Some(message)) = (&self.consumer, &self.message) {
            let mut consumer_guard = consumer.lock().await;
            consumer_guard
                .ack(message)
                .await
                .map_err(|e| Error::Process(format!("Failed to ack Pulsar message: {}", e)))?;
        }
        Ok(())
    }
}

pub fn init() -> Result<(), Error> {
    register_input_builder("pulsar", Arc::new(PulsarInputBuilder))?;
    register_input_metadata(ComponentMetadata::with_schema(
        "pulsar",
        "Subscribes to an Apache Pulsar topic with configurable subscription type and authentication.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "service_url": {"type": "string", "description": "Pulsar service URL (e.g. pulsar://localhost:6650)."},
                "topic": {"type": "string", "description": "Topic to subscribe to."},
                "subscription_name": {"type": "string", "description": "Subscription name."},
                "subscription_type": {"type": "string", "enum": ["exclusive", "shared", "failover", "key_shared"], "description": "Subscription type (defaults to exclusive)."},
                "auth": {"type": "object", "description": "Pulsar authentication configuration."},
                "retry_config": {"type": "object", "description": "Retry behaviour for failed messages."},
                "tls": {
                    "type": "object",
                    "additionalProperties": false,
                    "description": "TLS settings.",
                    "properties": {
                        "certificate_chain_file": {"type": "string", "description": "PEM certificate chain the broker certificate is verified against (the trust anchor of a private CA). It is not a client certificate."},
                        "hostname_verification": {"type": "boolean", "default": true, "description": "Verify the server hostname. Defaults to true."}
                    }
                }
            },
            "required": ["service_url", "topic", "subscription_name"]
        }),
    ).with_example(serde_json::json!({
        "service_url": "pulsar://localhost:6650",
        "topic": "persistent://public/default/events",
        "subscription_name": "arkflow"
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let error = match PulsarInputBuilder.build(
            None,
            &Some(serde_json::json!({
                "service_url": "pulsar://localhost:6650",
                "topic": "persistent://public/default/events",
                "subscription_name": "arkflow",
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

    /// Spec: connector-recovery-contract — 无界源的异常终止 SHALL 归类为
    /// Disconnection 而非 EOF。Structural pin (nats.rs precedent): both
    /// `Ok(None)` stream-end branches must send Disconnection to the
    /// delivery channel — an ended Pulsar subscription used to map to EOF,
    /// which made the kernel broadcast EOS and silently end the whole job.
    /// Production code only, bounded to each branch.
    #[test]
    fn subscription_stream_end_sends_disconnection_not_eof() {
        let source = include_str!("pulsar.rs");
        let production = source
            .split("#[cfg(test)]")
            .next()
            .expect("production code precedes the test module");
        let occurrences: Vec<usize> = production
            .match_indices("unbounded subscription source")
            .filter(|(idx, _)| {
                // Both branches carry the marker comment; pin each one.
                let branch = &production[*idx..];
                let branch_end = branch.find("break").expect("loop break present");
                let branch = &branch[..branch_end];
                branch.contains("Error::Disconnection") && !branch.contains("Error::EOF")
            })
            .map(|(idx, _)| idx)
            .collect();
        assert!(
            occurrences.len() >= 2,
            "expected both Ok(None) stream-end branches to send Disconnection \
             (found {} pinned); EOF here silently ends the whole job",
            occurrences.len()
        );
    }
}
