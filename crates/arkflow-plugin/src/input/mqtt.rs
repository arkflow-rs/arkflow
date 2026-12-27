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

//! MQTT input component
//!
//! Receive data from the MQTT broker

use crate::input::codec_helper::Delivery;
use arkflow_core::codec::Codec;
use arkflow_core::component::{register_input_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder};
use arkflow_core::{Error, MessageBatchRef, Resource};

use crate::DELIVERY_CHANNEL_CAPACITY;
use async_trait::async_trait;
use flume::{Receiver, Sender};
use rumqttc::{
    AsyncClient, Event, MqttOptions, Outgoing, Packet, Publish, QoS, SubscribeFilter,
    SubscribeReasonCode,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use tracing::error;
/// MQTT input configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MqttInputConfig {
    /// MQTT broker address
    pub host: String,
    /// MQTT broker port
    pub port: u16,
    /// Client ID
    pub client_id: String,
    /// Username (optional)
    pub username: Option<String>,
    /// Password (optional)
    pub password: Option<String>,
    /// List of topics to subscribe to
    pub topics: Vec<String>,
    /// Quality of Service (0, 1, 2)
    pub qos: Option<u8>,
    /// Whether to use clean session
    pub clean_session: Option<bool>,
    /// Keep alive interval (in seconds)
    pub keep_alive: Option<u64>,
    /// TLS transport configuration
    #[serde(default)]
    pub tls: Option<crate::mqtt_tls::MqttTlsConfig>,
}

/// MQTT input component
pub struct MqttInput {
    input_name: Option<String>,
    config: MqttInputConfig,
    session: Mutex<Option<MqttInputSession>>,
    sender: Sender<Delivery>,
    receiver: Receiver<Delivery>,
    cancellation_token: CancellationToken,
    codec: Option<Arc<dyn Codec>>,
}

struct MqttInputSession {
    driver: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for MqttInputSession {
    fn drop(&mut self) {
        if let Some(driver) = self.driver.take() {
            driver.abort();
        }
    }
}

const SUBSCRIBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

async fn await_subscriptions(
    eventloop: &mut rumqttc::EventLoop,
    topics: &[String],
) -> Result<Vec<Publish>, Error> {
    let mut packet_id = None;
    let mut early = Vec::new();
    loop {
        let event = eventloop.poll().await.map_err(|error| {
            Error::Connection(format!("MQTT subscription handshake failed: {error}"))
        })?;
        match event {
            Event::Outgoing(Outgoing::Subscribe(id)) => packet_id = Some(id),
            Event::Incoming(Packet::SubAck(ack)) if packet_id == Some(ack.pkid) => {
                if ack.return_codes.len() != topics.len() {
                    return Err(Error::Connection(format!(
                        "MQTT broker acknowledged {} subscriptions for {} configured topics",
                        ack.return_codes.len(),
                        topics.len(),
                    )));
                }
                let rejected: Vec<&str> = topics
                    .iter()
                    .zip(ack.return_codes)
                    .filter_map(|(topic, code)| match code {
                        SubscribeReasonCode::Failure => Some(topic.as_str()),
                        SubscribeReasonCode::Success(_) => None,
                    })
                    .collect();
                if !rejected.is_empty() {
                    return Err(Error::Connection(format!(
                        "MQTT broker rejected subscriptions: {}",
                        rejected.join(", "),
                    )));
                }
                return Ok(early);
            }
            Event::Incoming(Packet::Publish(publish)) => {
                // Retained or resumed deliveries may arrive before SUBACK.
                // Keep them bounded and do not acknowledge or discard them
                // on the successful startup path.
                if early.len() >= DELIVERY_CHANNEL_CAPACITY {
                    return Err(Error::Connection(
                        "MQTT broker delivered too many messages before confirming subscriptions"
                            .to_string(),
                    ));
                }
                early.push(publish);
            }
            _ => {}
        }
    }
}

async fn queue_delivery(
    publish: Publish,
    client: &AsyncClient,
    codec: &Option<Arc<dyn Codec>>,
    input_name: &Option<String>,
    sender: &Sender<Delivery>,
    cancellation: &CancellationToken,
) -> bool {
    tokio::select! {
        _ = cancellation.cancelled() => false,
        queued = async {
            let payload = publish.payload.clone();
            let delivery = crate::input::codec_helper::decode_delivery(
                &payload,
                codec,
                input_name.clone(),
                Arc::new(MqttAck { client: client.clone(), publish }),
            )
            .await;
            sender.send_async(delivery).await.is_ok()
        } => queued,
    }
}

// The channel carries finished `Delivery` values: the eventloop task
// decodes and pairs the MqttAck BEFORE claiming a slot (manual acks are
// settled only when the engine acknowledges), so `read()` is a single
// await point — a dropped read future loses nothing
// (Input::read cancellation-safety contract).
impl MqttInput {
    /// Create a new MQTT input component
    pub fn new(
        name: Option<&str>,
        config: MqttInputConfig,
        codec: Option<Arc<dyn Codec>>,
    ) -> Result<Self, Error> {
        if config.topics.is_empty() {
            return Err(Error::Config(
                "MQTT input needs at least one topic".to_string(),
            ));
        }
        let (sender, receiver) = flume::bounded::<Delivery>(DELIVERY_CHANNEL_CAPACITY);
        let cancellation_token = CancellationToken::new();
        Ok(Self {
            input_name: name.map(str::to_string),
            config,
            session: Mutex::new(None),
            sender,
            receiver,
            cancellation_token,
            codec,
        })
    }
}

#[async_trait]
impl Input for MqttInput {
    async fn connect(&self) -> Result<(), Error> {
        let mut session = self.session.lock().await;
        if let Some(mut old) = session.take() {
            if let Some(driver) = old.driver.take() {
                driver.abort();
                let _ = driver.await;
            }
        }
        // Create MQTT options
        let mut mqtt_options =
            MqttOptions::new(&self.config.client_id, &self.config.host, self.config.port);
        mqtt_options.set_manual_acks(true);
        // Set the authentication information
        if let (Some(username), Some(password)) = (&self.config.username, &self.config.password) {
            mqtt_options.set_credentials(username, password);
        }
        if let Some(tls) = &self.config.tls {
            tls.apply(&mut mqtt_options).await?;
        }

        // Set the keep-alive time
        if let Some(keep_alive) = self.config.keep_alive {
            // The MQTT CONNECT packet encodes keep-alive as a u16 SECONDS
            // field; rumqttc narrows `Duration::as_secs() as u16` silently,
            // so a larger configured value would make the broker enforce a
            // wrapped (much shorter) interval than the local timer keeps.
            // The protocol caps the field at 65535 — reject more at build.
            u16::try_from(keep_alive).map_err(|_| {
                Error::Config("mqtt keep_alive must be at most 65535 seconds".into())
            })?;
            mqtt_options.set_keep_alive(std::time::Duration::from_secs(keep_alive));
        }

        // Set up a clean session
        if let Some(clean_session) = self.config.clean_session {
            mqtt_options.set_clean_session(clean_session);
        }

        let (client, mut eventloop) = AsyncClient::new(mqtt_options, 10);
        let qos_level = match self.config.qos {
            Some(0) => QoS::AtMostOnce,
            Some(2) => QoS::ExactlyOnce,
            _ => QoS::AtLeastOnce,
        };
        let topics = &self.config.topics;
        client
            .subscribe_many(
                topics
                    .iter()
                    .cloned()
                    .map(|topic| SubscribeFilter::new(topic, qos_level)),
            )
            .await
            .map_err(|error| {
                Error::Config(format!("MQTT input has invalid topic filters: {error}"))
            })?;
        let early = tokio::select! {
            _ = self.cancellation_token.cancelled() => return Err(Error::Disconnection),
            result = tokio::time::timeout(SUBSCRIBE_TIMEOUT, await_subscriptions(&mut eventloop, topics)) => {
                result.map_err(|_| Error::Connection(format!(
                    "MQTT subscription handshake timed out after {SUBSCRIBE_TIMEOUT:?}",
                )))??
            }
        };

        let sender = self.sender.clone();
        let codec = self.codec.clone();
        let input_name = self.input_name.clone();
        let cancellation = self.cancellation_token.clone();

        let driver = tokio::spawn(async move {
            for publish in early {
                if !queue_delivery(
                    publish,
                    &client,
                    &codec,
                    &input_name,
                    &sender,
                    &cancellation,
                )
                .await
                {
                    return;
                }
            }
            loop {
                let result = tokio::select! {
                    _ = cancellation.cancelled() => return,
                    result = eventloop.poll() => result,
                };
                match result {
                    Ok(Event::Incoming(Packet::Publish(publish))) => {
                        if !queue_delivery(
                            publish,
                            &client,
                            &codec,
                            &input_name,
                            &sender,
                            &cancellation,
                        )
                        .await
                        {
                            return;
                        }
                    }
                    Ok(_) => {}
                    Err(error) => {
                        error!("MQTT input event loop error: {error}");
                        tokio::select! {
                            _ = cancellation.cancelled() => {},
                            _ = sender.send_async(Delivery::Err(Error::Disconnection)) => {},
                        }
                        return;
                    }
                }
            }
        });
        *session = Some(MqttInputSession {
            driver: Some(driver),
        });
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        if self.session.lock().await.is_none() {
            return Err(Error::Disconnection);
        }
        let cancellation_token = self.cancellation_token.clone();

        tokio::select! {
            // Deliveries arrive pre-decoded with their ack paired, so this
            // recv is the single await point — a dropped read loses nothing.
            result = self.receiver.recv_async() =>{
                match result {
                    Ok(Delivery::Data(batch, ack)) => Ok((batch, ack)),
                    Ok(Delivery::Err(e)) => Err(e),
                    Err(_) => {
                        // contract-eof: teardown — the channel closes only on
                        // shutdown; abnormal producer ends arrive as
                        // Delivery::Err and keep their own variant.
                        Err(Error::EOF)
                    }
                }
            },
            _ = cancellation_token.cancelled()=>{
                // contract-eof: teardown
                Err(Error::EOF)
            }
        }
    }

    async fn close(&self) -> Result<(), Error> {
        self.cancellation_token.cancel();
        if let Some(mut session) = self.session.lock().await.take() {
            if let Some(driver) = session.driver.take() {
                // The task observes the token at every await (including
                // delivery backpressure), so shutdown cannot park on a full
                // MQTT request queue after the eventloop stopped.
                let _ = driver.await;
            }
        }
        Ok(())
    }
}

struct MqttAck {
    // Packet IDs are connection-local. Never send an old generation's ACK
    // through the shared client of a newer subscription.
    client: AsyncClient,
    publish: Publish,
}
#[async_trait]
impl Ack for MqttAck {
    async fn ack(&self) -> Result<(), Error> {
        self.client
            .ack(&self.publish)
            .await
            .map_err(|e| Error::Process(format!("Failed to ack MQTT message: {e}")))
    }
}

pub(crate) struct MqttInputBuilder;
impl InputBuilder for MqttInputBuilder {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        let config: MqttInputConfig = parse_config(config, "MQTT input")?;
        Ok(Arc::new(MqttInput::new(name, config, codec)?))
    }
}

pub fn init() -> Result<(), Error> {
    register_input_builder("mqtt", Arc::new(MqttInputBuilder))?;
    register_input_metadata(ComponentMetadata::with_schema(
        "mqtt",
        "Subscribes to an MQTT broker and forwards messages from the configured topics.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "host": {"type": "string", "description": "MQTT broker hostname."},
                "port": {"type": "integer", "minimum": 1, "maximum": 65535, "description": "MQTT broker port."},
                "client_id": {"type": "string", "description": "Unique client identifier."},
                "username": {"type": "string", "description": "Optional username."},
                "password": {"type": "string", "description": "Optional password."},
                "topics": {"type": "array", "items": {"type": "string"}, "description": "Topics to subscribe to (MQTT wildcards supported)."},
                "qos": {"type": "integer", "enum": [0, 1, 2], "default": 1, "description": "Quality of Service level."},
                "clean_session": {"type": "boolean", "default": true, "description": "Whether to use a clean session."},
                "keep_alive": {"type": "integer", "minimum": 1, "description": "Keep-alive interval in seconds."},
                "tls": {"type": "object", "description": "TLS transport configuration.", "properties": {
                    "enabled": {"type": "boolean", "default": true},
                    "ca": {"type": "string", "description": "CA certificate file path."},
                    "client_cert": {"type": "string", "description": "Client certificate file (mTLS)."},
                    "client_key": {"type": "string", "description": "Client private key file (mTLS)."}
                }}
            },
            "required": ["host", "port", "client_id", "topics"]
        }),
    ).with_example(serde_json::json!({
        "host": "localhost",
        "port": 1883,
        "client_id": "arkflow",
        "topics": ["sensors/#"]
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    fn test_resource() -> Resource {
        Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Default::default()),
        }
    }

    fn config(qos: Option<u8>) -> MqttInputConfig {
        serde_json::from_value(serde_json::json!({
            "host": "127.0.0.1",
            "port": 1883,
            "client_id": "test-client",
            "topics": ["sensors/#"],
            "qos": qos,
        }))
        .unwrap()
    }

    #[test]
    fn builder_rejects_missing_required_fields() {
        let bad = Some(serde_json::json!({
            "host": "localhost",
            "port": 1883,
            "client_id": "c"
            // topics missing
        }));
        assert!(matches!(
            MqttInputBuilder.build(None, &bad, None, &test_resource()),
            Err(Error::Config(_))
        ));
    }

    #[test]
    fn builder_accepts_full_config() {
        let config = Some(serde_json::json!({
            "host": "localhost",
            "port": 1883,
            "client_id": "c",
            "topics": ["a", "b/#"],
            "qos": 2,
            "username": "u",
            "password": "p",
            "clean_session": false,
            "keep_alive": 30
        }));
        assert!(MqttInputBuilder
            .build(None, &config, None, &test_resource())
            .is_ok());
    }

    #[test]
    fn qos_variants_deserialize() {
        assert_eq!(config(Some(0)).qos, Some(0));
        assert_eq!(config(Some(2)).qos, Some(2));
        assert!(
            config(Some(9)).qos.is_some(),
            "out-of-range qos still parses"
        );
        assert!(config(None).qos.is_none());
        assert!(config(None).tls.is_none(), "tls defaults to none");
    }

    #[tokio::test]
    async fn read_before_connect_reports_disconnection() {
        let input = MqttInput::new(None, config(None), None).unwrap();
        assert!(matches!(input.read().await, Err(Error::Disconnection)));
    }

    #[tokio::test]
    async fn close_before_connect_is_ok() {
        let input = MqttInput::new(None, config(None), None).unwrap();
        input.close().await.expect("close before connect");
    }

    #[tokio::test]
    async fn dead_broker_fails_subscription_handshake() {
        let input = MqttInput::new(
            None,
            MqttInputConfig {
                port: 1,
                ..config(Some(2))
            },
            None,
        )
        .unwrap();
        let error = input
            .connect()
            .await
            .expect_err("connect requires broker approval");
        assert!(
            error.to_string().contains("subscription handshake"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn rejected_subscription_is_a_startup_error() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (broker_done, keep_connection_open) = tokio::sync::oneshot::channel::<()>();
        let broker = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut header = [0; 2];
            socket.read_exact(&mut header).await.unwrap();
            assert_eq!(header[0], 0x10);
            let mut connect = vec![0; header[1] as usize];
            socket.read_exact(&mut connect).await.unwrap();
            socket.write_all(&[0x20, 2, 0, 0]).await.unwrap();

            socket.read_exact(&mut header).await.unwrap();
            assert_eq!(header[0], 0x82);
            let mut subscribe = vec![0; header[1] as usize];
            socket.read_exact(&mut subscribe).await.unwrap();
            // SUBACK with one granted topic and one denied topic.
            socket
                .write_all(&[0x90, 4, subscribe[0], subscribe[1], 1, 0x80])
                .await
                .unwrap();
            // Keep the socket open until the caller consumes SUBACK, so the
            // event loop does not report EOF before delivering the packet.
            let _ = keep_connection_open.await;
        });

        let input = MqttInput::new(
            None,
            MqttInputConfig {
                port,
                topics: vec!["sensors/allowed".to_string(), "sensors/denied".to_string()],
                ..config(Some(1))
            },
            None,
        )
        .unwrap();
        let error = input
            .connect()
            .await
            .expect_err("partial rejection must not report ready");
        let error = error.to_string();
        assert!(
            error.contains("rejected subscriptions: sensors/denied"),
            "{error}"
        );
        assert!(matches!(input.read().await, Err(Error::Disconnection)));
        let _ = broker_done.send(());
        broker.await.unwrap();
    }
}
