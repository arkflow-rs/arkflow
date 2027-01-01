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
use crate::time::deserialize_duration;
use arkflow_core::component::{register_input_metadata, ComponentMetadata};
use arkflow_core::{
    input::{Ack, Input, InputBuilder, NoopAck},
    Error, MessageBatch, MessageBatchRef, Resource,
};
use async_trait::async_trait;
use datafusion::arrow::array::{ArrayRef, BooleanArray, ListArray, RecordBatch, UInt16Array};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio_modbus::prelude::{tcp, Client, Reader, SlaveContext};
use tokio_modbus::{Address, Quantity, SlaveId};
use tracing::warn;

/// Map a transport-level modbus failure to `Error::Disconnection` so the
/// engine's source loop reconnects; modbus exception codes stay `Process`
/// (a poisoned request must not loop reconnects). The underlying cause is
/// logged because the `Disconnection` variant carries no context.
fn transport_error(what: &'static str, e: impl std::fmt::Display) -> Error {
    warn!(
        "modbus input: {} failed: {}; marking connection lost for reconnect",
        what, e
    );
    Error::Disconnection
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ModbusInputConfig {
    addr: String,
    slave_id: SlaveId,
    points: Vec<Point>,
    #[serde(deserialize_with = "deserialize_duration")]
    interval: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PointType {
    Coils,
    DiscreteInputs,
    HoldingRegisters,
    InputRegisters,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Point {
    #[serde(rename = "type")]
    point_type: PointType,
    name: String,
    address: Address,
    quantity: Quantity,
}

struct ModbusInput {
    config: ModbusInputConfig,
    name: Option<String>,
    /// Absolute instant of the next scheduled poll. `read` sleeps only the
    /// REMAINING time, and the kernel may cancel and re-create `read` at its
    /// idle tick (100ms), so a sleep spanning the whole interval would never
    /// complete. The due date survives cancellations and advances only after
    /// a successful poll.
    next_due: std::sync::Mutex<Option<std::time::Instant>>,
    client: Arc<Mutex<Option<tokio_modbus::client::Context>>>,
}

impl ModbusInput {
    fn new(config: ModbusInputConfig, name: Option<String>) -> Self {
        Self {
            config,
            next_due: std::sync::Mutex::new(None),
            client: Arc::new(Mutex::new(None)),
            name,
        }
    }
}

#[async_trait]
impl Input for ModbusInput {
    async fn connect(&self) -> Result<(), Error> {
        let mut cli_lock = self.client.lock().await;
        let socket_addr = self
            .config
            .addr
            .parse()
            .map_err(|_| Error::Process("Failed to parse socket address".to_string()))?;

        let mut ctx = tcp::connect(socket_addr).await?;
        ctx.set_slave(self.config.slave_id.into());
        cli_lock.replace(ctx);
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        let mut ctx = self.client.lock().await;
        let Some(ctx) = ctx.as_mut() else {
            return Err(Error::Disconnection);
        };

        let due = {
            let next_due = self.next_due.lock().expect("modbus next_due lock poisoned");
            match *next_due {
                Some(due) => due,
                None => {
                    // First poll fires immediately; the cadence is armed only
                    // after the first successful delivery (the update below),
                    // so a cancelled first attempt still polls right away.
                    std::time::Instant::now()
                }
            }
        };
        {
            let now = std::time::Instant::now();
            if due > now {
                // Sleep only the REMAINING time: a previous attempt cancelled
                // by the kernel's idle tick must not restart the full interval.
                tokio::time::sleep(due - now).await;
            }
        }

        let mut fields = Vec::with_capacity(self.config.points.len());
        let mut array: Vec<ArrayRef> = Vec::with_capacity(self.config.points.len());
        for x in &self.config.points {
            match x.point_type {
                PointType::Coils => {
                    let result = ctx
                        .read_coils(x.address, x.quantity)
                        .await
                        .map_err(|e| transport_error("read coils", e))?
                        .map_err(|e| Error::Process(format!("Failed to read coils code:{}", e)))?;

                    let (field, list_array) = Self::new_bool_list_array(&x.name, result)?;
                    fields.push(field);
                    array.push(list_array);
                }
                PointType::DiscreteInputs => {
                    let result = ctx
                        .read_discrete_inputs(x.address, x.quantity)
                        .await
                        .map_err(|e| transport_error("read discrete inputs", e))?
                        .map_err(|e| {
                            Error::Process(format!("Failed to read discrete inputs code:{}", e))
                        })?;
                    let (field, list_array) = Self::new_bool_list_array(&x.name, result)?;
                    fields.push(field);
                    array.push(list_array);
                }
                PointType::HoldingRegisters => {
                    let result = ctx
                        .read_holding_registers(x.address, x.quantity)
                        .await
                        .map_err(|e| transport_error("read holding registers", e))?
                        .map_err(|e| {
                            Error::Process(format!("Failed to read holding registers code:{}", e))
                        })?;

                    let (field, list_array) = Self::new_u16_list_array(&x.name, result)?;
                    fields.push(field);
                    array.push(list_array);
                }
                PointType::InputRegisters => {
                    let result = ctx
                        .read_input_registers(x.address, x.quantity)
                        .await
                        .map_err(|e| transport_error("read input registers", e))?
                        .map_err(|e| {
                            Error::Process(format!("Failed to read input registers code:{}", e))
                        })?;

                    let (field, list_array) = Self::new_u16_list_array(&x.name, result)?;
                    fields.push(field);
                    array.push(list_array);
                }
            }
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), array)
            .map_err(|e| Error::Process(format!("Failed to create record batch:{}", e)))?;
        let mut msg: MessageBatch = batch.into();
        msg.set_input_name(self.name.clone());
        // Advance the cadence only after a successful poll: a failed or
        // cancelled attempt retries at the old due date instead of silently
        // skipping a cycle.
        *self.next_due.lock().expect("modbus next_due lock poisoned") =
            Some(std::time::Instant::now() + self.config.interval);
        Ok((Arc::new(msg), Arc::new(NoopAck)))
    }

    async fn close(&self) -> Result<(), Error> {
        let mut cli_lock = self.client.lock().await;
        if let Some(mut ctx) = cli_lock.take() {
            ctx.disconnect()
                .await
                .map_err(|e| Error::Process(format!("Failed to disconnect:{}", e)))?;
        }
        Ok(())
    }
}

macro_rules! impl_list_array {
    ($name:ident, $data_type:expr, $array_type:ty, $rust_type:ty) => {
        fn $name(name: &str, data: Vec<$rust_type>) -> Result<(Field, ArrayRef), Error> {
            let field = Field::new(
                name,
                DataType::List(Arc::new(Field::new_list_field($data_type, false))),
                false,
            );
            let list_array = ListArray::try_new(
                Arc::new(Field::new_list_field($data_type, false)),
                Self::new_offset_buffer(data.len()),
                Arc::new(<$array_type>::from(data)),
                None,
            )
            .map_err(|e| Error::Process(format!("Failed to create list array:{}", e)))?;
            Ok((field, Arc::new(list_array)))
        }
    };
}

impl ModbusInput {
    fn new_offset_buffer(n: usize) -> OffsetBuffer<i32> {
        OffsetBuffer::<i32>::from_lengths([n])
    }

    impl_list_array!(new_bool_list_array, DataType::Boolean, BooleanArray, bool);
    impl_list_array!(new_u16_list_array, DataType::UInt16, UInt16Array, u16);
}

struct ModbusInputBuilder;

impl InputBuilder for ModbusInputBuilder {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<Value>,
        codec: Option<Arc<dyn arkflow_core::codec::Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        // Register reads already produce typed columns; a codec has no
        // decode integration point here. Reject instead of dropping it
        // silently.
        if codec.is_some() {
            return Err(Error::Config(
                "modbus input does not support a codec: register reads produce typed columns"
                    .to_string(),
            ));
        }
        let config = config
            .as_ref()
            .ok_or(Error::Process("Modbus input config is missing".to_string()))?;
        let config: ModbusInputConfig = serde_json::from_value(config.clone())
            .map_err(|e| Error::Process(format!("Failed to parse modbus input config:{}", e)))?;
        Ok(Arc::new(ModbusInput::new(config, name.map(str::to_string))))
    }
}

pub fn init() -> Result<(), Error> {
    arkflow_core::input::register_input_builder("modbus", Arc::new(ModbusInputBuilder))?;
    register_input_metadata(ComponentMetadata::with_schema(
        "modbus",
        "Polls Modbus TCP devices, reading coils, discrete inputs, or registers.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "addr": {"type": "string", "description": "Modbus server address (host:port)."},
                "slave_id": {"type": "integer", "description": "Modbus unit / slave ID."},
                "points": {
                    "type": "array",
                    "description": "Points to read on every poll.",
                    "items": {
                        "type": "object",
                        "properties": {
                            "type": {"type": "string", "enum": ["coils", "discrete_inputs", "holding_registers", "input_registers"]},
                            "name": {"type": "string"},
                            "address": {"type": "integer"},
                            "quantity": {"type": "integer", "minimum": 1}
                        },
                        "required": ["type", "name", "address", "quantity"]
                    }
                },
                "interval": {"type": "string", "description": "Delay after a successful poll before the next one (humantime); the first poll does not wait for this interval."}
            },
            "required": ["addr", "slave_id", "points", "interval"]
        }),
    ).with_example(serde_json::json!({
        "addr": "127.0.0.1:502",
        "slave_id": 1,
        "interval": "1s",
        "points": [{"type": "holding_registers", "name": "voltage", "address": 0, "quantity": 1}]
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_errors_map_to_disconnection() {
        assert!(matches!(
            transport_error("read coils", std::io::Error::other("broken pipe")),
            Error::Disconnection
        ));
    }

    #[test]
    fn modbus_input_builds_from_config() {
        let config = serde_json::json!({
            "addr": "127.0.0.1:502",
            "slave_id": 1,
            "interval": "1s",
            "points": [{"type": "holding_registers", "name": "v", "address": 0, "quantity": 1}]
        });
        let resource = Resource {
            temporary: std::collections::HashMap::new(),
            input_names: std::cell::RefCell::new(Vec::new()),
        };
        let built = ModbusInputBuilder.build(None, &Some(config), None, &resource);
        assert!(built.is_ok(), "config must build: {:?}", built.err());
    }
}
