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
use arkflow_core::codec::Codec;
use arkflow_core::component::{register_input_metadata, ComponentMetadata};
use arkflow_core::input::{register_input_builder, Ack, Input, InputBuilder, NoopAck};
use arkflow_core::{Error, MessageBatchRef, Resource};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct GenerateInputConfig {
    context: String,
    #[serde(deserialize_with = "deserialize_duration")]
    interval: Duration,
    count: Option<usize>,
    batch_size: Option<usize>,
}

struct GenerateInput {
    input_name: Option<String>,
    config: GenerateInputConfig,
    count: AtomicI64,
    batch_size: usize,
    /// Absolute deadline of the next read. It must survive cancelled reads:
    /// the kernel's 100 ms idle tick drops `read()` futures, and rebuilding a
    /// relative sleep on every call meant an interval above that tick never
    /// elapsed. It is advanced only after a read actually delivers.
    /// (Native-only: the wasm sandbox delivers immediately and has no clock.)
    #[cfg(not(target_family = "wasm"))]
    next_due: tokio::sync::Mutex<Option<Instant>>,
    codec: Option<Arc<dyn Codec>>,
}
impl GenerateInput {
    fn new(
        name: Option<&str>,
        config: GenerateInputConfig,
        codec: Option<Arc<dyn Codec>>,
    ) -> Result<Self, Error> {
        let batch_size = config.batch_size.unwrap_or(1);
        // The schema documents `minimum: 1` (serde does not enforce it); a
        // zero batch size has no meaningful semantics and used to silently
        // return empty batches.
        if batch_size == 0 {
            return Err(Error::Config(
                "generate input 'batch_size' must be at least 1".to_string(),
            ));
        }
        // The counters are i64 and every read replicates the template
        // `batch_size` times; reject values that cannot be represented or
        // would require an unbounded preallocation.
        if batch_size > i64::MAX as usize || batch_size > 1_000_000 {
            return Err(Error::Config(format!(
                "generate input 'batch_size' {batch_size} is outside the supported range 1..=1000000"
            )));
        }
        if config.count.is_some_and(|count| count > i64::MAX as usize) {
            return Err(Error::Config(
                "generate input 'count' exceeds the supported i64 range".to_string(),
            ));
        }
        Ok(Self {
            input_name: name.map(str::to_string),
            config,
            count: AtomicI64::new(0),
            batch_size,
            #[cfg(not(target_family = "wasm"))]
            next_due: tokio::sync::Mutex::new(None),
            codec,
        })
    }
}

#[async_trait]
impl Input for GenerateInput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        // An exhausted finite input has no next delivery to pace. Report EOF
        // immediately so downstream processors can flush their final batch.
        if self
            .config
            .count
            .is_some_and(|limit| self.count.load(Ordering::SeqCst) >= limit as i64)
        {
            return Err(Error::EOF);
        }
        // Cadence bookkeeping is native-only: std::time::Instant panics on
        // wasm32-unknown-unknown (no clock syscall on that target), and a
        // playground run delivers batches immediately anyway — interval
        // pacing is a live-stream concern, and every L2 scenario fits in one
        // synchronous pass.
        #[cfg(not(target_family = "wasm"))]
        let due = {
            let now = Instant::now();
            let due = {
                let next = self.next_due.lock().await;
                next.unwrap_or(now)
            };
            // Sleep only inside a tokio context (the native engine): the
            // sandbox executors poll reads outside any runtime and deliver
            // immediately.
            if due > now && tokio::runtime::Handle::try_current().is_ok() {
                tokio::time::sleep(due - now).await;
            }
            due
        };

        let mut batch_size = self.batch_size;
        if let Some(count) = self.config.count {
            let current_count = self.count.load(Ordering::SeqCst);
            if current_count >= count as i64 {
                return Err(Error::EOF);
            }
            // The FINAL batch may be a partial one: emitting only whole
            // multiples silently dropped the remainder (count=10 with
            // batch_size=4 produced 8 records and stopped at EOF).
            batch_size = batch_size.min((count as i64 - current_count.max(0)).max(0) as usize);
        }

        // One read's payloads are byte-identical copies of the template, so
        // decoding the template once and replicating its complete row set
        // `batch_size` times produces exactly the rows that `batch_size`
        // decodes would (values and row metadata are constants within the
        // read; a multi-record template contributes every record to every
        // copy) — without the redundant per-row clone and parse. This is
        // also the benchmark suite's front end, so the per-row decode used
        // to distort every generate-fed scenario.
        //
        // Decode BEFORE advancing the counter: the decode await above is
        // the only droppable point in this read, and a dropped read must
        // not consume quota it never delivered (Input::read
        // cancellation-safety contract).
        let mut message_batch = crate::input::codec_helper::apply_codec_to_payload(
            self.config.context.as_bytes(),
            &self.codec,
        )
        .await?;

        if batch_size > 1 {
            message_batch = replicate_rows(&message_batch, batch_size)?;
        }

        self.count.fetch_add(batch_size as i64, Ordering::SeqCst);
        // Advance the cadence only after a delivery; a read cancelled during
        // the sleep or the decode leaves the same deadline in place.
        #[cfg(not(target_family = "wasm"))]
        {
            *self.next_due.lock().await = Some(due + self.config.interval);
        }

        message_batch.set_input_name(self.input_name.clone());
        Ok((Arc::new(message_batch), Arc::new(NoopAck)))
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

pub(crate) struct GenerateInputBuilder;
impl InputBuilder for GenerateInputBuilder {
    fn build(
        &self,
        name: Option<&str>,
        config: &Option<serde_json::Value>,
        codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        if config.is_none() {
            return Err(Error::Config(
                "Generate input configuration is missing".to_string(),
            ));
        }
        let config: GenerateInputConfig =
            serde_json::from_value::<GenerateInputConfig>(config.clone().unwrap())?;
        Ok(Arc::new(GenerateInput::new(name, config, codec)?))
    }
}

/// Replicate the template batch `copies` times with one columnar gather
/// (`take` on a tiled index: the template's rows repeated `copies` times in
/// order). Equivalent to decoding `copies` identical payloads: a codec may
/// decode one payload into SEVERAL rows (a multi-record NDJSON template),
/// and every record must appear in every copy. The single-row case
/// collapses to the all-zero index.
///
/// Public for the wasm sandbox's execute path, which replays the generate
/// source synchronously (same helper, so the semantics cannot drift).
pub fn replicate_rows(
    template: &arkflow_core::MessageBatch,
    copies: usize,
) -> Result<arkflow_core::MessageBatch, Error> {
    use datafusion::arrow::array::UInt32Array;
    use datafusion::arrow::compute::take;
    use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};

    let record = template.record_batch();
    let template_rows = record.num_rows();
    let indices: UInt32Array = (0..template_rows as u32)
        .cycle()
        .take(template_rows.saturating_mul(copies))
        .collect();
    let mut columns = Vec::with_capacity(record.num_columns());
    for column in record.columns() {
        let taken = take(column, &indices, None)
            .map_err(|e| Error::Process(format!("replicating generate rows failed: {e}")))?;
        columns.push(taken);
    }
    let replicated = RecordBatch::try_new_with_options(
        record.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(indices.len())),
    )
    .map_err(|e| Error::Process(format!("replicating generate rows failed: {e}")))?;
    let mut replicated = arkflow_core::MessageBatch::new_arrow(replicated);
    replicated.set_input_name(template.get_input_name());
    Ok(replicated)
}

pub fn init() -> Result<(), Error> {
    register_input_builder("generate", Arc::new(GenerateInputBuilder))?;
    register_input_metadata(ComponentMetadata::with_schema(
        "generate",
        "Generates synthetic text messages on a fixed interval (useful for testing and load simulation).",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "context": {
                    "type": "string",
                    "description": "Payload string emitted on every read."
                },
                "interval": {
                    "type": "string",
                    "description": "Delay between batches (e.g. '100ms', '1s'). Accepts any humantime duration."
                },
                "count": {
                    "type": "integer",
                    "minimum": 1,
                    "description": "Optional total number of messages to emit before signalling EOF."
                },
                "batch_size": {
                    "type": "integer",
                    "minimum": 1,
                    "default": 1,
                    "description": "Number of messages returned per read call."
                }
            },
            "required": ["context", "interval"]
        }),
    ).with_example(serde_json::json!({
        "context": "hello",
        "interval": "1s",
        "count": 100,
        "batch_size": 10
    })))
}

#[cfg(test)]
mod tests {
    use arkflow_core::DEFAULT_BINARY_VALUE_FIELD;
    use std::cell::RefCell;

    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn test_basic_functionality() {
        let config = GenerateInputConfig {
            context: String::from("test message"),
            interval: Duration::from_millis(100),
            count: None,
            batch_size: None,
        };
        let input = GenerateInput::new(None, config, None).unwrap();

        // Test connect
        assert!(input.connect().await.is_ok());

        // Test read
        let (msg_batch, _) = input.read().await.unwrap();
        assert_eq!(msg_batch.len(), 1);
        assert_eq!(
            String::from_utf8(msg_batch.to_binary(DEFAULT_BINARY_VALUE_FIELD).unwrap()[0].to_vec())
                .unwrap(),
            "test message"
        );

        // Test close
        assert!(input.close().await.is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn interval_deadline_survives_cancelled_reads() {
        let input = GenerateInput::new(
            None,
            GenerateInputConfig {
                context: "v:1".into(),
                interval: Duration::from_secs(1),
                count: None,
                batch_size: Some(1),
            },
            None,
        )
        .unwrap();
        let (first, _) = input.read().await.unwrap();
        assert_eq!(first.len(), 1);

        // The kernel's idle tick cancels the read every 100 ms. Ten
        // cancellations cover one interval; rebuilding a relative sleep on
        // every call would restart it forever and never deliver.
        for _ in 0..10 {
            assert!(
                tokio::time::timeout(Duration::from_millis(100), input.read())
                    .await
                    .is_err()
            );
        }
        let (second, _) = tokio::time::timeout(Duration::from_secs(1), input.read())
            .await
            .expect("the absolute deadline elapses despite cancelled reads")
            .unwrap();
        assert_eq!(second.len(), 1);
    }

    #[tokio::test]
    async fn test_batch_size() {
        let config = GenerateInputConfig {
            context: String::from("test"),
            interval: Duration::from_millis(100),
            count: None,
            batch_size: Some(3),
        };
        let input = GenerateInput::new(None, config, None).unwrap();

        let (msg_batch, _) = input.read().await.unwrap();
        assert_eq!(msg_batch.len(), 3);
        for i in 0..3 {
            assert_eq!(
                String::from_utf8(
                    msg_batch.to_binary(DEFAULT_BINARY_VALUE_FIELD).unwrap()[i].to_vec()
                )
                .unwrap(),
                "test"
            );
        }
    }

    #[tokio::test]
    async fn test_count_limit() {
        let config = GenerateInputConfig {
            context: String::from("test"),
            interval: Duration::from_millis(100),
            count: Some(2),
            batch_size: Some(1),
        };
        let input = GenerateInput::new(None, config, None).unwrap();

        // First read should succeed
        assert!(input.read().await.is_ok());
        // Second read should succeed
        assert!(input.read().await.is_ok());
        // Third read should return EOF
        assert!(matches!(input.read().await, Err(Error::EOF)));
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_generate_does_not_wait_an_extra_interval() {
        let input = GenerateInput::new(
            None,
            GenerateInputConfig {
                context: "last".into(),
                interval: Duration::from_secs(60),
                count: Some(1),
                batch_size: Some(4),
            },
            None,
        )
        .unwrap();
        let (last, _) = input.read().await.unwrap();
        assert_eq!(last.len(), 1);
        // A partial final batch must not leave downstream buffers waiting
        // for a tick intended for a delivery that will never exist.
        let result = tokio::time::timeout(Duration::from_millis(1), input.read()).await;
        assert!(matches!(result, Ok(Err(Error::EOF))));
    }

    #[tokio::test]
    async fn test_count_with_batch_size() {
        let config = GenerateInputConfig {
            context: String::from("test"),
            interval: Duration::from_millis(100),
            count: Some(3),
            batch_size: Some(2),
        };
        let input = GenerateInput::new(None, config, None).unwrap();

        // First read should succeed (2 messages)
        let (msg_batch, _) = input.read().await.unwrap();
        assert_eq!(msg_batch.len(), 2);

        // Second read returns the partial final batch: the remaining quota
        // (1 row) is emitted instead of dropping it.
        let (msg_batch, _) = input.read().await.unwrap();
        assert_eq!(msg_batch.len(), 1);

        // Third read reports EOF: the quota is spent.
        assert!(matches!(input.read().await, Err(Error::EOF)));
    }

    #[tokio::test]
    async fn test_interval_delay() {
        let config = GenerateInputConfig {
            context: String::from("test"),
            interval: Duration::from_millis(100),
            count: None,
            batch_size: None,
        };
        let input = GenerateInput::new(None, config, None).unwrap();

        // First read should be immediate
        let start = std::time::Instant::now();
        assert!(input.read().await.is_ok());
        assert!(start.elapsed() < Duration::from_millis(50));

        // Second read should wait for interval
        let start = std::time::Instant::now();
        assert!(input.read().await.is_ok());
        assert!(start.elapsed() >= Duration::from_millis(100));
    }

    #[tokio::test]
    async fn test_builder() {
        let config_json = serde_json::json!({
            "context": "test",
            "interval": "100ms",
            "count": 1,
            "batch_size": 1
        });

        let builder = GenerateInputBuilder;
        let input = builder
            .build(
                None,
                &Some(config_json),
                None,
                &Resource {
                    temporary: Default::default(),
                    input_names: RefCell::new(Default::default()),
                },
            )
            .unwrap();

        assert!(input.connect().await.is_ok());
        assert!(input.read().await.is_ok());
        assert!(matches!(input.read().await, Err(Error::EOF)));
    }

    #[tokio::test]
    async fn test_builder_missing_config() {
        let builder = GenerateInputBuilder;
        assert!(matches!(
            builder.build(
                None,
                &None,
                None,
                &Resource {
                    temporary: Default::default(),
                    input_names: RefCell::new(Default::default()),
                },
            ),
            Err(Error::Config(_))
        ));
    }

    use arkflow_core::codec::CodecBuilder;

    fn json_test_codec() -> Arc<dyn Codec> {
        let resource = Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Vec::new()),
        };
        crate::codec::json::JsonCodecBuilder
            .build(None, &None, &resource)
            .unwrap()
    }

    /// A zero batch size is rejected at construction (the schema documents
    /// `minimum: 1`).
    #[tokio::test]
    async fn test_zero_batch_size_rejected() {
        let error = GenerateInput::new(
            None,
            GenerateInputConfig {
                context: "x".to_string(),
                interval: Duration::from_millis(1),
                count: None,
                batch_size: Some(0),
            },
            None,
        )
        .err()
        .expect("zero batch_size must be rejected");
        assert!(error.to_string().contains("batch_size"));
    }

    /// The take-replication read path must equal the per-payload decode
    /// reference (the pre-optimization shape) column by column, row by row —
    /// with the codec on and off, and for single-record AND multi-record
    /// templates (one payload can decode to several rows).
    #[tokio::test]
    async fn test_replication_matches_per_payload_decode() {
        let batch_size = 7;
        let multi_record =
            [r#"{"sensor":"a","value":1}"#, r#"{"sensor":"b","value":2}"#].join("\n");
        let templates = [
            r#"{"sensor":"abc","value":42,"ok":true}"#.to_string(),
            multi_record,
        ];
        for context in &templates {
            let codecs: Vec<Option<Arc<dyn Codec>>> = vec![None, Some(json_test_codec())];
            for codec in codecs {
                let input = GenerateInput::new(
                    Some("gen"),
                    GenerateInputConfig {
                        context: context.to_string(),
                        interval: Duration::from_millis(1),
                        count: None,
                        batch_size: Some(batch_size),
                    },
                    codec.clone(),
                )
                .unwrap();
                let (replicated, _) = input.read().await.unwrap();

                let msgs: Vec<Vec<u8>> = (0..batch_size)
                    .map(|_| context.as_bytes().to_vec())
                    .collect();
                let reference = crate::input::codec_helper::apply_codec_to_payloads(msgs, &codec)
                    .await
                    .unwrap();

                assert_eq!(replicated.len(), reference.len());
                assert_eq!(
                    replicated.schema().as_ref(),
                    reference.schema().as_ref(),
                    "schemas differ for codec={}",
                    codec.is_some()
                );
                let left = replicated.record_batch();
                let right = reference.record_batch();
                for column in 0..left.num_columns() {
                    assert!(
                        left.column(column) == right.column(column),
                        "column {} ({}) differs (codec={})",
                        column,
                        left.schema().field(column).name(),
                        codec.is_some()
                    );
                }
            }
        }
    }
}
