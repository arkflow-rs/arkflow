//! Engine-level codec error isolation (structured-dlq).
//!
//! [`crate::codec::CodecConfig::build`] wraps any codec whose `on_error`
//! policy is not `fail`. The wrapper reproduces the algorithm the `json`
//! codec introduced for its plugin-level `skip`: on a batch failure, decode
//! message by message, keep the survivors, and — under `dlq` — carry each
//! bad message as a marker row (`__arkflow_row_payload` = raw bytes,
//! `__arkflow_row_error` = reason) alongside them. One row per message keeps
//! a Kafka-style row↔message metadata mapping exact, and the source loop
//! splits the marker rows off before the batch enters the graph.

use crate::codec::{Codec, CodecOnError, Decoder, Encoder};
use crate::Bytes;
use crate::Error;
use crate::MessageBatch;
use async_trait::async_trait;
use datafusion::arrow::array::{new_null_array, BinaryArray, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use std::sync::Arc;

/// Raw bytes of a message the codec could not decode (`Binary`).
pub const ROW_PAYLOAD_COLUMN: &str = "__arkflow_row_payload";
/// Decode-failure reason of a marker row (`Utf8`).
pub const ROW_ERROR_COLUMN: &str = "__arkflow_row_error";
/// Optional originating 0-based input row index (`UInt32`) emitted by
/// row-expanding or row-filtering processors alongside [`ROW_ERROR_COLUMN`].
/// The kernel uses this column to look up the exact failing input row for
/// DLQ envelopes, `error_column`, and consecutive-error breaker folding, and
/// strips it before forwarding rows downstream.
pub const ROW_INDEX_COLUMN: &str = "__arkflow_row_index";

/// Wrap a codec with the engine-level decode-error policy.
pub struct ErrorIsolatingCodec {
    inner: Arc<dyn Codec>,
    policy: CodecOnError,
}

impl ErrorIsolatingCodec {
    pub fn new(inner: Arc<dyn Codec>, policy: CodecOnError) -> Self {
        Self { inner, policy }
    }
}

#[async_trait]
impl Encoder for ErrorIsolatingCodec {
    async fn encode(&self, b: MessageBatch) -> Result<Vec<Bytes>, Error> {
        self.inner.encode(b).await
    }
}

#[async_trait]
impl Decoder for ErrorIsolatingCodec {
    async fn decode(&self, payloads: Vec<Bytes>) -> Result<MessageBatch, Error> {
        // Happy path: exactly one codec call, batch unchanged, no marker
        // columns. Only a failure pays for the isolation path.
        match self.inner.decode(payloads.clone()).await {
            Ok(batch) => Ok(batch),
            Err(error) => match self.policy {
                CodecOnError::Fail => Err(error),
                CodecOnError::Drop | CodecOnError::Dlq => self.decode_isolating(payloads).await,
            },
        }
    }
}

impl ErrorIsolatingCodec {
    async fn decode_isolating(&self, payloads: Vec<Bytes>) -> Result<MessageBatch, Error> {
        let mut bad: Vec<(&Bytes, String)> = Vec::new();
        let mut first_error = None;
        // Classify: try each message individually to find the bad ones.
        let mut survivor_indices: Vec<usize> = Vec::new();
        for (index, payload) in payloads.iter().enumerate() {
            match self.inner.decode(vec![payload.clone()]).await {
                Ok(_) => survivor_indices.push(index),
                Err(error) => {
                    tracing::warn!(
                        index,
                        bytes = payload.len(),
                        %error,
                        "codec isolation: skipping message"
                    );
                    bad.push((payload, error.to_string()));
                    first_error.get_or_insert(error);
                }
            }
        }
        let survivors: Vec<Bytes> = survivor_indices
            .iter()
            .map(|&index| payloads[index].clone())
            .collect();

        // Decode the survivors TOGETHER in one call: shared schema inference
        // means Int64+Float64 widen to Float64 exactly like the fail path,
        // instead of colliding as separately inferred schemas (the old skip
        // behavior). Fall back to per-message merge only when the group
        // decode also fails.
        let mut good: Vec<RecordBatch> = Vec::new();
        if !survivors.is_empty() {
            match self.inner.decode(survivors.clone()).await {
                Ok(batch) => {
                    let batch: RecordBatch = batch.into();
                    if batch.num_rows() > 0 {
                        good.push(batch);
                    }
                }
                Err(_) => {
                    // The group decode still fails: decode each survivor
                    // individually and merge via the union projection.
                    for payload in &survivors {
                        match self.inner.decode(vec![payload.clone()]).await {
                            Ok(batch) => {
                                let batch: RecordBatch = batch.into();
                                if batch.num_rows() > 0 {
                                    good.push(batch);
                                }
                            }
                            Err(error) => {
                                tracing::warn!(
                                    bytes = payload.len(),
                                    %error,
                                    "codec isolation: survivor group-decode fallback failed"
                                );
                            }
                        }
                    }
                }
            }
        }

        if self.policy == CodecOnError::Drop {
            // Drop keeps the plugin contract: an all-bad batch is an error,
            // never an empty batch.
            if good.is_empty() {
                return Err(first_error.unwrap_or_else(|| {
                    Error::Process("codec decode: all messages failed".into())
                }));
            }
            let merged = crate::batch_merge::normalize_and_concat(&good)?;
            return Ok(MessageBatch::new_arrow(merged));
        }

        // Dlq: marker rows ride the decoded batch; good rows carry nulls in
        // the two marker columns.
        let base = if good.is_empty() {
            None
        } else {
            Some(crate::batch_merge::normalize_and_concat(&good)?)
        };
        let marker_schema = |data_fields: Vec<Field>| -> Schema {
            let mut fields = data_fields;
            fields.push(Field::new(ROW_PAYLOAD_COLUMN, DataType::Binary, true));
            fields.push(Field::new(ROW_ERROR_COLUMN, DataType::Utf8, true));
            Schema::new(fields)
        };
        let count = bad.len();
        let marker_batch = match &base {
            Some(base) => {
                // Data fields MUST be nullable here: the marker carries
                // all-null data columns and Arrow rejects nulls in a
                // non-nullable field.
                let schema = marker_schema(
                    base.schema()
                        .fields()
                        .iter()
                        .map(|field| field.as_ref().clone().with_nullable(true))
                        .collect(),
                );
                let mut columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = base
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| new_null_array(field.data_type(), count))
                    .collect();
                columns.push(Arc::new(BinaryArray::from_iter(
                    bad.iter().map(|(payload, _)| Some(payload.as_slice())),
                )));
                columns.push(Arc::new(StringArray::from_iter(
                    bad.iter().map(|(_, reason)| Some(reason.as_str())),
                )));
                RecordBatch::try_new(Arc::new(schema), columns)
                    .map_err(|error| Error::Process(format!("codec isolation: {error}")))?
            }
            None => {
                // Every message failed: a marker-only batch. The source loop
                // routes all of it to the DLQ.
                let schema = marker_schema(Vec::new());
                let columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = vec![
                    Arc::new(BinaryArray::from_iter(
                        bad.iter().map(|(payload, _)| Some(payload.as_slice())),
                    )),
                    Arc::new(StringArray::from_iter(
                        bad.iter().map(|(_, reason)| Some(reason.as_str())),
                    )),
                ];
                RecordBatch::try_new(Arc::new(schema), columns)
                    .map_err(|error| Error::Process(format!("codec isolation: {error}")))?
            }
        };

        let Some(base) = base else {
            return Ok(MessageBatch::new_arrow(marker_batch));
        };
        // Widen the good batch with null marker columns and merge both parts
        // through the union projection (fields become nullable there).
        let schema = marker_schema(
            base.schema()
                .fields()
                .iter()
                .map(|field| field.as_ref().clone())
                .collect(),
        );
        let mut columns: Vec<Arc<dyn datafusion::arrow::array::Array>> =
            (0..base.schema().fields().len())
                .map(|index| base.column(index).clone())
                .collect();
        columns.push(Arc::new(BinaryArray::from_iter(std::iter::repeat_n(
            None::<&[u8]>,
            base.num_rows(),
        ))));
        columns.push(Arc::new(StringArray::from_iter(std::iter::repeat_n(
            None::<&str>,
            base.num_rows(),
        ))));
        let good_widened = RecordBatch::try_new(Arc::new(schema.clone()), columns)
            .map_err(|error| Error::Process(format!("codec isolation: {error}")))?;
        let (union_schema, projected) =
            crate::batch_merge::normalize_to_union(&[good_widened, marker_batch])?;
        let merged = datafusion::arrow::compute::concat_batches(&union_schema, &projected)
            .map_err(|error| Error::Process(format!("codec isolation: {error}")))?;
        Ok(MessageBatch::new_arrow(merged))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Array;
    use datafusion::arrow::array::Int64Array;

    /// A test codec: a payload containing `bad` fails; every payload must
    /// decode to exactly one row with column `v` = its first byte.
    struct CountingCodec {
        calls: std::sync::atomic::AtomicUsize,
    }

    impl CountingCodec {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                calls: std::sync::atomic::AtomicUsize::new(0),
            })
        }
    }

    #[async_trait]
    impl Encoder for CountingCodec {
        async fn encode(&self, _b: MessageBatch) -> Result<Vec<Bytes>, Error> {
            Err(Error::Process("test codec does not encode".into()))
        }
    }

    #[async_trait]
    impl Decoder for CountingCodec {
        async fn decode(&self, b: Vec<Bytes>) -> Result<MessageBatch, Error> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if b.iter()
                .any(|payload| payload.windows(3).any(|window| window == b"bad"))
            {
                return Err(Error::Process("malformed payload".into()));
            }
            let values: Int64Array = b
                .iter()
                .map(|payload| Some(payload.first().copied().unwrap_or(0) as i64))
                .collect();
            let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, true)]));
            let batch = RecordBatch::try_new(schema, vec![Arc::new(values)]).expect("test batch");
            Ok(MessageBatch::new_arrow(batch))
        }
    }

    fn payload(byte: u8) -> Bytes {
        vec![byte]
    }

    fn bad_payload() -> Bytes {
        b"bad".to_vec()
    }

    fn column_i64(batch: &MessageBatch, name: &str) -> Vec<Option<i64>> {
        let record: &RecordBatch = batch.record_batch();
        let array = record
            .column_by_name(name)
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .expect("column");
        (0..array.len())
            .map(|index| {
                if array.is_null(index) {
                    None
                } else {
                    Some(array.value(index))
                }
            })
            .collect()
    }

    #[tokio::test]
    async fn happy_path_is_one_call_without_marker_columns() {
        let inner = CountingCodec::new();
        let wrapper = ErrorIsolatingCodec::new(inner.clone(), CodecOnError::Dlq);
        let batch = wrapper
            .decode(vec![payload(1), payload(2), payload(3)])
            .await
            .unwrap();
        assert_eq!(batch.len(), 3);
        let record: &RecordBatch = batch.record_batch();
        assert!(record.column_by_name(ROW_PAYLOAD_COLUMN).is_none());
        assert!(record.column_by_name(ROW_ERROR_COLUMN).is_none());
        assert_eq!(
            inner.calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "happy path must call the codec exactly once"
        );
    }

    #[tokio::test]
    async fn dlq_mixed_batch_carries_marker_rows() {
        let wrapper = ErrorIsolatingCodec::new(CountingCodec::new(), CodecOnError::Dlq);
        let batch = wrapper
            .decode(vec![payload(1), bad_payload(), payload(3)])
            .await
            .unwrap();
        // The whole-batch decode failed, so the survivors are the two good
        // messages decoded individually + 1 marker row.
        assert_eq!(batch.len(), 3, "2 good rows + 1 marker row");
        assert_eq!(column_i64(&batch, "v"), vec![Some(1), Some(3), None]);
        let record: &RecordBatch = batch.record_batch();
        let payloads = record
            .column_by_name(ROW_PAYLOAD_COLUMN)
            .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
            .expect("payload column");
        assert_eq!(payloads.value(2), b"bad");
        assert!(payloads.is_null(0));
        assert!(payloads.is_null(1));
        let errors = record
            .column_by_name(ROW_ERROR_COLUMN)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .expect("error column");
        assert!(errors.value(2).contains("malformed payload"));
        assert!(errors.is_null(0));
        assert!(errors.is_null(1));
    }

    #[tokio::test]
    async fn dlq_all_bad_returns_marker_only_batch() {
        let wrapper = ErrorIsolatingCodec::new(CountingCodec::new(), CodecOnError::Dlq);
        let batch = wrapper
            .decode(vec![bad_payload(), bad_payload()])
            .await
            .unwrap();
        assert_eq!(batch.len(), 2);
        let record: &RecordBatch = batch.record_batch();
        assert!(record.column_by_name(ROW_PAYLOAD_COLUMN).is_some());
        assert!(record.column_by_name(ROW_ERROR_COLUMN).is_some());
    }

    #[tokio::test]
    async fn drop_mixed_batch_discards_bad_messages() {
        let wrapper = ErrorIsolatingCodec::new(CountingCodec::new(), CodecOnError::Drop);
        let batch = wrapper
            .decode(vec![payload(1), bad_payload(), payload(3)])
            .await
            .unwrap();
        assert_eq!(batch.len(), 2);
        let record: &RecordBatch = batch.record_batch();
        assert!(record.column_by_name(ROW_PAYLOAD_COLUMN).is_none());
    }

    #[tokio::test]
    async fn drop_all_bad_returns_the_decode_error() {
        let wrapper = ErrorIsolatingCodec::new(CountingCodec::new(), CodecOnError::Drop);
        let error = wrapper
            .decode(vec![bad_payload(), bad_payload()])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("malformed payload"), "{error}");
    }

    #[tokio::test]
    async fn fail_policy_keeps_the_batch_error_unchanged() {
        let wrapper = ErrorIsolatingCodec::new(CountingCodec::new(), CodecOnError::Fail);
        let error = wrapper
            .decode(vec![payload(1), bad_payload()])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("malformed payload"), "{error}");
    }

    #[tokio::test]
    async fn heterogeneous_good_rows_merge_through_the_union_schema() {
        // A codec whose good messages infer different schemas (one row has an
        // extra column) must merge through the union projection.
        struct ShapedCodec;
        #[async_trait]
        impl Encoder for ShapedCodec {
            async fn encode(&self, _b: MessageBatch) -> Result<Vec<Bytes>, Error> {
                Err(Error::Process("test codec does not encode".into()))
            }
        }
        #[async_trait]
        impl Decoder for ShapedCodec {
            async fn decode(&self, b: Vec<Bytes>) -> Result<MessageBatch, Error> {
                if b.len() > 1 {
                    return Err(Error::Process("force isolation".into()));
                }
                let extra = b[0].first() == Some(&9);
                let mut fields = vec![Field::new("v", DataType::Int64, true)];
                let mut columns: Vec<Arc<dyn datafusion::arrow::array::Array>> =
                    vec![Arc::new(Int64Array::from(vec![Some(1)]))];
                if extra {
                    fields.push(Field::new("tag", DataType::Utf8, true));
                    columns.push(Arc::new(StringArray::from(vec![Some("x")])));
                }
                let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
                    .expect("test batch");
                Ok(MessageBatch::new_arrow(batch))
            }
        }
        let wrapper = ErrorIsolatingCodec::new(Arc::new(ShapedCodec), CodecOnError::Drop);
        let batch = wrapper.decode(vec![payload(1), payload(9)]).await.unwrap();
        assert_eq!(batch.len(), 2);
        let record: &RecordBatch = batch.record_batch();
        // Union schema keeps both columns; the missing one null-fills.
        assert!(record.column_by_name("tag").is_some());
        assert_eq!(column_i64(&batch, "v"), vec![Some(1), Some(1)]);
    }
}
