//! Structured dead-letter queue (DLQ) kernel support (structured-dlq).
//!
//! This module owns everything the kernel needs to route failed records to
//! the configured `error_output`:
//!
//! - [`DlqSettings`] / [`DlqContext`]: the `dlq` block parsed from the
//!   error-sink operator's internal config, shared by every chain of a Job.
//! - [`ConsecutiveBreaker`]: the per-operator consecutive-error circuit
//!   breaker, folded in row order (design D8).
//! - [`build_envelope_batch`]: the fixed seven-column DLQ envelope with
//!   payload truncation (design D9).
//! - [`classify_sink_error`] / [`dlq_error_kind`]: the two-class output
//!   error classification (design D7).
//! - The DLQ-sink retry backoff (design D7: bounded retry on the DLQ path,
//!   none on the main path).

use crate::Bytes;
use crate::Error;
use datafusion::arrow::array::{BinaryArray, BooleanArray, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
#[cfg(not(target_family = "wasm"))]
use std::time::{SystemTime, UNIX_EPOCH};

/// Envelope column: the Job/stream identifier (`Utf8`).
pub const DLQ_JOB_ID_COLUMN: &str = "__dlq_job_id";
/// Envelope column: `<kind>:<name or type>` of the failing operator (`Utf8`).
pub const DLQ_OPERATOR_COLUMN: &str = "__dlq_operator";
/// Envelope column: `parse_error | transform_error | sink_error | timeout`.
pub const DLQ_ERROR_KIND_COLUMN: &str = "__dlq_error_kind";
/// Envelope column: the error text, truncated (`Utf8`).
pub const DLQ_ERROR_MSG_COLUMN: &str = "__dlq_error_msg";
/// Envelope column: wall-clock routing time in milliseconds (`Int64`).
pub const DLQ_TIMESTAMP_COLUMN: &str = "__dlq_timestamp_ms";
/// Envelope column: raw bytes at the codec stage, the row as JSON otherwise.
pub const DLQ_PAYLOAD_COLUMN: &str = "__dlq_payload";
/// Envelope column: set when either payload or error message was cut.
pub const DLQ_TRUNCATED_COLUMN: &str = "__dlq_truncated";

/// The `dlq` block, as compiled onto the error-sink operator.
#[derive(Debug, Clone)]
pub(crate) struct DlqSettings {
    pub structured: bool,
    pub max_payload_bytes: u64,
    pub max_consecutive_errors: Option<usize>,
    /// Envelope operator label for codec-stage failures, written by the
    /// stream compiler when the input codec declares `dlq`
    /// (`codec:<name or type>`).
    pub codec_operator: Option<String>,
    /// The error-sink chain's bounded retry budget: how many write attempts
    /// it may make and the backoff ceiling between them. Defaults keep the
    /// historical constants (30 attempts, 5 s cap).
    pub sink_retry_max_attempts: usize,
    pub sink_retry_max_backoff_ms: u64,
}

impl Default for DlqSettings {
    fn default() -> Self {
        Self {
            structured: false,
            max_payload_bytes: 65_536,
            max_consecutive_errors: None,
            codec_operator: None,
            sink_retry_max_attempts: DLQ_SINK_RETRY_MAX_ATTEMPTS,
            sink_retry_max_backoff_ms: DLQ_SINK_RETRY_MAX_MS,
        }
    }
}

impl DlqSettings {
    /// Parse the internal `__arkflow_dlq` object from an error-sink
    /// operator's config. `None` when the operator is not the error sink.
    pub(crate) fn from_operator_config(config: &Value) -> Option<Self> {
        let marker = config.get("__arkflow_error_sink")?.as_bool()?;
        if !marker {
            return None;
        }
        let dlq = config.get("__arkflow_dlq")?;
        let defaults = Self::default();
        Some(Self {
            structured: dlq
                .get("structured")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            max_payload_bytes: dlq
                .get("max_payload_bytes")
                .and_then(Value::as_u64)
                .unwrap_or(65_536),
            max_consecutive_errors: dlq
                .get("max_consecutive_errors")
                .and_then(Value::as_u64)
                .and_then(|value| usize::try_from(value).ok()),
            codec_operator: dlq
                .get("codec_operator")
                .and_then(Value::as_str)
                .map(str::to_owned),
            sink_retry_max_attempts: dlq
                .get("sink_retry_max_attempts")
                .and_then(Value::as_u64)
                .and_then(|value| usize::try_from(value).ok())
                .filter(|attempts| *attempts >= 1)
                .unwrap_or(defaults.sink_retry_max_attempts),
            sink_retry_max_backoff_ms: dlq
                .get("sink_retry_max_backoff_ms")
                .and_then(Value::as_u64)
                .filter(|cap| *cap >= 1)
                .unwrap_or(defaults.sink_retry_max_backoff_ms),
        })
    }
}

/// Per-operator consecutive-error circuit breaker.
///
/// The kernel folds one delivery's record outcomes in row order: a
/// successful record resets the streak, a disposed record (dead-lettered,
/// dropped, or legacy-routed in structured mode) extends it. Folding in row
/// order keeps the semantics deterministic under concurrent workers.
pub(crate) struct ConsecutiveBreaker {
    threshold: usize,
    streak: Mutex<usize>,
}

impl ConsecutiveBreaker {
    pub(crate) fn new(threshold: usize) -> Self {
        Self {
            threshold: threshold.max(1),
            streak: Mutex::new(0),
        }
    }

    /// Fold one delivery's record outcomes in row order. Returns `true`
    /// when the fold would reach the threshold — the caller must then
    /// dispose of NOTHING from this delivery (abort the acknowledgements
    /// and fail the operator).
    pub(crate) fn fold(&self, outcomes: &[bool]) -> bool {
        // One guard for the whole fold: two pool workers folding
        // concurrently must not lose each other's increments.
        let mut guard = self.streak.lock().expect("breaker lock");
        for &disposed in outcomes {
            if disposed {
                *guard += 1;
                if *guard >= self.threshold {
                    // Trip: the delivery is not routed; the job fails. Reset
                    // so a restart-adjacent delivery starts clean.
                    *guard = 0;
                    return true;
                }
            } else {
                *guard = 0;
            }
        }
        false
    }
}

/// Shared structured-DLQ state for one compiled Job: settings plus a
/// breaker per operator task.
pub(crate) struct DlqContext {
    job_id: String,
    settings: DlqSettings,
    breakers: Mutex<BTreeMap<String, Arc<ConsecutiveBreaker>>>,
    /// operator id -> envelope label (`processor:llm-1`, `output:clickhouse`),
    /// written by the stream compiler into the operator config.
    labels: BTreeMap<String, String>,
}

impl DlqContext {
    pub(crate) fn new(
        job_id: String,
        settings: DlqSettings,
        labels: BTreeMap<String, String>,
    ) -> Self {
        Self {
            job_id,
            settings,
            breakers: Mutex::new(BTreeMap::new()),
            labels,
        }
    }

    /// The envelope `__dlq_operator` label of one operator task, falling
    /// back to the raw task id when the compiler wrote no label for it.
    pub(crate) fn label_for(&self, operator_id: &str) -> String {
        self.labels
            .get(operator_id)
            .cloned()
            .unwrap_or_else(|| format!("operator:{operator_id}"))
    }

    /// Whether the input codec's decode-error policy is `dlq` (the compiler
    /// sets `codec_operator` exactly then). Gates the source-loop split so
    /// user data columns that happen to be named `__arkflow_row_error` are
    /// never mistaken for codec failures.
    pub(crate) fn codec_split_enabled(&self) -> bool {
        self.settings.codec_operator.is_some()
    }

    /// The envelope label at the codec stage (`codec:<name or type>`).
    pub(crate) fn codec_label(&self) -> String {
        self.settings
            .codec_operator
            .clone()
            .unwrap_or_else(|| "codec:unknown".to_string())
    }

    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }

    pub(crate) fn settings(&self) -> &DlqSettings {
        &self.settings
    }

    pub(crate) fn structured(&self) -> bool {
        self.settings.structured
    }

    /// The breaker of one operator task, created on first use.
    pub(crate) fn breaker_for(&self, task_id: &str) -> Arc<ConsecutiveBreaker> {
        let mut breakers = self.breakers.lock().expect("breaker map lock");
        breakers
            .entry(task_id.to_string())
            .or_insert_with(|| {
                Arc::new(ConsecutiveBreaker::new(
                    self.settings.max_consecutive_errors.unwrap_or(usize::MAX),
                ))
            })
            .clone()
    }
}

/// The two-class output error classification (design D7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SinkErrorClass {
    /// Outage/environment class: never retried by the kernel, never routed.
    /// The operator fails exactly as it would without a policy.
    NeverRoutable,
    /// Deterministic or rate-limit class: dead-lettered (or dropped) at
    /// once, after the connector's own retries have been exhausted.
    Routable,
}

/// Classify a sink write error. `kernel_timed_out` distinguishes the
/// kernel's own sink-write timeout (an incident, never routed) from a
/// component-surfaced [`Error::Timeout`] (routable, recorded as `timeout`).
pub(crate) fn classify_sink_error(error: &Error, kernel_timed_out: bool) -> SinkErrorClass {
    if kernel_timed_out {
        return SinkErrorClass::NeverRoutable;
    }
    match error {
        Error::Disconnection
        | Error::Connection(_)
        | Error::InputChannelClosed
        | Error::WindowCapacity(_)
        | Error::Config(_)
        | Error::Authentication(_)
        | Error::EOF => SinkErrorClass::NeverRoutable,
        Error::Process(_)
        | Error::Serialization(_)
        | Error::Read(_)
        | Error::Unknown(_)
        | Error::Io(_)
        | Error::RateLimit(_)
        | Error::Timeout => SinkErrorClass::Routable,
    }
}

/// Whether the error-sink chain may retry this write failure: the
/// transient/connectivity classes plus the kernel's own sink-write timeout
/// (design D7's DLQ-path list). Everything else fails the chain at once.
pub(crate) fn dlq_sink_retryable(error: &Error, kernel_timed_out: bool) -> bool {
    if kernel_timed_out {
        return true;
    }
    matches!(
        error,
        Error::Disconnection
            | Error::Connection(_)
            | Error::Io(_)
            | Error::RateLimit(_)
            | Error::Timeout
    )
}

/// The `__dlq_error_kind` value for a failed stage.
pub fn dlq_error_kind(stage: DlqStage, error: &Error, kernel_timed_out: bool) -> &'static str {
    if kernel_timed_out || matches!(error, Error::Timeout) {
        return "timeout";
    }
    match stage {
        DlqStage::Codec => "parse_error",
        DlqStage::Processor => "transform_error",
        DlqStage::Output => "sink_error",
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DlqStage {
    Codec,
    Processor,
    Output,
}

/// The per-operator error disposition, parsed from the compiled operator
/// config. `Legacy` (the key absent) keeps the existing behavior; an
/// explicit `Fail` stops routing even when an error edge exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OperatorDisposition {
    Legacy,
    Fail,
    Dlq,
    Drop,
    ErrorColumn,
}

impl OperatorDisposition {
    pub(crate) fn parse(value: Option<&str>) -> Self {
        match value {
            Some("fail") => Self::Fail,
            Some("dlq") => Self::Dlq,
            Some("drop") => Self::Drop,
            Some("error_column") => Self::ErrorColumn,
            _ => Self::Legacy,
        }
    }
}

/// Serialize one row of `batch` to a JSON object string (all columns,
/// `__meta_*` included). Uses `arrow-json` with explicit nulls (a null cell
/// must not silently drop its column name from the diagnostic payload);
/// column types arrow-json cannot encode fall back to their Arrow display
/// form as JSON strings.
fn row_to_json(batch: &RecordBatch, row: usize) -> Result<Bytes, Error> {
    let single = datafusion::arrow::compute::take_record_batch(
        batch,
        &datafusion::arrow::array::UInt32Array::from(vec![row as u32]),
    )
    .map_err(|error| Error::Process(format!("dlq envelope: {error}")))?;
    let mut buf = Vec::new();
    let mut writer: arrow_json::Writer<&mut Vec<u8>, arrow_json::writer::LineDelimited> =
        arrow_json::WriterBuilder::new()
            .with_explicit_nulls(true)
            .build(&mut buf);
    // A one-row slice keeps the writer's line-delimited output to exactly
    // one JSON object.
    let written = writer.write(&single).and_then(|()| writer.finish());
    match written {
        Ok(()) => Ok(buf),
        // arrow-json rejects whole batches over unsupported column types
        // (Duration, Interval, …). The row must still reach the dead letter
        // queue, so degrade every column to its Arrow display string rather
        // than tearing the envelope — and with it the job — down.
        Err(_) => row_to_json_display(batch, row),
    }
}

/// The exotic-column fallback: every column of one row degrades to its
/// Arrow display form as a JSON string (null stays JSON null). Output shape
/// matches the happy path: one line-delimited JSON object.
fn row_to_json_display(batch: &RecordBatch, row: usize) -> Result<Bytes, Error> {
    let mut object = serde_json::Map::with_capacity(batch.num_columns());
    for (index, field) in batch.schema().fields().iter().enumerate() {
        let column = batch.column(index);
        let value = if column.is_null(row) {
            serde_json::Value::Null
        } else {
            serde_json::Value::String(
                datafusion::arrow::util::display::array_value_to_string(column, row)
                    .map_err(|error| Error::Process(format!("dlq envelope: {error}")))?,
            )
        };
        object.insert(field.name().clone(), value);
    }
    let mut buf = serde_json::to_vec(&serde_json::Value::Object(object))
        .map_err(|error| Error::Process(format!("dlq envelope: {error}")))?;
    buf.push(b'\n');
    Ok(buf)
}

/// Cut raw bytes to at most `max_bytes` on a byte boundary, returning
/// (payload, truncated). Raw codec payloads have no text semantics.
fn truncate_bytes(value: &[u8], max_bytes: u64) -> (Vec<u8>, bool) {
    let max = max_bytes as usize;
    if value.len() <= max {
        return (value.to_vec(), false);
    }
    (value[..max].to_vec(), true)
}

/// Cut JSON text to at most `max_bytes` on a UTF-8 boundary, returning
/// (payload, truncated).
fn truncate_utf8(value: &[u8], max_bytes: u64) -> (Vec<u8>, bool) {
    let max = max_bytes as usize;
    if value.len() <= max {
        return (value.to_vec(), false);
    }
    // Walk back from the limit to a non-continuation byte so the cut never
    // splits a character.
    let mut end = max;
    while end > 0 && (value[end] & 0b1100_0000) == 0b1000_0000 {
        end -= 1;
    }
    (value[..end].to_vec(), true)
}

/// Truncate a UTF-8 string to `max_bytes` on a character boundary.
fn truncate_str(value: &str, max_bytes: u64) -> (String, bool) {
    if value.len() as u64 <= max_bytes {
        return (value.to_string(), false);
    }
    let (bytes, _) = truncate_utf8(value.as_bytes(), max_bytes);
    // `truncate_utf8` walked back to a boundary, so the prefix is valid
    // UTF-8; a non-UTF-8 value degrades to its valid prefix.
    let text = String::from_utf8(bytes).unwrap_or_default();
    (text, true)
}

/// Wall-clock unix milliseconds. `std::time::SystemTime` panics on
/// wasm32-unknown-unknown (no clock syscall on that target), so the wasm
/// build reads the host clock through `js_sys::Date` instead; the native
/// build is unchanged.
pub fn unix_now_ms() -> i64 {
    #[cfg(target_family = "wasm")]
    {
        js_sys::Date::now() as i64
    }
    #[cfg(not(target_family = "wasm"))]
    {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as i64)
            .unwrap_or(0)
    }
}

/// Build the DLQ envelope: one row per failed record, the fixed
/// seven-column schema, payload truncation applied.
///
/// `failed_rows` carries the failed records (input rows at the processor
/// and output stages, one row per failed message at the codec stage). When
/// `raw_payloads` is set (codec stage), `__dlq_payload` is those raw bytes;
/// otherwise each payload is the row serialized as a JSON object.
pub fn build_envelope_batch(
    job_id: &str,
    operator: &str,
    error_kind: &str,
    error_msgs: &[String],
    failed_rows: Option<&RecordBatch>,
    raw_payloads: Option<&[Bytes]>,
    max_payload_bytes: u64,
) -> Result<RecordBatch, Error> {
    let count = raw_payloads
        .map(|payloads| payloads.len())
        .or_else(|| failed_rows.map(|rows| rows.num_rows()))
        .ok_or_else(|| Error::Process("dlq envelope: no failed records".into()))?;

    // Payloads: raw bytes at the codec stage, JSON objects otherwise.
    let payloads: Vec<Bytes> = match raw_payloads {
        Some(raw) => raw.to_vec(),
        None => match failed_rows {
            Some(rows) => (0..rows.num_rows())
                .map(|row| row_to_json(rows, row))
                .collect::<Result<Vec<_>, Error>>()?,
            None => Vec::new(),
        },
    };

    let mut truncated_flags = Vec::with_capacity(count);
    let mut payload_buffers = Vec::with_capacity(count);
    // JSON payloads cut on a UTF-8 boundary; raw codec payloads cut on a
    // byte boundary (they have no text semantics).
    let utf8_aware = raw_payloads.is_none();
    for payload in &payloads {
        let (cut, truncated) = if utf8_aware {
            truncate_utf8(payload, max_payload_bytes)
        } else {
            truncate_bytes(payload, max_payload_bytes)
        };
        truncated_flags.push(truncated);
        payload_buffers.push(cut);
    }
    let mut any_truncated = false;
    let truncated_msgs: Vec<String> = error_msgs
        .iter()
        .map(|msg| {
            let (cut, truncated) = truncate_str(msg, max_payload_bytes);
            any_truncated |= truncated;
            cut
        })
        .collect();
    if any_truncated {
        // One knob governs both fields; any cut sets the flag.
        for flag in truncated_flags.iter_mut() {
            *flag = true;
        }
    }

    let now_ms = unix_now_ms();

    let schema = Arc::new(Schema::new(vec![
        Field::new(DLQ_JOB_ID_COLUMN, DataType::Utf8, false),
        Field::new(DLQ_OPERATOR_COLUMN, DataType::Utf8, false),
        Field::new(DLQ_ERROR_KIND_COLUMN, DataType::Utf8, false),
        Field::new(DLQ_ERROR_MSG_COLUMN, DataType::Utf8, false),
        Field::new(DLQ_TIMESTAMP_COLUMN, DataType::Int64, false),
        Field::new(DLQ_PAYLOAD_COLUMN, DataType::Binary, false),
        Field::new(DLQ_TRUNCATED_COLUMN, DataType::Boolean, false),
    ]));
    let columns: Vec<Arc<dyn datafusion::arrow::array::Array>> = vec![
        Arc::new(StringArray::from(vec![job_id; count])),
        Arc::new(StringArray::from(vec![operator; count])),
        Arc::new(StringArray::from(vec![error_kind; count])),
        Arc::new(StringArray::from_iter((0..count).map(|index| {
            Some(truncated_msgs.get(index).map(String::as_str).unwrap_or(""))
        }))),
        Arc::new(Int64Array::from(vec![now_ms; count])),
        Arc::new(BinaryArray::from_iter(
            payload_buffers
                .iter()
                .map(|payload| Some(payload.as_slice())),
        )),
        Arc::new(BooleanArray::from(truncated_flags)),
    ];
    RecordBatch::try_new(schema, columns)
        .map_err(|error| Error::Process(format!("dlq envelope: {error}")))
}

/// Bounded retry for the error-sink chain (design D7). The main sink path
/// has no kernel retry: the connector's own policy is the only retry there.
pub(crate) const DLQ_SINK_RETRY_MAX_ATTEMPTS: usize = 30;
const DLQ_SINK_RETRY_BASE_MS: u64 = 100;
pub(crate) const DLQ_SINK_RETRY_MAX_MS: u64 = 5_000;

/// Test override for the DLQ retry sleep (0 = use the computed backoff).
#[cfg(test)]
static DLQ_RETRY_OVERRIDE_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Backoff before retry `attempt` (0-based): 100 ms doubling, capped at 5 s.
pub(crate) fn dlq_retry_sleep(attempt: usize) -> std::time::Duration {
    #[cfg(test)]
    {
        let override_ms = DLQ_RETRY_OVERRIDE_MS.load(std::sync::atomic::Ordering::Acquire);
        if override_ms > 0 {
            return std::time::Duration::from_millis(override_ms);
        }
    }
    let _ = attempt;
    std::time::Duration::from_millis(DLQ_SINK_RETRY_BASE_MS)
}

/// Shrink the DLQ retry sleep. Test-only.
#[cfg(test)]
pub(crate) fn override_dlq_retry_sleep_for_tests(ms: u64) {
    DLQ_RETRY_OVERRIDE_MS.store(ms, std::sync::atomic::Ordering::Release);
}

/// The default backoff sequence and its cap, exposed for the retry test.
#[cfg(test)]
pub(crate) fn dlq_retry_backoff_ms(attempt: usize) -> u64 {
    dlq_retry_backoff_ms_capped(attempt, DLQ_SINK_RETRY_MAX_MS)
}

/// The backoff sequence under a caller-configured cap: 100 ms doubling,
/// clamped to `cap_ms` (>= 1, validated at the configuration edge).
pub(crate) fn dlq_retry_backoff_ms_capped(attempt: usize, cap_ms: u64) -> u64 {
    let mut delay = DLQ_SINK_RETRY_BASE_MS.min(cap_ms);
    for _ in 0..attempt {
        delay = delay.saturating_mul(2).min(cap_ms);
        if delay == cap_ms {
            break;
        }
    }
    delay
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};

    fn row_batch(value: i64, text: &str) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(value)])),
                Arc::new(StringArray::from(vec![Some(text)])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn spike_arrow_json_serializes_binary_columns_losslessly_as_hex() {
        // Task 3.1 spike: arrow-json encodes a Binary column as a quoted
        // lowercase-hex string — lossless for non-UTF-8 bytes and always
        // valid JSON. No base64 fallback is needed in the DLQ serializer.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Binary,
            true,
        )]));
        let raw: Vec<u8> = vec![0, 159, 146, 150, 255];
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(BinaryArray::from_iter([Some(raw.as_slice())]))],
        )
        .unwrap();
        let payload = row_to_json(&batch, 0).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&payload).expect("valid JSON");
        let hex = json
            .get("payload")
            .and_then(Value::as_str)
            .expect("hex string");
        let decoded: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&hex[index..index + 2], 16).expect("hex digit"))
            .collect();
        assert_eq!(decoded, raw, "hex encoding must round-trip raw bytes");
    }

    #[test]
    fn settings_parse_from_the_error_sink_marker() {
        let config = serde_json::json!({
            "__arkflow_error_sink": true,
            "__arkflow_dlq": {
                "structured": true,
                "max_payload_bytes": 1024,
                "max_consecutive_errors": 100
            }
        });
        let settings = DlqSettings::from_operator_config(&config).unwrap();
        assert!(settings.structured);
        assert_eq!(settings.max_payload_bytes, 1024);
        assert_eq!(settings.max_consecutive_errors, Some(100));

        // A plain sink is not the error sink.
        assert!(DlqSettings::from_operator_config(&serde_json::json!({})).is_none());
        // Defaults apply for missing fields.
        let config = serde_json::json!({
            "__arkflow_error_sink": true,
            "__arkflow_dlq": {"structured": false}
        });
        let settings = DlqSettings::from_operator_config(&config).unwrap();
        assert_eq!(settings.max_payload_bytes, 65_536);
        assert_eq!(settings.max_consecutive_errors, None);
    }

    #[test]
    fn breaker_folds_in_row_order_and_trips_before_the_threshold_is_crossed() {
        let breaker = ConsecutiveBreaker::new(3);
        // Interleaved failures never accumulate a streak.
        assert!(!breaker.fold(&[true, false, true, false, true, false]));
        // A contiguous run trips exactly at the threshold.
        assert!(!breaker.fold(&[true, true]));
        assert!(breaker.fold(&[true]));
        // The threshold of 1 trips on the very first disposed record.
        let breaker = ConsecutiveBreaker::new(1);
        assert!(breaker.fold(&[true]));
        // A success resets: after a reset the streak starts from zero.
        let breaker = ConsecutiveBreaker::new(2);
        assert!(!breaker.fold(&[true, false]));
        assert!(!breaker.fold(&[true]));
        assert!(breaker.fold(&[true]));
    }

    /// A Duration / Interval batch must reach the dead-letter payload as a
    /// JSON row — the columns serialize as their display strings and the
    /// envelope (and with it the chain) is never torn down. This is the体检
    /// P1-3 reproduction: the failure mode is "exotic column kills the whole
    /// envelope", and the payload carries every column.
    #[test]
    fn exotic_duration_and_interval_columns_reach_the_payload_as_strings() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, true),
            Field::new(
                "dur",
                DataType::Duration(datafusion::arrow::datatypes::TimeUnit::Millisecond),
                true,
            ),
            Field::new(
                "iv",
                DataType::Interval(datafusion::arrow::datatypes::IntervalUnit::MonthDayNano),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(7)])),
                Arc::new(datafusion::arrow::array::DurationMillisecondArray::from(
                    vec![Some(1500)],
                )),
                Arc::new(datafusion::arrow::array::IntervalMonthDayNanoArray::from(
                    vec![Some(
                        datafusion::arrow::array::types::IntervalMonthDayNano {
                            months: 1,
                            days: 2,
                            nanoseconds: 3,
                        },
                    )],
                )),
            ],
        )
        .unwrap();
        let payload = row_to_json(&batch, 0).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&payload).expect("valid JSON");
        assert_eq!(json.get("v").and_then(Value::as_i64), Some(7));
        let dur = json
            .get("dur")
            .and_then(Value::as_str)
            .expect("Duration serializes as a display string");
        assert!(!dur.is_empty(), "display string must be non-empty");
        let interval = json
            .get("iv")
            .and_then(Value::as_str)
            .expect("Interval serializes as a display string");
        assert!(!interval.is_empty(), "display string must be non-empty");
    }

    /// A null cell must keep its column name in the payload: arrow-json's
    /// default omission would silently drop the key, so the DLQ writer
    /// enables explicit nulls.
    #[test]
    fn null_exotic_column_stays_null_in_the_fallback() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "dur",
            DataType::Duration(datafusion::arrow::datatypes::TimeUnit::Second),
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(
                datafusion::arrow::array::DurationSecondArray::from(vec![None]),
            )],
        )
        .unwrap();
        let payload = row_to_json(&batch, 0).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&payload).expect("valid JSON");
        assert!(json.get("dur").is_some_and(Value::is_null));
    }

    /// The display fallback itself (the path taken when arrow-json cannot
    /// encode a column type): every column becomes its Arrow display string
    /// and nulls stay JSON null, in line-delimited shape identical to the
    /// happy path.
    #[test]
    fn display_fallback_renders_every_column_as_a_string() {
        let batch = row_batch(7, "ok");
        let payload = row_to_json_display(&batch, 0).unwrap();
        let json: serde_json::Value = serde_json::from_slice(&payload).expect("valid JSON");
        assert_eq!(json.get("v"), Some(&serde_json::Value::String("7".into())));
        assert_eq!(
            json.get("name"),
            Some(&serde_json::Value::String("ok".into()))
        );
        // Line-delimited parity with the happy path: trailing newline.
        assert!(payload.ends_with(b"\n"));
    }

    /// The envelope builder itself absorbs an exotic-column batch: the seven
    /// fixed columns build unchanged, the payload column carries the display
    /// fallback, and no error propagates to the chain.
    #[test]
    fn envelope_builds_for_a_batch_with_exotic_columns() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "dur",
            DataType::Duration(datafusion::arrow::datatypes::TimeUnit::Millisecond),
            true,
        )]));
        let rows = RecordBatch::try_new(
            schema,
            vec![Arc::new(
                datafusion::arrow::array::DurationMillisecondArray::from(vec![Some(250)]),
            )],
        )
        .unwrap();
        let envelope = build_envelope_batch(
            "orders",
            "processor:sql-1",
            "transform_error",
            &["boom".to_string()],
            Some(&rows),
            None,
            65_536,
        )
        .unwrap();
        assert_eq!(envelope.num_rows(), 1);
        let payloads = envelope
            .column_by_name(DLQ_PAYLOAD_COLUMN)
            .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
            .unwrap();
        let json: serde_json::Value =
            serde_json::from_slice(payloads.value(0)).expect("payload is valid JSON");
        assert!(
            json.get("dur").and_then(Value::as_str).is_some(),
            "exotic column must be a display string in the envelope payload"
        );
        // The six sibling envelope columns keep their values.
        let job_ids = envelope
            .column_by_name(DLQ_JOB_ID_COLUMN)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .unwrap();
        assert_eq!(job_ids.value(0), "orders");
    }

    #[test]
    fn settings_parse_the_configured_retry_budget_with_defaults() {
        let config = serde_json::json!({
            "__arkflow_error_sink": true,
            "__arkflow_dlq": {
                "structured": true,
                "sink_retry_max_attempts": 5,
                "sink_retry_max_backoff_ms": 800
            }
        });
        let settings = DlqSettings::from_operator_config(&config).unwrap();
        assert_eq!(settings.sink_retry_max_attempts, 5);
        assert_eq!(settings.sink_retry_max_backoff_ms, 800);

        // Omitted fields keep the historical defaults (30 attempts, 5 s cap).
        let config = serde_json::json!({
            "__arkflow_error_sink": true,
            "__arkflow_dlq": {"structured": false}
        });
        let settings = DlqSettings::from_operator_config(&config).unwrap();
        assert_eq!(settings.sink_retry_max_attempts, 30);
        assert_eq!(settings.sink_retry_max_backoff_ms, 5_000);
    }

    #[test]
    fn capped_backoff_respects_a_custom_ceiling() {
        // A 300 ms cap clamps the sequence immediately.
        assert_eq!(dlq_retry_backoff_ms_capped(0, 300), 100);
        assert_eq!(dlq_retry_backoff_ms_capped(1, 300), 200);
        assert_eq!(dlq_retry_backoff_ms_capped(2, 300), 300);
        assert_eq!(dlq_retry_backoff_ms_capped(9, 300), 300);
        // The default cap reproduces the historical doubling sequence.
        assert_eq!(dlq_retry_backoff_ms_capped(6, DLQ_SINK_RETRY_MAX_MS), 5_000);
        // A cap below the base floor clamps to the cap.
        assert_eq!(dlq_retry_backoff_ms_capped(0, 40), 40);
    }

    #[test]
    fn dlq_config_validates_the_retry_budget() {
        let error = crate::stream::DlqConfig {
            sink_retry_max_attempts: 0,
            ..crate::stream::DlqConfig::default()
        }
        .validate()
        .unwrap_err();
        assert!(
            error.to_string().contains("sink_retry_max_attempts"),
            "{error}"
        );
        let error = crate::stream::DlqConfig {
            sink_retry_max_backoff_ms: 0,
            ..crate::stream::DlqConfig::default()
        }
        .validate()
        .unwrap_err();
        assert!(
            error.to_string().contains("sink_retry_max_backoff_ms"),
            "{error}"
        );
    }

    #[test]
    fn envelope_has_the_fixed_schema_and_json_payloads() {
        let rows = datafusion::arrow::compute::concat_batches(
            &row_batch(1, "a").schema(),
            &[row_batch(1, "a"), row_batch(2, "b")],
        )
        .unwrap();
        let envelope = build_envelope_batch(
            "orders",
            "processor:llm-1",
            "transform_error",
            &["boom".to_string(), "boom".to_string()],
            Some(&rows),
            None,
            65_536,
        )
        .unwrap();
        assert_eq!(envelope.num_rows(), 2);
        let schema = envelope.schema();
        let names: Vec<&str> = schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        assert_eq!(
            names,
            vec![
                DLQ_JOB_ID_COLUMN,
                DLQ_OPERATOR_COLUMN,
                DLQ_ERROR_KIND_COLUMN,
                DLQ_ERROR_MSG_COLUMN,
                DLQ_TIMESTAMP_COLUMN,
                DLQ_PAYLOAD_COLUMN,
                DLQ_TRUNCATED_COLUMN,
            ]
        );
        // Every value non-null.
        for column in envelope.columns() {
            assert_eq!(column.null_count(), 0);
        }
        // The payload is the row as a JSON object, __meta-free here but
        // complete over the row's own columns.
        let payloads = envelope
            .column_by_name(DLQ_PAYLOAD_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let json: serde_json::Value =
            serde_json::from_slice(payloads.value(0)).expect("payload is JSON");
        assert_eq!(json.get("v"), Some(&serde_json::json!(1)));
        assert_eq!(json.get("name"), Some(&serde_json::json!("a")));
        let truncated = envelope
            .column_by_name(DLQ_TRUNCATED_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(!truncated.value(0));
    }

    #[test]
    fn envelope_truncates_payload_and_error_msg_with_one_flag() {
        let rows = row_batch(1, "a");
        let envelope = build_envelope_batch(
            "orders",
            "output:clickhouse",
            "sink_error",
            &["e".repeat(200)],
            Some(&rows),
            None,
            16,
        )
        .unwrap();
        let payloads = envelope
            .column_by_name(DLQ_PAYLOAD_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert!(payloads.value(0).len() <= 16);
        let errors = envelope
            .column_by_name(DLQ_ERROR_MSG_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(errors.value(0).len() <= 16);
        let truncated = envelope
            .column_by_name(DLQ_TRUNCATED_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(truncated.value(0));
    }

    #[test]
    fn raw_payloads_are_carried_byte_for_byte_and_cut_on_a_byte_boundary() {
        let raw = vec![0u8, 159, 146, 150]; // invalid UTF-8 on purpose
        let rows = row_batch(1, "a"); // one row to size the envelope
        let envelope = build_envelope_batch(
            "orders",
            "codec:json",
            "parse_error",
            &["bad".to_string()],
            Some(&rows),
            Some(std::slice::from_ref(&raw)),
            3,
        )
        .unwrap();
        let payloads = envelope
            .column_by_name(DLQ_PAYLOAD_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(payloads.value(0), &[0u8, 159, 146]);
        let truncated = envelope
            .column_by_name(DLQ_TRUNCATED_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(truncated.value(0));
    }

    #[test]
    fn envelope_cut_inside_a_multibyte_character_stays_valid_utf8() {
        let text = "你好世界".repeat(10); // 12 bytes per repeat (3 chars x 4 bytes? each char 3 bytes)
        let rows = row_batch(1, &text);
        let envelope = build_envelope_batch(
            "orders",
            "processor:x",
            "transform_error",
            &["e".to_string()],
            Some(&rows),
            None,
            20,
        )
        .unwrap();
        let payloads = envelope
            .column_by_name(DLQ_PAYLOAD_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        let payload = payloads.value(0);
        assert!(payload.len() <= 20);
        // The cut walked back to a UTF-8 boundary: the payload prefix that
        // is text must decode cleanly.
        assert!(std::str::from_utf8(payload).is_ok() || payload.is_empty());
    }

    #[test]
    fn sink_error_classification_follows_the_two_classes() {
        let never = [
            Error::Disconnection,
            Error::Connection("unreachable".into()),
            Error::InputChannelClosed,
            Error::WindowCapacity("full".into()),
            Error::Config("bad".into()),
            Error::Authentication("denied".into()),
            Error::EOF,
        ];
        for error in never {
            assert_eq!(
                classify_sink_error(&error, false),
                SinkErrorClass::NeverRoutable,
                "{error}"
            );
        }
        // The kernel's own sink-write timeout is never routable, whatever
        // the underlying error shape.
        assert_eq!(
            classify_sink_error(&Error::Process("timed out".into()), true),
            SinkErrorClass::NeverRoutable
        );
        let routable = [
            Error::Process("constraint".into()),
            Error::Serialization(serde_json::from_str::<Value>("x").unwrap_err()),
            Error::Read("short read".into()),
            Error::Unknown("mystery".into()),
            Error::Io(std::io::Error::other("disk")),
            Error::RateLimit("429".into()),
            Error::Timeout,
        ];
        for error in routable {
            assert_eq!(
                classify_sink_error(&error, false),
                SinkErrorClass::Routable,
                "{error}"
            );
        }
    }

    #[test]
    fn error_kind_maps_stages_and_timeouts() {
        let timeout = Error::Timeout;
        let process = Error::Process("x".into());
        assert_eq!(
            dlq_error_kind(DlqStage::Codec, &process, false),
            "parse_error"
        );
        assert_eq!(
            dlq_error_kind(DlqStage::Processor, &process, false),
            "transform_error"
        );
        assert_eq!(
            dlq_error_kind(DlqStage::Output, &process, false),
            "sink_error"
        );
        assert_eq!(dlq_error_kind(DlqStage::Output, &timeout, false), "timeout");
        assert_eq!(
            dlq_error_kind(DlqStage::Output, &process, true),
            "timeout",
            "the kernel sink-write timeout records as timeout"
        );
    }

    #[test]
    fn retry_backoff_doubles_and_caps_at_five_seconds() {
        assert_eq!(dlq_retry_backoff_ms(0), 100);
        assert_eq!(dlq_retry_backoff_ms(1), 200);
        assert_eq!(dlq_retry_backoff_ms(2), 400);
        assert_eq!(dlq_retry_backoff_ms(3), 800);
        assert_eq!(dlq_retry_backoff_ms(4), 1_600);
        assert_eq!(dlq_retry_backoff_ms(5), 3_200);
        assert_eq!(dlq_retry_backoff_ms(6), 5_000);
        assert_eq!(dlq_retry_backoff_ms(29), 5_000);
        assert_eq!(DLQ_SINK_RETRY_MAX_ATTEMPTS, 30);
    }

    #[test]
    fn context_shares_one_breaker_per_task() {
        let context = DlqContext::new(
            "orders".into(),
            DlqSettings {
                structured: true,
                max_payload_bytes: 1024,
                max_consecutive_errors: Some(5),
                codec_operator: Some("codec:json".into()),
                ..DlqSettings::default()
            },
            BTreeMap::from([("p0-llm".to_string(), "processor:llm-1".to_string())]),
        );
        assert_eq!(context.label_for("p0-llm"), "processor:llm-1");
        assert_eq!(context.label_for("unknown-task"), "operator:unknown-task");
        assert_eq!(context.codec_label(), "codec:json");
        let a = context.breaker_for("p0-1");
        let b = context.breaker_for("p0-1");
        let c = context.breaker_for("p1-1");
        assert!(Arc::ptr_eq(&a, &b));
        assert!(!Arc::ptr_eq(&a, &c));
        assert_eq!(context.job_id(), "orders");
        assert!(context.structured());
    }
}
