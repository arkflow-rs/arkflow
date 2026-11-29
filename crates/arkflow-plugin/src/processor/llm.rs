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

//! LLM processor component
//!
//! Sends each row of a text column to an OpenAI-compatible chat
//! completions API and appends the completion as a Utf8 column. Requests
//! run with bounded, order-preserving concurrency. `api_key` supports
//! secret references (`${env:...}`), resolved at configuration load time.

use std::collections::HashMap;
use std::sync::Arc;

use arkflow_core::codec::ROW_ERROR_COLUMN;
use arkflow_core::component::{register_processor_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::processor::{register_processor_builder, Processor, ProcessorBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, ProcessResult, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

pub fn init() -> Result<(), Error> {
    register_processor_builder("llm", Arc::new(LlmProcessorBuilder))?;
    register_processor_metadata(ComponentMetadata::with_schema(
        "llm",
        "Sends each row of a text column to an OpenAI-compatible chat completions API and appends the completion as a Utf8 column, with bounded ordered concurrency.",
        serde_json::json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "api_base": {"type": "string", "description": "Base URL of the API, e.g. https://api.openai.com/v1 (the request path is {api_base}/chat/completions)."},
                "model": {"type": "string", "description": "Chat model name, e.g. gpt-4o-mini."},
                "api_key": {"type": "string", "description": "API key sent as 'Authorization: Bearer'; supports secret references. Omit for unauthenticated endpoints."},
                "field": {"type": "string", "description": "Name of the input UTF-8 column to send."},
                "target_field": {"type": "string", "description": "Name of the appended completion column. Defaults to 'response'."},
                "system_prompt": {"type": "string", "description": "Optional system message prepended to each request."},
                "prompt_template": {"type": "string", "description": "Optional user-message template; '{{value}}' is replaced with the row text. When omitted the row text is the user message."},
                "temperature": {"type": "number", "description": "Sampling temperature; omitted from the request when unset."},
                "max_tokens": {"type": "integer", "description": "Completion token cap; omitted from the request when unset."},
                "concurrency": {"type": "integer", "description": "Maximum in-flight requests. Defaults to 4."},
                "timeout_ms": {"type": "integer", "description": "HTTP request timeout in milliseconds. Defaults to 30000."},
                "headers": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Extra HTTP headers."},
                "stream": {"type": "boolean", "description": "Request SSE streaming (`stream: true`) and assemble the deltas into the row's final completion text. Useful behind providers or gateways that time out non-streaming long completions."},
                "retry_count": {"type": "integer", "description": "Retries for transient failures (429/5xx/transport). Defaults to 3; 0 disables retrying."},
                "tools": {"description": "OpenAI tools definition passed through verbatim to the request body for function calling."},
                "tool_calls_column": {"type": "string", "description": "When set, appends this column with the response's tool_calls as JSON text (empty string when the response has none). Streamed tool_call deltas are merged by index."}
            },
            "required": ["api_base", "model", "field"]
        }),
    )
    .with_example(serde_json::json!({
        "api_base": "https://api.openai.com/v1",
        "model": "gpt-4o-mini",
        "api_key": "${env:OPENAI_API_KEY}",
        "field": "text",
        "system_prompt": "You classify support tickets with one word.",
        "concurrency": 4
    })))?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct LlmProcessorConfig {
    api_base: String,
    model: String,
    field: String,
    #[serde(default = "default_target_field")]
    target_field: String,
    #[serde(default)]
    system_prompt: Option<String>,
    #[serde(default)]
    prompt_template: Option<String>,
    #[serde(default)]
    temperature: Option<f64>,
    #[serde(default)]
    max_tokens: Option<u32>,
    #[serde(default = "default_concurrency")]
    concurrency: usize,
    #[serde(default)]
    api_key: Option<String>,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
    #[serde(default)]
    headers: Option<HashMap<String, String>>,
    #[serde(default)]
    stream: bool,
    /// Retries for transient failures (429/5xx/transport). 0 = single
    /// attempt.
    #[serde(default = "default_retry_count")]
    retry_count: u32,
    #[serde(default)]
    tools: Option<Value>,
    #[serde(default)]
    tool_calls_column: Option<String>,
}

fn default_retry_count() -> u32 {
    3
}
fn default_target_field() -> String {
    "response".to_string()
}
fn default_concurrency() -> usize {
    4
}
fn default_timeout_ms() -> u64 {
    30000
}

struct LlmProcessor {
    config: LlmProcessorConfig,
    client: Client,
    /// Structured-DLQ error policy. Under a non-`fail` policy the processor
    /// implements the row-error protocol: per-row failures mark
    /// `__arkflow_row_error` instead of failing the batch.
    error_policy: std::sync::atomic::AtomicU8,
}

#[derive(serde::Deserialize)]
struct ChatCompletionResponse {
    choices: Vec<Choice>,
}

#[derive(serde::Deserialize)]
struct Choice {
    message: ChatMessage,
}

#[derive(serde::Deserialize)]
struct ChatMessage {
    content: Option<String>,
    #[serde(default)]
    tool_calls: Option<Value>,
}

#[async_trait]
impl Processor for LlmProcessor {
    async fn process(&self, msg_batch: MessageBatchRef) -> Result<ProcessResult, Error> {
        let rows = msg_batch.num_rows();
        if rows == 0 {
            return Ok(ProcessResult::None);
        }

        // Configuration-level failures stay fatal under every policy: the
        // column is missing or not Utf8, so no row can be processed.
        let texts = extract_string_column_lenient(&msg_batch, &self.config.field)?;
        if self.error_policy.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            // Null input rows fail the batch under `fail` (existing spec).
            if let Some(row) = texts.iter().position(|text| text.is_none()) {
                return Err(Error::Process(format!(
                    "llm processor: column '{}' has a null value at row {row}; LLM calls require \
                     non-null text",
                    self.config.field
                )));
            }
            let texts: Vec<&str> = texts.into_iter().map(|text| text.unwrap()).collect();
            let completions = self.complete_all(&texts).await?;
            let response_texts: Vec<String> = completions
                .iter()
                .map(|completion| completion.text.clone())
                .collect();
            let batch = append_column(&msg_batch, &self.config.target_field, &response_texts)?;
            let batch = self.append_tool_calls(&batch, &completions)?;
            return Ok(ProcessResult::Single(Arc::new(batch)));
        }

        // Row-error protocol (structured-dlq): per-row failures — null input
        // rows, API failures after the row's own retries, empty content —
        // mark `__arkflow_row_error` instead of failing the batch. Every
        // row is attempted; there is no short-circuit on the first failure.
        let mut reasons: Vec<Option<String>> = vec![None; rows];
        for (row, text) in texts.iter().enumerate() {
            if text.is_none() {
                reasons[row] = Some(format!(
                    "llm processor: column '{}' has a null value at row {row}; LLM calls require \
                     non-null text",
                    self.config.field
                ));
            }
        }
        let mut response_texts: Vec<String> = vec![String::new(); rows];
        let mut tool_call_texts: Vec<String> = vec![String::new(); rows];
        let pending: Vec<(usize, String)> = (0..rows)
            .filter(|&row| reasons[row].is_none())
            .map(|row| (row, texts[row].unwrap_or("").to_string()))
            .collect();
        let mut stream = futures_util::stream::iter(
            pending
                .into_iter()
                .map(|(row, text)| async move { (row, self.complete(text).await) }),
        )
        .buffered(self.config.concurrency);
        while let Some((row, result)) = stream.next().await {
            match result {
                Ok(completion) => {
                    response_texts[row] = completion.text;
                    tool_call_texts[row] = completion
                        .tool_calls
                        .map(|tool_calls| tool_calls.to_string())
                        .unwrap_or_default();
                }
                Err(error) => reasons[row] = Some(error.to_string()),
            }
        }
        let batch = append_column_lenient(
            &msg_batch,
            &self.config.target_field,
            &response_texts,
            &reasons,
        )?;
        let batch = match &self.config.tool_calls_column {
            None => batch,
            Some(column) => append_column_lenient(&batch, column, &tool_call_texts, &reasons)?,
        };
        let batch = mark_row_errors(&batch, &reasons)?;
        Ok(ProcessResult::Single(Arc::new(batch)))
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }

    fn set_error_policy(
        &self,
        policy: arkflow_core::processor::ProcessorOnError,
    ) -> Result<(), Error> {
        let value = match policy {
            arkflow_core::processor::ProcessorOnError::Fail => 0u8,
            arkflow_core::processor::ProcessorOnError::Dlq => 1,
            arkflow_core::processor::ProcessorOnError::Drop => 2,
            arkflow_core::processor::ProcessorOnError::ErrorColumn => 3,
        };
        self.error_policy
            .store(value, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

impl LlmProcessor {
    fn append_tool_calls(
        &self,
        batch: &MessageBatch,
        completions: &[Completion],
    ) -> Result<MessageBatch, Error> {
        match &self.config.tool_calls_column {
            None => Ok(batch.clone()),
            Some(column) => {
                let tool_call_texts: Vec<String> = completions
                    .iter()
                    .map(|completion| match &completion.tool_calls {
                        Some(tool_calls) => tool_calls.to_string(),
                        None => String::new(),
                    })
                    .collect();
                append_column(batch, column, &tool_call_texts)
            }
        }
    }

    /// One request per row; results are collected in row order while at
    /// most `concurrency` requests are in flight. The first row failure
    /// short-circuits: in-flight requests are dropped rather than awaited.
    async fn complete_all(&self, texts: &[&str]) -> Result<Vec<Completion>, Error> {
        let owned: Vec<String> = texts.iter().map(|text| text.to_string()).collect();
        futures_util::stream::iter(owned.into_iter().map(|text| self.complete(text)))
            .buffered(self.config.concurrency)
            .try_collect()
            .await
    }

    async fn complete(&self, text: String) -> Result<Completion, Error> {
        let mut messages = Vec::new();
        if let Some(system_prompt) = &self.config.system_prompt {
            messages.push(json!({"role": "system", "content": system_prompt}));
        }
        let user_content = match &self.config.prompt_template {
            Some(template) => template.replace("{{value}}", &text),
            None => text,
        };
        messages.push(json!({"role": "user", "content": user_content}));

        let mut body = json!({"model": self.config.model, "messages": messages});
        if let Some(temperature) = self.config.temperature {
            body["temperature"] = json!(temperature);
        }
        if let Some(max_tokens) = self.config.max_tokens {
            body["max_tokens"] = json!(max_tokens);
        }
        if self.config.stream {
            body["stream"] = json!(true);
        }
        if let Some(tools) = &self.config.tools {
            body["tools"] = tools.clone();
        }

        let url = format!(
            "{}/chat/completions",
            self.config.api_base.trim_end_matches('/')
        );
        let retry_config = crate::retry::RetryConfig {
            max_attempts: self.config.retry_count.saturating_add(1),
            ..Default::default()
        };
        let body = crate::http_util::send_with_retry(
            || {
                let mut request = self.client.post(&url).json(&body);
                if let Some(key) = &self.config.api_key {
                    request = request.bearer_auth(key);
                }
                crate::http_util::apply_headers(request, self.config.headers.as_ref())
            },
            &retry_config,
            "llm completion",
            "LLM API",
        )
        .await?;

        if self.config.stream {
            // SSE framing is parsed from the buffered response; the processor
            // still emits one complete text per row.
            let (text, tool_calls) = assemble_sse(&body)?;
            return Ok(Completion { text, tool_calls });
        }

        let parsed: ChatCompletionResponse = serde_json::from_str(&body)
            .map_err(|e| Error::Process(format!("LLM API response parse failed: {}", e)))?;
        let choice = parsed
            .choices
            .first()
            .ok_or_else(|| Error::Process("LLM API response has no choice content".to_string()))?;
        // A tool-calls-only response legitimately has `content: null`.
        let text = choice.message.content.clone().unwrap_or_default();
        if text.is_empty() && choice.message.tool_calls.is_none() {
            return Err(Error::Process(
                "LLM API response has no choice content".to_string(),
            ));
        }
        Ok(Completion {
            text,
            tool_calls: choice.message.tool_calls.clone(),
        })
    }
}

/// One row's completion: the assistant text plus any tool calls the model
/// emitted (function calling).
struct Completion {
    text: String,
    tool_calls: Option<Value>,
}

/// Assembles an OpenAI-compatible SSE body: `data: {json}` frames carry
/// `choices[0].delta` increments, `data: [DONE]` ends the stream. Content
/// deltas concatenate in arrival order; tool_call deltas merge by their
/// `index` (first non-null id/name wins, argument strings concatenate).
fn assemble_sse(body: &str) -> Result<(String, Option<Value>), Error> {
    let mut content = String::new();
    let mut calls: std::collections::BTreeMap<u64, (Option<String>, Option<String>, String)> =
        std::collections::BTreeMap::new();
    for line in body.lines() {
        let Some(payload) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = payload.trim();
        if payload == "[DONE]" {
            break;
        }
        if payload.is_empty() {
            continue;
        }
        let chunk: Value = serde_json::from_str(payload)
            .map_err(|e| Error::Process(format!("LLM stream chunk parse failed: {e}")))?;
        // An explicit in-stream error object must FAIL the stream: the
        // previous silent skip reported empty or partial content as success
        // when the provider errored mid-stream. `"error": null` is the
        // OpenAI-compatible way of saying "no error" and must be ignored.
        if let Some(error) = chunk.get("error").filter(|error| !error.is_null()) {
            return Err(Error::Process(format!("LLM stream error: {error}")));
        }
        let Some(delta) = chunk
            .get("choices")
            .and_then(|choices| choices.get(0))
            .and_then(|choice| choice.get("delta"))
        else {
            continue;
        };
        if let Some(text) = delta.get("content").and_then(|c| c.as_str()) {
            content.push_str(text);
        }
        if let Some(tool_calls) = delta.get("tool_calls").and_then(|c| c.as_array()) {
            for call in tool_calls {
                let index = call.get("index").and_then(|i| i.as_u64()).unwrap_or(0);
                let entry = calls.entry(index).or_default();
                if let Some(id) = call.get("id").and_then(|v| v.as_str()) {
                    if entry.0.is_none() {
                        entry.0 = Some(id.to_string());
                    }
                }
                if let Some(function) = call.get("function") {
                    if let Some(name) = function.get("name").and_then(|v| v.as_str()) {
                        if entry.1.as_deref().unwrap_or("").is_empty() {
                            entry.1 = Some(name.to_string());
                        }
                    }
                    if let Some(arguments) = function.get("arguments").and_then(|v| v.as_str()) {
                        entry.2.push_str(arguments);
                    }
                }
            }
        }
    }
    let tool_calls = if calls.is_empty() {
        None
    } else {
        let array: Vec<Value> = calls
            .into_iter()
            .map(|(index, (id, name, arguments))| {
                let mut function = serde_json::Map::new();
                if let Some(name) = name {
                    function.insert("name".to_string(), json!(name));
                }
                function.insert("arguments".to_string(), json!(arguments));
                let mut call = serde_json::Map::new();
                call.insert("index".to_string(), json!(index));
                if let Some(id) = id {
                    call.insert("id".to_string(), json!(id));
                }
                call.insert("function".to_string(), Value::Object(function));
                Value::Object(call)
            })
            .collect();
        Some(Value::Array(array))
    };
    Ok((content, tool_calls))
}

struct LlmProcessorBuilder;
impl ProcessorBuilder for LlmProcessorBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        let config: LlmProcessorConfig = parse_config(config, "llm processor")?;
        if config.api_base.trim().is_empty() {
            return Err(Error::Config(
                "llm processor: 'api_base' must not be empty".to_string(),
            ));
        }
        if config.model.trim().is_empty() {
            return Err(Error::Config(
                "llm processor: 'model' must not be empty".to_string(),
            ));
        }
        if config.field.trim().is_empty() {
            return Err(Error::Config(
                "llm processor: 'field' must not be empty".to_string(),
            ));
        }
        if config.concurrency == 0 {
            return Err(Error::Config(
                "llm processor: 'concurrency' must be at least 1".to_string(),
            ));
        }
        let client = crate::http_util::build_http_client(config.timeout_ms, &config.api_base)?;
        Ok(Arc::new(LlmProcessor {
            config,
            client,
            error_policy: std::sync::atomic::AtomicU8::new(0),
        }))
    }
}

/// Protocol variant of [`extract_string_column`]: null input rows come
/// back as `None` entries instead of failing the batch. Configuration-level
/// failures (column missing, wrong type) remain errors.
fn extract_string_column_lenient<'a>(
    batch: &'a MessageBatch,
    field: &str,
) -> Result<Vec<Option<&'a str>>, Error> {
    let column = batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name() == field)
        .map(|index| batch.column(index))
        .ok_or_else(|| {
            Error::Process(format!("llm processor: input column '{}' not found", field))
        })?;
    if column.data_type() != &DataType::Utf8 && column.data_type() != &DataType::LargeUtf8 {
        return Err(Error::Process(format!(
            "llm processor: column '{}' must be Utf8, got {:?}",
            field,
            column.data_type()
        )));
    }
    let mut texts = Vec::with_capacity(column.len());
    for row in 0..column.len() {
        if column.is_null(row) {
            texts.push(None);
        } else {
            texts.push(Some(downcast_value(column, row)?));
        }
    }
    Ok(texts)
}

/// Append a result column where failed rows carry null (the kernel routes
/// them via `__arkflow_row_error`).
fn append_column_lenient(
    batch: &MessageBatch,
    target_field: &str,
    values: &[String],
    reasons: &[Option<String>],
) -> Result<MessageBatch, Error> {
    let schema = batch.schema();
    if schema.column_with_name(target_field).is_some() {
        return Err(Error::Process(format!(
            "llm processor: target column '{}' already exists",
            target_field
        )));
    }
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(target_field, DataType::Utf8, true));
    let mut columns: Vec<ArrayRef> = (0..schema.fields().len())
        .map(|index| batch.column(index).clone())
        .collect();
    columns.push(Arc::new(StringArray::from_iter(
        values
            .iter()
            .zip(reasons.iter())
            .map(|(value, reason)| (reason.is_none()).then_some(value.as_str())),
    )));
    let record = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| Error::Process(format!("llm processor: {error}")))?;
    Ok(MessageBatch::new_arrow(record))
}

/// Append the `__arkflow_row_error` marker column; rows without a reason
/// stay null. Skipped entirely when no row failed.
fn mark_row_errors(
    batch: &MessageBatch,
    reasons: &[Option<String>],
) -> Result<MessageBatch, Error> {
    if reasons.iter().all(|reason| reason.is_none()) {
        return Ok(batch.clone());
    }
    let schema = batch.schema();
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(ROW_ERROR_COLUMN, DataType::Utf8, true));
    let mut columns: Vec<ArrayRef> = (0..schema.fields().len())
        .map(|index| batch.column(index).clone())
        .collect();
    columns.push(Arc::new(StringArray::from_iter(
        reasons.iter().map(|reason| reason.as_deref()),
    )));
    let record = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| Error::Process(format!("llm processor: {error}")))?;
    Ok(MessageBatch::new_arrow(record))
}

fn downcast_value(column: &Arc<dyn Array>, row: usize) -> Result<&str, Error> {
    if let Some(array) = column.as_any().downcast_ref::<StringArray>() {
        Ok(array.value(row))
    } else if let Some(array) = column
        .as_any()
        .downcast_ref::<datafusion::arrow::array::LargeStringArray>()
    {
        Ok(array.value(row))
    } else {
        Err(Error::Process(
            "llm processor: unexpected string array type".to_string(),
        ))
    }
}

fn append_column(
    batch: &MessageBatch,
    target_field: &str,
    completions: &[String],
) -> Result<MessageBatch, Error> {
    let schema = batch.schema();
    if schema.column_with_name(target_field).is_some() {
        return Err(Error::Process(format!(
            "llm processor: target field '{target_field}' already exists"
        )));
    }
    let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new(target_field, DataType::Utf8, true)));
    let mut columns: Vec<ArrayRef> = (0..batch.num_columns())
        .map(|index| batch.column(index).clone())
        .collect();
    columns.push(Arc::new(StringArray::from(completions.to_vec())));

    let record_batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| Error::Process(format!("llm processor: batch rebuild failed: {e}")))?;
    Ok(MessageBatch::new_arrow(record_batch))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, LargeStringArray};
    use std::cell::RefCell;

    pub(crate) fn test_resource() -> Resource {
        Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Default::default()),
        }
    }

    /// Minimal in-process HTTP server: one request per connection, canned
    /// status/body per request, logs every request.
    pub(crate) struct MockApi {
        pub(crate) addr: std::net::SocketAddr,
        requests: Arc<std::sync::Mutex<Vec<(String, String)>>>,
        max_in_flight: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl MockApi {
        pub(crate) fn spawn<F>(handler: F) -> Self
        where
            F: Fn(&str) -> (u16, String) + Send + Sync + 'static,
        {
            let handler = Arc::new(handler);
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let max_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let tracker_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let tracker_max = max_in_flight.clone();
            let request_log = requests.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let mut stream = match stream {
                        Ok(stream) => stream,
                        Err(_) => break,
                    };
                    let handler = handler.clone();
                    let request_log = request_log.clone();
                    let tracker_in_flight = tracker_in_flight.clone();
                    let tracker_max = tracker_max.clone();
                    std::thread::spawn(move || {
                        let now_in_flight =
                            tracker_in_flight.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        tracker_max.fetch_max(now_in_flight, std::sync::atomic::Ordering::SeqCst);

                        let mut buffer = Vec::new();
                        let mut byte = [0u8; 1];
                        loop {
                            use std::io::Read;
                            if stream.read_exact(&mut byte).is_err() {
                                break;
                            }
                            buffer.push(byte[0]);
                            if buffer.ends_with(b"\r\n\r\n") {
                                break;
                            }
                        }
                        let head = String::from_utf8_lossy(&buffer).to_string();
                        let content_length = head
                            .to_ascii_lowercase()
                            .split("content-length:")
                            .nth(1)
                            .and_then(|rest| rest.split("\r\n").next())
                            .and_then(|value| value.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        let mut body_bytes = vec![0u8; content_length];
                        if content_length > 0 {
                            use std::io::Read;
                            let _ = stream.read_exact(&mut body_bytes);
                        }
                        let body = String::from_utf8_lossy(&body_bytes).to_string();
                        request_log
                            .lock()
                            .unwrap()
                            .push((head.clone(), body.clone()));

                        let (status, response_body) = handler(&body);
                        // Decrement before the response is written: with
                        // `Connection: close` the client opens its next
                        // request's connection as soon as it sees the bytes,
                        // and that handler's `fetch_add` could otherwise race
                        // this thread's `fetch_sub`, inflating the observed
                        // in-flight count past the real client-side cap.
                        tracker_in_flight.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        let response = format!(
                            "HTTP/1.1 {status} MOCK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                            response_body.len()
                        );
                        use std::io::Write;
                        let _ = stream.write_all(response.as_bytes());
                        let _ = stream.flush();
                    });
                }
            });
            Self {
                addr,
                requests,
                max_in_flight,
            }
        }

        pub(crate) fn requests(&self) -> Vec<(String, String)> {
            self.requests.lock().unwrap().clone()
        }

        fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn completion_body(text: &str) -> String {
        json!({
            "choices": [{"message": {"role": "assistant", "content": text}}]
        })
        .to_string()
    }

    fn build_processor(config: Value) -> Arc<dyn Processor> {
        LlmProcessorBuilder
            .build(None, &Some(config), &test_resource())
            .unwrap()
    }

    pub(crate) fn text_batch(texts: Vec<Option<&str>>) -> MessageBatchRef {
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
        let array = Arc::new(StringArray::from(texts));
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![array]).unwrap(),
        ))
    }

    fn base_config(addr: std::net::SocketAddr, extra: Value) -> Value {
        let mut config = serde_json::json!({
            "api_base": format!("http://{addr}"),
            "model": "test-model",
            "field": "text",
            "api_key": "sk-test",
        });
        let obj = config.as_object_mut().unwrap();
        for (key, value) in extra.as_object().unwrap() {
            obj.insert(key.clone(), value.clone());
        }
        config
    }

    #[tokio::test]
    async fn transient_429_is_retried_then_succeeds() {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let mock = MockApi::spawn(move |_body| {
            let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n < 2 {
                (429, r#"{"error":"rate limited"}"#.to_string())
            } else {
                (200, completion_body("ok"))
            }
        });
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let result = processor.process(text_batch(vec![Some("hello")])).await;
        assert!(
            result.is_ok(),
            "429s must be retried to success: {result:?}"
        );
        assert_eq!(mock.requests().len(), 3);
    }

    #[tokio::test]
    async fn deterministic_4xx_is_not_retried() {
        let mock = MockApi::spawn(|_body| (400, r#"{"error":"bad request"}"#.to_string()));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        processor
            .process(text_batch(vec![Some("hello")]))
            .await
            .unwrap_err();
        assert_eq!(
            mock.requests().len(),
            1,
            "4xx rejections must not be retried"
        );
    }

    #[tokio::test]
    async fn completes_rows_in_order_and_keeps_original_column() {
        let mock = MockApi::spawn(|body| {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let text = parsed["messages"][0]["content"]
                .as_str()
                .unwrap()
                .to_string();
            (200, completion_body(&format!("out-{text}")))
        });
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let batch = text_batch(vec![Some("a"), Some("b"), Some("c")]);

        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result")
        };
        assert_eq!(output.num_rows(), 3);
        let text_col = output
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let response_col = output
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text_col.value(1), "b", "original column must be untouched");
        for row in 0..3 {
            assert_eq!(
                response_col.value(row),
                format!("out-{}", ["a", "b", "c"][row])
            );
        }
        assert_eq!(
            output
                .schema()
                .field_with_name("response")
                .unwrap()
                .data_type(),
            &DataType::Utf8
        );
    }

    #[tokio::test]
    async fn message_construction_three_states() {
        // system_prompt set
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"system_prompt": "be brief"}),
        ));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["messages"][0]["role"], "system");
        assert_eq!(parsed["messages"][0]["content"], "be brief");
        assert_eq!(parsed["messages"][1]["content"], "x");

        // prompt_template substitution
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"prompt_template": "Translate: {{value}}"}),
        ));
        processor
            .process(text_batch(vec![Some("hi")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            parsed["messages"].as_array().unwrap().len(),
            1,
            "no system message when unset"
        );
        assert_eq!(parsed["messages"][0]["content"], "Translate: hi");

        // neither set: raw text is the user message
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        processor
            .process(text_batch(vec![Some("raw")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["messages"][0]["content"], "raw");
    }

    #[tokio::test]
    async fn optional_params_omitted_when_unset_and_sent_when_set() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert!(parsed.get("temperature").is_none());
        assert!(parsed.get("max_tokens").is_none());

        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"temperature": 0.2, "max_tokens": 64}),
        ));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["temperature"], 0.2);
        assert_eq!(parsed["max_tokens"], 64);
    }

    #[tokio::test]
    async fn bounded_concurrency_preserves_order() {
        // Four 100ms rows at concurrency 2 finish in ~2 waves (~200ms);
        // serial execution would need ~400ms.
        let mock = MockApi::spawn(|body| {
            let parsed: Value = serde_json::from_str(body).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(100));
            let text = parsed["messages"][0]["content"].as_str().unwrap();
            (200, completion_body(&format!("done-{text}")))
        });
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"concurrency": 2}),
        ));
        let batch = text_batch(vec![Some("a"), Some("b"), Some("c"), Some("d")]);

        let start = std::time::Instant::now();
        let result = processor.process(batch).await.unwrap();
        let elapsed = start.elapsed();

        let ProcessResult::Single(output) = result else {
            panic!("expected single result")
        };
        let response_col = output
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for (row, name) in ["a", "b", "c", "d"].iter().enumerate() {
            assert_eq!(
                response_col.value(row),
                format!("done-{name}"),
                "row order must hold"
            );
        }
        assert!(
            elapsed < std::time::Duration::from_millis(320),
            "no overlap: took {elapsed:?}"
        );
        assert_eq!(mock.requests().len(), 4);
    }

    #[tokio::test]
    async fn in_flight_requests_respect_concurrency_cap() {
        let mock = MockApi::spawn(|body| {
            let parsed: Value = serde_json::from_str(body).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(30));
            (
                200,
                completion_body(parsed["messages"][0]["content"].as_str().unwrap()),
            )
        });
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"concurrency": 2}),
        ));
        let batch = text_batch(vec![
            Some("a"),
            Some("b"),
            Some("c"),
            Some("d"),
            Some("e"),
            Some("f"),
        ]);
        processor.process(batch).await.unwrap();
        let max = mock.max_in_flight();
        assert!(max <= 2, "in-flight requests exceeded the cap: {max}");
        assert!(
            max >= 2,
            "requests did not overlap; expected pipelining, max={max}"
        );
    }

    #[tokio::test]
    async fn api_key_sent_as_bearer() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (head, _) = mock.requests().remove(0);
        assert!(head.contains("authorization: Bearer sk-test"), "{head}");
    }

    #[tokio::test]
    async fn no_api_key_sends_no_auth_header() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(serde_json::json!({
            "api_base": format!("http://{}", mock.addr),
            "model": "m",
            "field": "text",
        }));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (head, _) = mock.requests().remove(0);
        assert!(
            !head.to_ascii_lowercase().contains("authorization:"),
            "{head}"
        );
    }

    #[tokio::test]
    async fn non_2xx_is_surfaced_with_status_and_body() {
        let mock = MockApi::spawn(|_body| (429, r#"{"error":"rate limited"}"#.to_string()));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let err = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("429"), "{err}");
        assert!(err.contains("rate limited"), "{err}");
    }

    #[tokio::test]
    async fn missing_content_errors() {
        let mock = MockApi::spawn(|_body| {
            (
                200,
                r#"{"choices": [{"message": {"role": "assistant", "content": null}}]}"#.to_string(),
            )
        });
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let err = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("no choice content"), "{err}");

        let mock = MockApi::spawn(|_body| (200, r#"{"choices": []}"#.to_string()));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let err = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("no choice content"), "{err}");
    }

    #[tokio::test]
    async fn null_input_row_errors() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let err = processor
            .process(text_batch(vec![Some("a"), None]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("row 1"), "{err}");
    }

    #[tokio::test]
    async fn non_string_column_errors() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Int64, true)]));
        let array = Arc::new(Int64Array::from(vec![1]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![array]).unwrap(),
        ));
        let err = processor.process(batch).await.unwrap_err().to_string();
        assert!(err.contains("must be Utf8"), "{err}");
    }

    #[tokio::test]
    async fn large_utf8_column_is_supported() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "text",
            DataType::LargeUtf8,
            true,
        )]));
        let array = Arc::new(LargeStringArray::from(vec![Some("hello")]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![array]).unwrap(),
        ));
        processor.process(batch).await.unwrap();
        assert_eq!(mock.requests().len(), 1);
    }

    #[tokio::test]
    async fn empty_batch_short_circuits_without_http() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let result = processor.process(text_batch(vec![])).await.unwrap();
        assert!(matches!(result, ProcessResult::None));
        assert_eq!(mock.requests().len(), 0);
    }

    #[test]
    fn invalid_configs_rejected() {
        for bad in [
            serde_json::json!({"model": "m", "field": "text"}),
            serde_json::json!({"api_base": "http://localhost", "field": "text"}),
            serde_json::json!({"api_base": "http://localhost", "model": "m"}),
            serde_json::json!({
                "api_base": "http://localhost",
                "model": "m",
                "field": "text",
                "concurrency": 0
            }),
        ] {
            assert!(
                LlmProcessorBuilder
                    .build(None, &Some(bad), &test_resource())
                    .is_err(),
                "config must be rejected"
            );
        }
    }
}

#[cfg(test)]
mod streaming_tests {
    use super::tests::{test_resource, text_batch, MockApi};
    use super::*;
    use serde_json::json;

    fn build(config_extra: Value, addr: std::net::SocketAddr) -> Arc<dyn Processor> {
        let mut config = json!({
            "api_base": format!("http://{addr}/v1"),
            "model": "test-model",
            "field": "text",
            "concurrency": 2
        });
        for (key, value) in config_extra.as_object().expect("object") {
            config[key.as_str()] = value.clone();
        }
        LlmProcessorBuilder
            .build(None, &Some(config), &test_resource())
            .unwrap()
    }

    fn ok_body(text: &str) -> String {
        json!({
            "choices": [{"message": {"role": "assistant", "content": text}}]
        })
        .to_string()
    }

    fn sse_body(frames: &[Value]) -> String {
        let mut body = String::new();
        for frame in frames {
            body.push_str(&format!("data: {}\n\n", frame));
        }
        body.push_str("data: [DONE]\n\n");
        body
    }

    #[tokio::test]
    async fn stream_mode_assembles_content_deltas() {
        let api = MockApi::spawn(|_body| {
            let payload = sse_body(&[
                json!({"choices": [{"delta": {"content": "Hel"}}]}),
                json!({"choices": [{"delta": {"content": "lo "}}]}),
                json!({"choices": [{"delta": {"content": "world"}}]}),
            ]);
            (200, payload)
        });
        let processor = build(json!({"stream": true}), api.addr);
        let result = processor
            .process(text_batch(vec![Some("prompt")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        let column = batch
            .column(batch.num_columns() - 1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(column.value(0), "Hello world");
        // The request must have opted into streaming.
        let (head, body) = &api.requests()[0];
        assert!(body.contains("\"stream\":true"), "{body}");
        assert!(head.contains("POST"), "{head}");
    }

    #[tokio::test]
    async fn tools_passthrough_and_non_stream_tool_calls_land_in_column() {
        let tools = json!([{"type": "function", "function": {"name": "get_weather",
            "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}}}]);
        let api = MockApi::spawn(|_body| {
            let response = json!({
                "choices": [{"message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{"id": "call-1", "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Paris\"}"}}]
                }}]
            });
            (200, response.to_string())
        });
        let processor = build(
            json!({"tools": tools, "tool_calls_column": "calls"}),
            api.addr,
        );
        let result = processor
            .process(text_batch(vec![Some("weather?")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        assert_eq!(batch.num_columns(), 3, "text + response + calls");
        let calls = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let calls: Value = serde_json::from_str(calls.value(0)).unwrap();
        assert_eq!(calls[0]["function"]["name"], "get_weather");
        assert_eq!(calls[0]["function"]["arguments"], "{\"city\":\"Paris\"}");
        // Tools must reach the request body verbatim.
        let (_, body) = &api.requests()[0];
        assert!(body.contains("\"tools\""), "{body}");
        assert!(body.contains("get_weather"), "{body}");
    }

    #[tokio::test]
    async fn streamed_tool_call_fragments_merge_by_index() {
        let api = MockApi::spawn(|_body| {
            let payload = sse_body(&[
                json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "call-9",
                    "function": {"name": "get_weather", "arguments": "{\"city\":"}}]}}]}),
                json!({"choices": [{"delta": {"tool_calls": [{"index": 0,
                    "function": {"arguments": "\"Oslo\"}"}}]}}]}),
            ]);
            (200, payload)
        });
        let processor = build(
            json!({"stream": true, "tool_calls_column": "calls"}),
            api.addr,
        );
        let result = processor
            .process(text_batch(vec![Some("weather?")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        let calls = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let calls: Value = serde_json::from_str(calls.value(0)).unwrap();
        assert_eq!(calls[0]["id"], "call-9");
        assert_eq!(calls[0]["function"]["name"], "get_weather");
        assert_eq!(calls[0]["function"]["arguments"], "{\"city\":\"Oslo\"}");
    }

    #[tokio::test]
    async fn stream_without_done_marker_still_assembles() {
        let api = MockApi::spawn(|_body| {
            let mut payload = String::new();
            payload.push_str("data: {\"choices\": [{\"delta\": {\"content\": \"abc\"}}]}\n\n");
            // No [DONE] terminator: the end of the body ends the stream.
            (200, payload)
        });
        let processor = build(json!({"stream": true}), api.addr);
        let result = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        let column = batch
            .column(batch.num_columns() - 1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(column.value(0), "abc");
    }

    #[tokio::test]
    async fn tool_calls_column_absent_keeps_schema_unchanged() {
        let api = MockApi::spawn(|_body| {
            let response = json!({
                "choices": [{"message": {"role": "assistant", "content": "hi",
                    "tool_calls": [{"id": "c1", "type": "function",
                        "function": {"name": "f", "arguments": "{}"}}]}}]
            });
            (200, response.to_string())
        });
        let processor = build(json!({}), api.addr);
        let result = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        assert_eq!(batch.num_columns(), 2, "no calls column without config");
    }
    /// Row-error protocol (structured-dlq, task 4.4): under `on_error: dlq`
    /// per-row failures mark `__arkflow_row_error` instead of short-
    /// circuiting — every row is attempted, good rows keep their results,
    /// Row-error protocol (structured-dlq, task 4.4): under `on_error: dlq`
    /// per-row failures mark `__arkflow_row_error` instead of short-
    /// circuiting — every row is attempted, good rows keep their results,
    /// and failed rows carry their reason with a null target column.
    #[tokio::test]
    async fn dlq_marks_failing_rows_without_short_circuit() {
        // The adapter injects the policy after build; mirror that here.
        let api = MockApi::spawn(|body| {
            // Rows carrying the sentinel text fail with a 500; everything
            // else completes.
            if body.contains("sentinel") {
                (500, "boom".to_string())
            } else {
                (200, ok_body("hello"))
            }
        });
        let processor = build(json!({"on_error": "dlq", "retry_count": 0}), api.addr);
        processor
            .set_error_policy(arkflow_core::processor::ProcessorOnError::Dlq)
            .unwrap();
        let batch = processor
            .process(text_batch(vec![
                Some("a"),
                Some("sentinel"),
                Some("c"),
                Some("sentinel"),
            ]))
            .await
            .unwrap();
        let ProcessResult::Single(output) = batch else {
            panic!("expected a single output batch");
        };
        let record = output.record_batch();
        assert_eq!(record.num_rows(), 4, "every row is attempted and kept");
        let target = record
            .column_by_name("response")
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .unwrap();
        use datafusion::arrow::array::Array;
        // Good rows keep their completion; failed rows have a null result.
        assert_eq!(target.value(0), "hello");
        assert!(target.is_null(1));
        assert_eq!(target.value(2), "hello");
        assert!(target.is_null(3));
        let reasons = record
            .column_by_name(ROW_ERROR_COLUMN)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .expect("__arkflow_row_error marker column");
        assert!(reasons.is_null(0));
        assert!(reasons.value(1).contains("500"));
        assert!(reasons.is_null(2));
        assert!(reasons.value(3).contains("500"));
    }

    /// `on_error: drop` keeps the good rows and discards the failed ones at
    /// the kernel (the processor only marks; the policy lives in the
    /// marker), so the same output shape results.
    #[tokio::test]
    async fn drop_policy_still_marks_for_the_kernel() {
        // The adapter injects the policy after build; mirror that here.
        let api = MockApi::spawn(|body| {
            if body.contains("sentinel") {
                (500, "boom".to_string())
            } else {
                (200, ok_body("hello"))
            }
        });
        let processor = build(json!({"on_error": "drop", "retry_count": 0}), api.addr);
        processor
            .set_error_policy(arkflow_core::processor::ProcessorOnError::Drop)
            .unwrap();
        let batch = processor
            .process(text_batch(vec![Some("a"), Some("sentinel")]))
            .await
            .unwrap();
        let ProcessResult::Single(output) = batch else {
            panic!("expected a single output batch");
        };
        assert_eq!(output.record_batch().num_rows(), 2);
        assert!(output
            .record_batch()
            .column_by_name(ROW_ERROR_COLUMN)
            .is_some());
    }

    /// Under `fail` (or omitted) the batch fails exactly as before.
    #[tokio::test]
    async fn fail_policy_keeps_whole_batch_failure() {
        let api = MockApi::spawn(|_| (500, "boom".to_string()));
        let processor = build(json!({"retry_count": 0}), api.addr);
        let error = processor
            .process(text_batch(vec![Some("a"), Some("b")]))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("500"), "{error}");
    }

    /// `error_column` marks rows and passes them downstream in the same
    /// batch (the kernel renames the marker to `__error`).
    #[tokio::test]
    async fn error_column_marks_rows_for_downstream_annotation() {
        // The adapter injects the policy after build; mirror that here.
        let api = MockApi::spawn(|body| {
            if body.contains("sentinel") {
                (500, "boom".to_string())
            } else {
                (200, ok_body("hello"))
            }
        });
        let processor = build(
            json!({"on_error": "error_column", "retry_count": 0}),
            api.addr,
        );
        processor
            .set_error_policy(arkflow_core::processor::ProcessorOnError::ErrorColumn)
            .unwrap();
        let batch = processor
            .process(text_batch(vec![Some("a"), Some("sentinel")]))
            .await
            .unwrap();
        let ProcessResult::Single(output) = batch else {
            panic!("expected a single output batch");
        };
        assert_eq!(output.record_batch().num_rows(), 2);
        assert!(output
            .record_batch()
            .column_by_name(ROW_ERROR_COLUMN)
            .is_some());
    }
}
