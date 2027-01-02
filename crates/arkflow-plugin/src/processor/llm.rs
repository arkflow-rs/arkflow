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
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, RwLock};

use arkflow_core::codec::ROW_ERROR_COLUMN;
use arkflow_core::component::{register_processor_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::executor::metrics::ChainMetrics;
use arkflow_core::processor::{register_processor_builder, Processor, ProcessorBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, ProcessResult, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::ai_runtime::{
    build_correction_message, circuit_breaker_schema, rate_limit_schema, AiCircuitBreakerConfig,
    AiRateLimitConfig, AiRuntime, Clock, OutputValidator, RawUsage, SystemClock,
};

const MAX_VALIDATION_RETRIES: u32 = 5;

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
                "field": {"type": "string", "description": "Name of the input UTF-8 column to send. Required unless 'prompt_template' references at least one column via '{{column_name}}'."},
                "target_field": {"type": "string", "description": "Name of the appended completion column. Defaults to 'response'."},
                "system_prompt": {"type": "string", "description": "Optional system message prepended to each request."},
                "prompt_template": {"type": "string", "description": "Optional user-message template supporting '{{value}}' (resolved to 'field') and '{{column_name}}' placeholders for any column in the batch. Non-string columns are formatted as text and NULLs render as empty string. When omitted, the raw 'field' column text is the user message."},
                "temperature": {"type": "number", "description": "Sampling temperature; omitted from the request when unset."},
                "max_tokens": {"type": "integer", "description": "Completion token cap; omitted from the request when unset."},
                "concurrency": {"type": "integer", "description": "Maximum in-flight requests. Defaults to 4."},
                "timeout_ms": {"type": "integer", "description": "HTTP request timeout in milliseconds. Defaults to 30000."},
                "headers": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Extra HTTP headers."},
                "stream": {"type": "boolean", "description": "Request SSE streaming (`stream: true`) and assemble the deltas into the row's final completion text. Useful behind providers or gateways that time out non-streaming long completions."},
                "retry_count": {"type": "integer", "description": "Retries for transient failures (429/5xx/transport). Defaults to 3; 0 disables retrying."},
                "tools": {"description": "OpenAI tools definition passed through verbatim to the request body for function calling."},
                "tool_calls_column": {"type": "string", "description": "When set, appends this column with the response's tool_calls as JSON text (empty string when the response has none). Streamed tool_call deltas are merged by index."},
                "response_format": {"description": "OpenAI response_format specification passed through verbatim to the request body for structured output."},
                "output_schema": {"type": "object", "description": "Optional JSON Schema object validated locally against each row's completion text (strict JSON parsing without Markdown fences)."},
                "validation_retries": {"type": "integer", "minimum": 0, "maximum": MAX_VALIDATION_RETRIES, "default": default_validation_retries(), "description": "Maximum structured-output correction retries per row when output_schema validation fails (0..=5). Defaults to 0; values > 0 require 'output_schema'."},
                "rate_limit": rate_limit_schema(),
                "circuit_breaker": circuit_breaker_schema()
            },
            "required": ["api_base", "model"]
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

/// Row-level error handling is not configured on this processor: the
/// structured-DLQ protocol injects the operator's `on_error` policy via
/// [`Processor::set_error_policy`] after build (see `arkflow-core`), and the
/// kernel routes marked rows. This config struct deliberately has no
/// `on_error` field — `on_error` at the component level belongs to
/// `ProcessorConfig` and would collide with the flattened inner config.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LlmProcessorConfig {
    api_base: String,
    model: String,
    #[serde(default)]
    field: Option<String>,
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
    #[serde(default)]
    response_format: Option<Value>,
    #[serde(default)]
    output_schema: Option<Value>,
    #[serde(default = "default_validation_retries")]
    validation_retries: u32,
    #[serde(default)]
    rate_limit: Option<AiRateLimitConfig>,
    #[serde(default)]
    circuit_breaker: Option<AiCircuitBreakerConfig>,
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
fn default_validation_retries() -> u32 {
    0
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TemplateSegment {
    Literal(String),
    Column(usize),
}

#[derive(Debug, Clone)]
struct ParsedTemplate {
    segments: Vec<TemplateSegment>,
    columns: Vec<String>,
}

struct LlmProcessor {
    config: LlmProcessorConfig,
    runtime: AiRuntime,
    template: Option<ParsedTemplate>,
    output_validator: Option<OutputValidator>,
    /// Structured-DLQ error policy. Under a non-`fail` policy the processor
    /// implements the row-error protocol: per-row failures mark
    /// `__arkflow_row_error` instead of failing the batch. The adapter
    /// injects the operator's policy via `set_error_policy` after build.
    error_policy: AtomicU8,
    /// Chain runtime metrics injected by the execution kernel via
    /// `Processor::set_metrics`. `None` in standalone/unit-test invocations.
    metrics: RwLock<Option<Arc<ChainMetrics>>>,
}

#[derive(serde::Deserialize)]
struct ChatCompletionResponse {
    choices: Vec<Choice>,
    #[serde(default)]
    usage: Option<RawUsage>,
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
    fn standalone_row_errors(&self, input: &MessageBatchRef) -> Result<bool, Error> {
        if input.column_by_name(ROW_ERROR_COLUMN).is_some()
            || self.config.target_field == ROW_ERROR_COLUMN
            || self.config.tool_calls_column.as_deref() == Some(ROW_ERROR_COLUMN)
        {
            return Err(Error::Config(format!(
                "llm processor: '{ROW_ERROR_COLUMN}' is reserved for row errors"
            )));
        }
        Ok(true)
    }

    async fn process(&self, msg_batch: MessageBatchRef) -> Result<ProcessResult, Error> {
        let rows = msg_batch.num_rows();
        if rows == 0 {
            return Ok(ProcessResult::None);
        }

        self.reject_column_collisions(&msg_batch)?;
        let metrics = self.metrics.read().unwrap().clone();

        // Per-row user messages. Template mode renders every referenced
        // column (nulls render as empty), so prompts are always `Some`;
        // field mode reads the UTF-8 column with null rows coming back as
        // `None` (they participate in the row-error protocol below).
        // Configuration-level failures (column missing, wrong type) stay
        // fatal under every policy: no row can be processed.
        let prompts: Vec<Option<String>> = match &self.template {
            Some(parsed) => render_template_rows(&msg_batch, parsed)?
                .into_iter()
                .map(Some)
                .collect(),
            None => {
                let field = self.config.field.as_deref().ok_or_else(|| {
                    Error::Process(
                        "llm processor: 'field' is required when 'prompt_template' is unset"
                            .to_string(),
                    )
                })?;
                extract_string_column_lenient(&msg_batch, field)?
                    .into_iter()
                    .map(|text| text.map(str::to_string))
                    .collect()
            }
        };

        if self.error_policy.load(Ordering::SeqCst) == 0 {
            // `fail`: null input rows fail the batch (existing spec).
            if let Some(row) = prompts.iter().position(|prompt| prompt.is_none()) {
                return Err(Error::Process(format!(
                    "llm processor: column '{}' has a null value at row {row}; LLM calls require \
                     non-null text",
                    self.config.field.as_deref().unwrap_or_default()
                )));
            }
            let completions = self
                .complete_all_fail_fast(
                    prompts.into_iter().map(|p| p.unwrap()).collect(),
                    metrics.as_deref(),
                )
                .await?;
            let response_texts: Vec<String> = completions
                .iter()
                .map(|completion| completion.text.clone())
                .collect();
            let tool_call_texts: Vec<String> = completions
                .iter()
                .map(|completion| {
                    completion
                        .tool_calls
                        .as_ref()
                        .map(|tool_calls| tool_calls.to_string())
                        .unwrap_or_default()
                })
                .collect();
            // Every row succeeded, so no column value is masked out.
            let clean: Vec<Option<String>> = vec![None; rows];
            let batch = append_column_lenient(
                &msg_batch,
                &self.config.target_field,
                &response_texts,
                &clean,
            )?;
            let batch = match &self.config.tool_calls_column {
                None => batch,
                Some(column) => append_column_lenient(&batch, column, &tool_call_texts, &clean)?,
            };
            return Ok(ProcessResult::Single(Arc::new(batch)));
        }

        // Row-error protocol (structured-dlq): per-row failures — null input
        // rows, API failures after the row's own retries — mark
        // `__arkflow_row_error` instead of failing the batch. Every row is
        // attempted; there is no short-circuit on the first failure. The
        // kernel applies the injected policy (dlq/drop/error_column).
        let mut reasons: Vec<Option<String>> = vec![None; rows];
        for (row, prompt) in prompts.iter().enumerate() {
            if prompt.is_none() {
                reasons[row] = Some(format!(
                    "llm processor: column '{}' has a null value at row {row}; LLM calls require \
                     non-null text",
                    self.config.field.as_deref().unwrap_or_default()
                ));
            }
        }
        let mut response_texts: Vec<String> = vec![String::new(); rows];
        let mut tool_call_texts: Vec<String> = vec![String::new(); rows];
        let pending: Vec<(usize, String)> = prompts
            .into_iter()
            .enumerate()
            .filter_map(|(row, prompt)| prompt.map(|prompt| (row, prompt)))
            .collect();
        let mut stream = futures_util::stream::iter(pending.into_iter().map(|(row, prompt)| {
            let metrics = metrics.clone();
            async move { (row, self.complete(prompt, metrics.as_deref()).await) }
        }))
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
        self.error_policy.store(value, Ordering::SeqCst);
        Ok(())
    }

    fn set_metrics(&self, metrics: Arc<ChainMetrics>) {
        *self.metrics.write().unwrap() = Some(metrics);
    }
}

impl LlmProcessor {
    fn reject_column_collisions(&self, batch: &MessageBatch) -> Result<(), Error> {
        let schema = batch.schema();
        if schema.column_with_name(&self.config.target_field).is_some() {
            return Err(Error::Process(format!(
                "llm processor: target field '{}' already exists",
                self.config.target_field
            )));
        }
        if let Some(column) = &self.config.tool_calls_column {
            if column == &self.config.target_field {
                return Err(Error::Process(format!(
                    "llm processor: tool_calls_column '{}' must differ from target_field",
                    column
                )));
            }
            if schema.column_with_name(column).is_some() {
                return Err(Error::Process(format!(
                    "llm processor: target field '{}' already exists",
                    column
                )));
            }
        }
        Ok(())
    }

    /// One request per row; results are collected in row order while at
    /// most `concurrency` requests are in flight. The first row failure
    /// short-circuits: in-flight requests are dropped rather than awaited.
    async fn complete_all_fail_fast(
        &self,
        prompts: Vec<String>,
        metrics: Option<&ChainMetrics>,
    ) -> Result<Vec<Completion>, Error> {
        futures_util::stream::iter(
            prompts
                .into_iter()
                .map(|prompt| async move { self.complete(prompt, metrics).await }),
        )
        .buffered(self.config.concurrency)
        .try_collect()
        .await
    }

    async fn complete(
        &self,
        user_content: String,
        metrics: Option<&ChainMetrics>,
    ) -> Result<Completion, Error> {
        let mut messages = Vec::new();
        if let Some(system_prompt) = &self.config.system_prompt {
            messages.push(json!({"role": "system", "content": system_prompt}));
        }
        messages.push(json!({"role": "user", "content": user_content}));

        let Some(validator) = &self.output_validator else {
            let prompt_chars = messages_content_chars(&messages);
            return self
                .complete_single_call(messages, prompt_chars, metrics)
                .await;
        };

        let total_attempts = 1usize + self.config.validation_retries as usize;
        for attempt in 0..total_attempts {
            let prompt_chars = messages_content_chars(&messages);
            let completion = self
                .complete_single_call(messages.clone(), prompt_chars, metrics)
                .await?;
            match validator.validate_json_text(&completion.text) {
                Ok(()) => return Ok(completion),
                Err(summary) => {
                    if let Some(m) = metrics {
                        m.ai_validation_failures_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    if attempt + 1 < total_attempts {
                        messages.push(json!({"role": "assistant", "content": completion.text}));
                        messages.push(json!({
                            "role": "user",
                            "content": build_correction_message(&summary),
                        }));
                    } else {
                        if let Some(m) = metrics {
                            m.ai_errors_total.fetch_add(1, Ordering::Relaxed);
                        }
                        return Err(Error::Process(format!(
                            "llm processor: output_schema validation failed after {total_attempts} attempt(s): {summary}"
                        )));
                    }
                }
            }
        }
        unreachable!("validation loop executes at least once")
    }

    async fn complete_single_call(
        &self,
        messages: Vec<Value>,
        prompt_chars: usize,
        metrics: Option<&ChainMetrics>,
    ) -> Result<Completion, Error> {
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
        if let Some(response_format) = &self.config.response_format {
            body["response_format"] = response_format.clone();
        }

        let url = format!(
            "{}/chat/completions",
            self.config.api_base.trim_end_matches('/')
        );
        let retry_config = crate::retry::RetryConfig {
            max_attempts: self.config.retry_count.saturating_add(1),
            ..Default::default()
        };
        let api_key = self.config.api_key.clone();
        let headers = self.config.headers.clone();
        let stream = self.config.stream;
        let allow_empty_content = self.output_validator.is_some();

        self.runtime
            .execute_call(
                "LLM API",
                "llm completion",
                &retry_config,
                metrics,
                prompt_chars,
                true,
                |client| {
                    let mut request = client.post(&url).json(&body);
                    if let Some(key) = &api_key {
                        request = request.bearer_auth(key);
                    }
                    crate::http_util::apply_headers(request, headers.as_ref())
                },
                |resp_body| parse_chat_completion_response(resp_body, stream, allow_empty_content),
                |completion: &Completion| {
                    completion.text.chars().count()
                        + completion
                            .tool_calls
                            .as_ref()
                            .map_or(0, |tc| tc.to_string().chars().count())
                },
            )
            .await
    }
}

fn messages_content_chars(messages: &[Value]) -> usize {
    messages
        .iter()
        .filter_map(|msg| msg.get("content").and_then(Value::as_str))
        .map(|text| text.chars().count())
        .sum()
}

fn parse_chat_completion_response(
    body: &str,
    stream: bool,
    allow_empty_content: bool,
) -> Result<(Completion, Option<RawUsage>), Error> {
    if stream {
        // SSE framing is parsed from the buffered response; the processor
        // still emits one complete text per row.
        let (text, tool_calls, usage) = assemble_sse(body)?;
        return Ok((Completion { text, tool_calls }, usage));
    }

    let parsed: ChatCompletionResponse = serde_json::from_str(body)
        .map_err(|e| Error::Process(format!("LLM API response parse failed: {}", e)))?;
    let choice = parsed
        .choices
        .first()
        .ok_or_else(|| Error::Process("LLM API response has no choice content".to_string()))?;
    // A tool-calls-only response legitimately has `content: null`. When
    // `output_schema` validation is enabled, permit empty `content: ""` to
    // reach local schema validation so `validation_retries` can issue a
    // correction request instead of aborting early.
    let text = choice.message.content.clone().unwrap_or_default();
    if !allow_empty_content && text.is_empty() && choice.message.tool_calls.is_none() {
        return Err(Error::Process(
            "LLM API response has no choice content".to_string(),
        ));
    }
    Ok((
        Completion {
            text,
            tool_calls: choice.message.tool_calls.clone(),
        },
        parsed.usage,
    ))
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
fn assemble_sse(body: &str) -> Result<(String, Option<Value>, Option<RawUsage>), Error> {
    let mut content = String::new();
    let mut calls: std::collections::BTreeMap<u64, (Option<String>, Option<String>, String)> =
        std::collections::BTreeMap::new();
    let mut last_usage: Option<RawUsage> = None;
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
        if let Some(usage_val) = chunk.get("usage").filter(|v| !v.is_null()) {
            if let Ok(usage) = serde_json::from_value::<RawUsage>(usage_val.clone()) {
                last_usage = Some(usage);
            }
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
    Ok((content, tool_calls, last_usage))
}

struct LlmProcessorBuilder;

fn build_llm_from_config(
    config: LlmProcessorConfig,
    clock: Arc<dyn Clock>,
) -> Result<Arc<dyn Processor>, Error> {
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
    if let Some(field) = &config.field {
        if field.trim().is_empty() {
            return Err(Error::Config(
                "llm processor: 'field' must not be empty".to_string(),
            ));
        }
    }
    if config.concurrency == 0 {
        return Err(Error::Config(
            "llm processor: 'concurrency' must be at least 1".to_string(),
        ));
    }
    if config.validation_retries > MAX_VALIDATION_RETRIES {
        return Err(Error::Config(format!(
            "llm processor: 'validation_retries' must be between 0 and {MAX_VALIDATION_RETRIES}, got {}",
            config.validation_retries
        )));
    }
    if config.validation_retries > 0 && config.output_schema.is_none() {
        return Err(Error::Config(
            "llm processor: 'validation_retries' > 0 requires 'output_schema' to be configured"
                .to_string(),
        ));
    }
    let output_validator = match &config.output_schema {
        Some(schema) => Some(OutputValidator::compile(schema)?),
        None => None,
    };

    let template = match &config.prompt_template {
        Some(raw) => Some(parse_prompt_template(raw, config.field.as_deref())?),
        None => None,
    };

    match (&config.field, &template) {
        (None, None) => {
            return Err(Error::Config(
                "llm processor: 'field' is required when 'prompt_template' is not set".to_string(),
            ));
        }
        (None, Some(parsed)) if parsed.columns.is_empty() => {
            return Err(Error::Config(
                "llm processor: 'field' is required unless 'prompt_template' references at least one column via '{{column_name}}'"
                    .to_string(),
            ));
        }
        _ => {}
    }

    let runtime = AiRuntime::build_with_clock(
        "llm processor",
        config.timeout_ms,
        &config.api_base,
        config.rate_limit.as_ref(),
        config.circuit_breaker.as_ref(),
        clock,
    )?;
    Ok(Arc::new(LlmProcessor {
        config,
        runtime,
        template,
        output_validator,
        error_policy: AtomicU8::new(0),
        metrics: RwLock::new(None),
    }))
}

impl LlmProcessorBuilder {
    #[cfg(test)]
    pub(crate) fn build_with_clock(
        config: &Option<Value>,
        clock: Arc<dyn Clock>,
    ) -> Result<Arc<dyn Processor>, Error> {
        let config: LlmProcessorConfig = parse_config(config, "llm processor")?;
        build_llm_from_config(config, clock)
    }
}

impl ProcessorBuilder for LlmProcessorBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        config: &Option<Value>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        let config: LlmProcessorConfig = parse_config(config, "llm processor")?;
        build_llm_from_config(config, Arc::new(SystemClock::new()))
    }
}

fn parse_prompt_template(template: &str, field: Option<&str>) -> Result<ParsedTemplate, Error> {
    let mut segments = Vec::new();
    let mut columns = Vec::new();
    let mut col_indices: HashMap<String, usize> = HashMap::new();
    let mut pos = 0usize;

    while pos < template.len() {
        let Some(rel_open) = template[pos..].find("{{") else {
            push_literal(&mut segments, &template[pos..]);
            break;
        };
        let open_idx = pos + rel_open;
        let after_open = open_idx + 2;
        let Some(rel_close) = template[after_open..].find("}}") else {
            push_literal(&mut segments, &template[pos..]);
            break;
        };
        let close_idx = after_open + rel_close;

        // If another `{{` appears before `}}`, treat up to that `{{` as literal.
        if let Some(nested) = template[after_open..close_idx].find("{{") {
            let next_open = after_open + nested;
            push_literal(&mut segments, &template[pos..next_open]);
            pos = next_open;
            continue;
        }

        if open_idx > pos {
            push_literal(&mut segments, &template[pos..open_idx]);
        }

        let raw_name = template[after_open..close_idx].trim();
        if raw_name.is_empty() {
            return Err(Error::Config(
                "llm processor: empty placeholder '{{}}' in 'prompt_template'".to_string(),
            ));
        }

        let col_name = if raw_name == "value" {
            match field {
                Some(f) => f.to_string(),
                None => "value".to_string(),
            }
        } else {
            raw_name.to_string()
        };

        let col_idx = match col_indices.get(&col_name) {
            Some(&idx) => idx,
            None => {
                let idx = columns.len();
                columns.push(col_name.clone());
                col_indices.insert(col_name, idx);
                idx
            }
        };
        segments.push(TemplateSegment::Column(col_idx));
        pos = close_idx + 2;
    }

    Ok(ParsedTemplate { segments, columns })
}

fn push_literal(segments: &mut Vec<TemplateSegment>, text: &str) {
    if text.is_empty() {
        return;
    }
    if let Some(TemplateSegment::Literal(prev)) = segments.last_mut() {
        prev.push_str(text);
    } else {
        segments.push(TemplateSegment::Literal(text.to_string()));
    }
}

fn render_template_rows(
    batch: &MessageBatch,
    parsed: &ParsedTemplate,
) -> Result<Vec<String>, Error> {
    let schema = batch.schema();
    let format_options = FormatOptions::default();
    let mut resolved: Vec<(&Arc<dyn Array>, ArrayFormatter<'_>)> =
        Vec::with_capacity(parsed.columns.len());

    for col_name in &parsed.columns {
        let col_idx = schema
            .fields()
            .iter()
            .position(|f| f.name() == col_name)
            .ok_or_else(|| {
                Error::Process(format!(
                    "llm processor: input column '{}' not found",
                    col_name
                ))
            })?;
        let column = batch.column(col_idx);
        let formatter = ArrayFormatter::try_new(column.as_ref(), &format_options).map_err(|e| {
            Error::Process(format!(
                "llm processor: failed to format column '{}': {e}",
                col_name
            ))
        })?;
        resolved.push((column, formatter));
    }

    let rows = batch.num_rows();
    let mut prompts = Vec::with_capacity(rows);
    for row in 0..rows {
        let mut prompt = String::new();
        for segment in &parsed.segments {
            match segment {
                TemplateSegment::Literal(lit) => prompt.push_str(lit),
                TemplateSegment::Column(idx) => {
                    let (array, formatter) = &resolved[*idx];
                    if !array.is_null(row) {
                        write!(&mut prompt, "{}", formatter.value(row)).map_err(|e| {
                            Error::Process(format!("llm processor: template render failed: {e}"))
                        })?;
                    }
                }
            }
        }
        prompts.push(prompt);
    }
    Ok(prompts)
}

/// Protocol variant of the strict column reader: null input rows come back
/// as `None` entries instead of failing the batch, so they can participate
/// in the row-error protocol. Configuration-level failures (column missing,
/// wrong type) remain errors.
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

#[cfg(test)]
#[path = "llm_tests.rs"]
mod tests;
