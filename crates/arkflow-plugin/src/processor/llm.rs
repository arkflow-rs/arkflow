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
use std::sync::Arc;

use arkflow_core::component::{register_processor_metadata, ComponentMetadata};
use arkflow_core::error_helpers::parse_config;
use arkflow_core::processor::{register_processor_builder, Processor, ProcessorBuilder};
use arkflow_core::{Error, MessageBatch, MessageBatchRef, ProcessResult, Resource};
use async_trait::async_trait;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, StringArray};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use futures_util::StreamExt;
use futures_util::TryStreamExt;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::warn;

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
                "on_error": {"type": "string", "enum": ["fail", "skip", "error_column"], "default": "fail", "description": "Row-level error policy applied after retries are exhausted or on non-retryable 4xx: 'fail' fails the whole batch (default), 'skip' drops failed rows, 'error_column' keeps failed rows with NULL outputs and writes the error to 'error_field'."},
                "error_field": {"type": "string", "default": "llm_error", "description": "Name of the appended Utf8 error column when 'on_error' is 'error_column'. Defaults to 'llm_error'."}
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

/// Row-level error handling policy applied once retries are exhausted or on
/// non-retryable 4xx / response errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum OnErrorMode {
    #[default]
    Fail,
    Skip,
    ErrorColumn,
}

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
    on_error: OnErrorMode,
    #[serde(default = "default_error_field")]
    error_field: String,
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
fn default_error_field() -> String {
    "llm_error".to_string()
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
    client: Client,
    template: Option<ParsedTemplate>,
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

        self.reject_column_collisions(&msg_batch)?;
        let prompts = self.build_prompts(&msg_batch)?;

        match self.config.on_error {
            OnErrorMode::Fail => {
                let completions = self.complete_all_fail_fast(prompts).await?;
                let response_texts: Vec<Option<String>> = completions
                    .iter()
                    .map(|completion| Some(completion.text.clone()))
                    .collect();
                let batch =
                    append_nullable_column(&msg_batch, &self.config.target_field, &response_texts)?;
                let batch = match &self.config.tool_calls_column {
                    None => batch,
                    Some(column) => {
                        let tool_call_texts: Vec<Option<String>> = completions
                            .iter()
                            .map(|completion| {
                                Some(match &completion.tool_calls {
                                    Some(tool_calls) => tool_calls.to_string(),
                                    None => String::new(),
                                })
                            })
                            .collect();
                        append_nullable_column(&batch, column, &tool_call_texts)?
                    }
                };
                Ok(ProcessResult::Single(Arc::new(batch)))
            }
            OnErrorMode::Skip => {
                let outcomes = self.complete_all_collect(prompts).await;
                let mut keep_mask = Vec::with_capacity(rows);
                let mut response_texts = Vec::with_capacity(rows);
                let mut tool_call_texts = Vec::with_capacity(rows);

                for (row_idx, outcome) in outcomes.into_iter().enumerate() {
                    match outcome {
                        Ok(completion) => {
                            keep_mask.push(true);
                            response_texts.push(Some(completion.text));
                            if self.config.tool_calls_column.is_some() {
                                tool_call_texts.push(Some(match completion.tool_calls {
                                    Some(tool_calls) => tool_calls.to_string(),
                                    None => String::new(),
                                }));
                            }
                        }
                        Err(err) => {
                            warn!("llm processor: skipping failed row {row_idx}: {err}");
                            keep_mask.push(false);
                        }
                    }
                }

                let filtered_record_batch = if keep_mask.iter().all(|&keep| keep) {
                    msg_batch.record_batch().clone()
                } else {
                    filter_record_batch(msg_batch.record_batch(), &BooleanArray::from(keep_mask))
                        .map_err(|e| {
                            Error::Process(format!("llm processor: row filtering failed: {e}"))
                        })?
                };
                let batch = MessageBatch::new_arrow(filtered_record_batch);
                let batch =
                    append_nullable_column(&batch, &self.config.target_field, &response_texts)?;
                let batch = match &self.config.tool_calls_column {
                    None => batch,
                    Some(column) => append_nullable_column(&batch, column, &tool_call_texts)?,
                };
                Ok(ProcessResult::Single(Arc::new(batch)))
            }
            OnErrorMode::ErrorColumn => {
                let outcomes = self.complete_all_collect(prompts).await;
                let mut response_texts = Vec::with_capacity(rows);
                let mut tool_call_texts = Vec::with_capacity(rows);
                let mut error_texts = Vec::with_capacity(rows);

                for (row_idx, outcome) in outcomes.into_iter().enumerate() {
                    match outcome {
                        Ok(completion) => {
                            response_texts.push(Some(completion.text));
                            if self.config.tool_calls_column.is_some() {
                                tool_call_texts.push(Some(match completion.tool_calls {
                                    Some(tool_calls) => tool_calls.to_string(),
                                    None => String::new(),
                                }));
                            }
                            error_texts.push(None);
                        }
                        Err(err) => {
                            warn!("llm processor: row {row_idx} failed: {err}");
                            response_texts.push(None);
                            if self.config.tool_calls_column.is_some() {
                                tool_call_texts.push(None);
                            }
                            error_texts.push(Some(err.to_string()));
                        }
                    }
                }

                let batch =
                    append_nullable_column(&msg_batch, &self.config.target_field, &response_texts)?;
                let batch = match &self.config.tool_calls_column {
                    None => batch,
                    Some(column) => append_nullable_column(&batch, column, &tool_call_texts)?,
                };
                let batch =
                    append_nullable_column(&batch, &self.config.error_field, &error_texts)?;
                Ok(ProcessResult::Single(Arc::new(batch)))
            }
        }
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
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
        if self.config.on_error == OnErrorMode::ErrorColumn {
            if self.config.error_field == self.config.target_field {
                return Err(Error::Process(format!(
                    "llm processor: error_field '{}' must differ from target_field",
                    self.config.error_field
                )));
            }
            if self.config.tool_calls_column.as_deref() == Some(self.config.error_field.as_str()) {
                return Err(Error::Process(format!(
                    "llm processor: error_field '{}' must differ from tool_calls_column",
                    self.config.error_field
                )));
            }
            if schema.column_with_name(&self.config.error_field).is_some() {
                return Err(Error::Process(format!(
                    "llm processor: target field '{}' already exists",
                    self.config.error_field
                )));
            }
        }
        Ok(())
    }

    fn build_prompts(&self, batch: &MessageBatch) -> Result<Vec<String>, Error> {
        if let Some(parsed) = &self.template {
            render_template_rows(batch, parsed)
        } else {
            let field = self.config.field.as_deref().ok_or_else(|| {
                Error::Process(
                    "llm processor: 'field' is required when 'prompt_template' is unset"
                        .to_string(),
                )
            })?;
            let texts = extract_string_column(batch, field)?;
            Ok(texts.into_iter().map(str::to_string).collect())
        }
    }

    /// One request per row; results are collected in row order while at
    /// most `concurrency` requests are in flight. The first row failure
    /// short-circuits: in-flight requests are dropped rather than awaited.
    async fn complete_all_fail_fast(&self, prompts: Vec<String>) -> Result<Vec<Completion>, Error> {
        futures_util::stream::iter(prompts.into_iter().map(|prompt| self.complete(prompt)))
            .buffered(self.config.concurrency)
            .try_collect()
            .await
    }

    /// One request per row; results are collected in row order while at
    /// most `concurrency` requests are in flight. Individual row failures are
    /// preserved so callers can apply `skip` or `error_column` handling.
    async fn complete_all_collect(&self, prompts: Vec<String>) -> Vec<Result<Completion, Error>> {
        futures_util::stream::iter(prompts.into_iter().map(|prompt| self.complete(prompt)))
            .buffered(self.config.concurrency)
            .collect()
            .await
    }

    async fn complete(&self, user_content: String) -> Result<Completion, Error> {
        let mut messages = Vec::new();
        if let Some(system_prompt) = &self.config.system_prompt {
            messages.push(json!({"role": "system", "content": system_prompt}));
        }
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
        if config.on_error == OnErrorMode::ErrorColumn && config.error_field.trim().is_empty() {
            return Err(Error::Config(
                "llm processor: 'error_field' must not be empty when 'on_error' is 'error_column'"
                    .to_string(),
            ));
        }

        let template = match &config.prompt_template {
            Some(raw) => Some(parse_prompt_template(raw, config.field.as_deref())?),
            None => None,
        };

        match (&config.field, &template) {
            (None, None) => {
                return Err(Error::Config(
                    "llm processor: 'field' is required when 'prompt_template' is not set"
                        .to_string(),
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

        let client = crate::http_util::build_http_client(config.timeout_ms, &config.api_base)?;
        Ok(Arc::new(LlmProcessor {
            config,
            client,
            template,
        }))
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

fn extract_string_column<'a>(batch: &'a MessageBatch, field: &str) -> Result<Vec<&'a str>, Error> {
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
            return Err(Error::Process(format!(
                "llm processor: column '{}' has a null value at row {row}; LLM calls require non-null text",
                field
            )));
        }
        let value = downcast_value(column, row)?;
        texts.push(value);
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

fn append_nullable_column(
    batch: &MessageBatch,
    target_field: &str,
    values: &[Option<String>],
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
    let array_values: Vec<Option<&str>> = values.iter().map(|v| v.as_deref()).collect();
    columns.push(Arc::new(StringArray::from(array_values)));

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
}

#[cfg(test)]
mod enhanced_tests {
    use super::tests::test_resource;
    use super::*;
    use datafusion::arrow::array::{BooleanArray, Int64Array};
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    fn build_from_json(config: Value) -> Result<Arc<dyn Processor>, Error> {
        LlmProcessorBuilder.build(None, &Some(config), &test_resource())
    }

    fn completion_json(text: &str) -> Value {
        json!({
            "choices": [{"message": {"role": "assistant", "content": text}}]
        })
    }

    struct DynamicResponder<F>(F);

    impl<F> Respond for DynamicResponder<F>
    where
        F: Fn(&Request) -> ResponseTemplate + Send + Sync,
    {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            (self.0)(request)
        }
    }

    #[test]
    fn field_optional_iff_prompt_template_references_columns() {
        // Missing field and missing prompt_template -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
        }))
        .is_err());

        // Missing field with literal-only prompt_template -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "prompt_template": "Static prompt with no column references",
        }))
        .is_err());

        // Empty placeholder {{}} -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "prompt_template": "Hello {{}}",
        }))
        .is_err());

        // Empty field -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "field": "   ",
            "prompt_template": "{{context}}",
        }))
        .is_err());

        // error_column with empty error_field -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "field": "text",
            "on_error": "error_column",
            "error_field": "",
        }))
        .is_err());

        // Missing field with column placeholders -> ok
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "prompt_template": "Context:\n{{context}}\n\nQuestion: {{question}}",
        }))
        .is_ok());
    }

    #[tokio::test]
    async fn multi_column_template_rendering_handles_non_string_and_nulls() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let prompt = body["messages"][0]["content"].as_str().unwrap();
                ResponseTemplate::new(200).set_body_json(completion_json(&format!("ans:{prompt}")))
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "prompt_template": "Context:{{context}}|Q:{{question}}|Score:{{score}}|Flag:{{flag}}",
            "concurrency": 2,
        }))
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("context", DataType::Utf8, true),
            Field::new("question", DataType::Utf8, true),
            Field::new("score", DataType::Int64, true),
            Field::new("flag", DataType::Boolean, true),
        ]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("ctx1"), None])),
                    Arc::new(StringArray::from(vec![Some("q1"), Some("q2")])),
                    Arc::new(Int64Array::from(vec![Some(42), None])),
                    Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
                ],
            )
            .unwrap(),
        ));

        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };
        let responses = output
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            responses.value(0),
            "ans:Context:ctx1|Q:q1|Score:42|Flag:true"
        );
        assert_eq!(responses.value(1), "ans:Context:|Q:q2|Score:|Flag:false");
    }

    #[tokio::test]
    async fn response_format_is_passed_verbatim_in_request_body() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(completion_json("{\"ok\":true}")))
            .mount(&server)
            .await;

        let response_format = json!({
            "type": "json_schema",
            "json_schema": {
                "name": "extraction",
                "strict": true,
                "schema": {
                    "type": "object",
                    "properties": {
                        "ok": {"type": "boolean"}
                    },
                    "required": ["ok"]
                }
            }
        });

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "text",
            "response_format": response_format,
        }))
        .unwrap();

        let batch = super::tests::text_batch(vec![Some("extract")]);
        processor.process(batch).await.unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = requests[0].body_json().unwrap();
        assert_eq!(body["response_format"], response_format);
    }

    #[tokio::test]
    async fn on_error_error_column_handles_partial_batch_http_400() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let content = body["messages"][0]["content"].as_str().unwrap();
                if content == "bad" {
                    ResponseTemplate::new(400)
                        .set_body_string(r#"{"error":{"message":"content filter triggered"}}"#)
                } else {
                    ResponseTemplate::new(200).set_body_json(json!({
                        "choices": [{
                            "message": {
                                "role": "assistant",
                                "content": format!("ok-{content}"),
                                "tool_calls": [{"id": "c1", "type": "function", "function": {"name": "fn", "arguments": "{}"}}]
                            }
                        }]
                    }))
                }
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "text",
            "tool_calls_column": "calls",
            "on_error": "error_column",
            "retry_count": 3,
        }))
        .unwrap();

        let batch = super::tests::text_batch(vec![Some("good1"), Some("bad"), Some("good2")]);
        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };

        // Non-retryable 400 must not trigger retries: 3 rows -> 3 requests.
        assert_eq!(server.received_requests().await.unwrap().len(), 3);
        assert_eq!(output.num_rows(), 3);

        let response_col = output
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let calls_col = output
            .column_by_name("calls")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let error_col = output
            .column_by_name("llm_error")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(response_col.value(0), "ok-good1");
        assert!(response_col.is_null(1), "failed row response must be NULL");
        assert_eq!(response_col.value(2), "ok-good2");

        assert!(!calls_col.is_null(0));
        assert!(calls_col.is_null(1), "failed row tool_calls must be NULL");
        assert!(!calls_col.is_null(2));

        assert!(error_col.is_null(0), "succeeded row error must be NULL");
        assert!(!error_col.is_null(1));
        assert!(
            error_col.value(1).contains("400") && error_col.value(1).contains("content filter"),
            "unexpected error column text: {}",
            error_col.value(1)
        );
        assert!(error_col.is_null(2), "succeeded row error must be NULL");
    }

    #[tokio::test]
    async fn on_error_skip_drops_failed_rows_and_handles_all_failed() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let content = body["messages"][0]["content"].as_str().unwrap();
                if content.starts_with("fail") {
                    ResponseTemplate::new(400).set_body_string(r#"{"error":"rejected"}"#)
                } else {
                    ResponseTemplate::new(200).set_body_json(completion_json(&format!("ok-{content}")))
                }
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "text",
            "on_error": "skip",
        }))
        .unwrap();

        // Partial failure: keep only succeeded rows in order.
        let batch = super::tests::text_batch(vec![Some("a"), Some("fail1"), Some("b")]);
        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };
        assert_eq!(output.num_rows(), 2);
        let text_col = output
            .column_by_name("text")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let resp_col = output
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text_col.value(0), "a");
        assert_eq!(resp_col.value(0), "ok-a");
        assert_eq!(text_col.value(1), "b");
        assert_eq!(resp_col.value(1), "ok-b");

        // All rows fail -> empty batch with output schema.
        let all_fail = super::tests::text_batch(vec![Some("fail1"), Some("fail2")]);
        let result = processor.process(all_fail).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single empty batch");
        };
        assert_eq!(output.num_rows(), 0);
        assert!(output.schema().column_with_name("response").is_some());
    }

    #[tokio::test]
    async fn backward_compatible_value_placeholder_with_wiremock() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let prompt = body["messages"][0]["content"].as_str().unwrap();
                ResponseTemplate::new(200).set_body_json(completion_json(&format!("done:{prompt}")))
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "text",
            "prompt_template": "Summarize: {{value}}",
        }))
        .unwrap();

        let batch = super::tests::text_batch(vec![Some("hello world")]);
        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };
        let resp_col = output
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp_col.value(0), "done:Summarize: hello world");

        let requests = server.received_requests().await.unwrap();
        let body: Value = requests[0].body_json().unwrap();
        assert!(body.get("response_format").is_none());
    }

    #[tokio::test]
    async fn on_error_error_column_applies_after_retries_exhausted_with_custom_field() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let content = body["messages"][0]["content"].as_str().unwrap();
                if content == "flaky" {
                    ResponseTemplate::new(500).set_body_string(r#"{"error":"server error"}"#)
                } else {
                    ResponseTemplate::new(200).set_body_json(completion_json("ok"))
                }
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "text",
            "on_error": "error_column",
            "error_field": "custom_err",
            "retry_count": 1,
        }))
        .unwrap();

        let batch = super::tests::text_batch(vec![Some("healthy"), Some("flaky")]);
        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };

        // 1 request for "healthy" + 2 attempts (initial + 1 retry) for "flaky" = 3 requests.
        assert_eq!(server.received_requests().await.unwrap().len(), 3);

        let response_col = output
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let err_col = output
            .column_by_name("custom_err")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();

        assert_eq!(response_col.value(0), "ok");
        assert!(err_col.is_null(0));
        assert!(response_col.is_null(1));
        assert!(err_col.value(1).contains("500"));
    }

    #[tokio::test]
    async fn template_combines_value_placeholder_and_named_column() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let prompt = body["messages"][0]["content"].as_str().unwrap();
                ResponseTemplate::new(200).set_body_json(completion_json(prompt))
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "question",
            "prompt_template": "Role={{role}} Q={{value}}",
        }))
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("role", DataType::Utf8, true),
            Field::new("question", DataType::Utf8, true),
        ]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("admin")])),
                    Arc::new(StringArray::from(vec![Some("status?")])),
                ],
            )
            .unwrap(),
        ));

        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };
        let resp_col = output
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp_col.value(0), "Role=admin Q=status?");
    }
}
