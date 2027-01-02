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

//! Pure-Rust JSON Schema validation and correction-prompt formatting for `llm`
//! structured outputs (`output_schema` + `validation_retries`).

use arkflow_core::Error;
use serde_json::Value;

const MAX_SUMMARY_ERRORS: usize = 3;
const MAX_SUMMARY_CHARS: usize = 500;

/// Compiled JSON Schema validator built once at processor construction.
pub(crate) struct OutputValidator {
    validator: jsonschema::Validator,
}

impl OutputValidator {
    /// Validate that `schema` is a legal JSON Schema document and compile it.
    /// Rejects non-objects, meta-schema violations, and uncompilable `$ref`s
    /// at build time with explicit `'output_schema'` error attribution.
    pub(crate) fn compile(schema: &Value) -> Result<Self, Error> {
        if !schema.is_object() {
            return Err(Error::Config(
                "llm processor: 'output_schema' must be a JSON Schema object".to_string(),
            ));
        }
        if let Err(err) = jsonschema::meta::validate(schema) {
            return Err(Error::Config(format!(
                "llm processor: invalid 'output_schema': {err}"
            )));
        }
        let validator = jsonschema::options()
            .should_validate_formats(true)
            .build(schema)
            .map_err(|err| {
                Error::Config(format!("llm processor: invalid 'output_schema': {err}"))
            })?;
        Ok(Self { validator })
    }

    /// Parse `text` strictly as standard JSON (no Markdown fences or surrounding
    /// prose) and validate it against the compiled schema.
    ///
    /// Returns `Ok(())` on success or `Err(summary)` containing up to 3 errors
    /// with JSON paths and categories, truncated to at most 500 characters.
    pub(crate) fn validate_json_text(&self, text: &str) -> Result<(), String> {
        let instance: Value = serde_json::from_str(text).map_err(|err| {
            truncate_summary(&format!("invalid JSON at /: {err}"), MAX_SUMMARY_CHARS)
        })?;

        let mut parts: Vec<String> = Vec::new();
        for err in self
            .validator
            .iter_errors(&instance)
            .take(MAX_SUMMARY_ERRORS)
        {
            let path = err.instance_path().to_string();
            let location = if path.is_empty() { "/" } else { path.as_str() };
            parts.push(format!("{location}: {err}"));
        }
        if parts.is_empty() {
            return Ok(());
        }
        Err(truncate_summary(&parts.join("; "), MAX_SUMMARY_CHARS))
    }
}

/// Build the user correction turn for a structured-output validation retry.
/// Embeds the bounded validation error summary without repeating the schema.
pub(crate) fn build_correction_message(error_summary: &str) -> String {
    let bounded = truncate_summary(error_summary, MAX_SUMMARY_CHARS);
    format!(
        "Your previous response failed JSON Schema validation:\n{bounded}\n\
         Return ONLY valid raw JSON that conforms to the required schema. \
         Do not wrap it in Markdown code fences or include any explanatory text."
    )
}

/// Truncate `text` to at most `max_chars` Unicode scalar values.
fn truncate_summary(text: &str, max_chars: usize) -> String {
    match text.char_indices().nth(max_chars) {
        Some((byte_idx, _)) => text[..byte_idx].to_string(),
        None => text.to_string(),
    }
}
