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

//! OpenAI-compatible `usage` extraction with deterministic client-side
//! `ceil(chars / 4)` fallback estimation.

use serde::Deserialize;

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct RawUsage {
    #[serde(default)]
    pub(crate) prompt_tokens: Option<u64>,
    #[serde(default)]
    pub(crate) completion_tokens: Option<u64>,
    #[serde(default)]
    pub(crate) total_tokens: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SettledUsage {
    pub(crate) tokens_in: u64,
    pub(crate) tokens_out: u64,
    pub(crate) budget_tokens: u64,
}

/// Best-effort extraction of an OpenAI-compatible `usage` object from a raw
/// HTTP 200 response body (standard JSON or SSE `data:` frames) so consumed
/// tokens are still settled when domain response parsing fails (e.g. empty
/// `choices` or malformed content).
pub(crate) fn extract_raw_usage(body: &str) -> Option<RawUsage> {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(body) {
        if let Some(usage_val) = value.get("usage").filter(|v| !v.is_null()) {
            if let Ok(usage) = serde_json::from_value::<RawUsage>(usage_val.clone()) {
                return Some(usage);
            }
        }
        return None;
    }
    // Fallback for SSE stream bodies that failed mid-stream after emitting a
    // usage frame.
    let mut last_usage = None;
    for line in body.lines() {
        let Some(payload) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = payload.trim();
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        if let Ok(chunk) = serde_json::from_str::<serde_json::Value>(payload) {
            if let Some(usage_val) = chunk.get("usage").filter(|v| !v.is_null()) {
                if let Ok(usage) = serde_json::from_value::<RawUsage>(usage_val.clone()) {
                    last_usage = Some(usage);
                }
            }
        }
    }
    last_usage
}

/// Client-side token approximation: `ceil(chars / 4)` (Unicode scalar values).
pub(crate) fn estimate_tokens(chars: usize) -> u64 {
    chars.div_ceil(4) as u64
}

impl SettledUsage {
    /// Resolve input, output, and budget token counts from an optional OpenAI
    /// `usage` payload, falling back to `ceil(chars / 4)` when absent.
    pub(crate) fn from_raw(
        raw: Option<RawUsage>,
        prompt_chars: usize,
        completion_chars: usize,
        has_completion: bool,
    ) -> Self {
        let est_in = estimate_tokens(prompt_chars);
        let est_out = if has_completion {
            estimate_tokens(completion_chars)
        } else {
            0
        };

        let Some(usage) = raw else {
            return Self {
                tokens_in: est_in,
                tokens_out: est_out,
                budget_tokens: est_in.saturating_add(est_out),
            };
        };

        if usage.prompt_tokens.is_none()
            && usage.completion_tokens.is_none()
            && usage.total_tokens.is_none()
        {
            return Self {
                tokens_in: est_in,
                tokens_out: est_out,
                budget_tokens: est_in.saturating_add(est_out),
            };
        }

        if !has_completion {
            // Embedding response: input tokens only.
            let tokens_in = usage.prompt_tokens.or(usage.total_tokens).unwrap_or(est_in);
            let budget_tokens = usage.total_tokens.unwrap_or(tokens_in);
            return Self {
                tokens_in,
                tokens_out: 0,
                budget_tokens,
            };
        }

        // Chat completion response: prefer explicit usage fields, fill any
        // missing leg from the client-side estimator.
        let tokens_in = usage.prompt_tokens.unwrap_or(est_in);
        let tokens_out = usage.completion_tokens.unwrap_or(est_out);
        let budget_tokens = usage
            .total_tokens
            .unwrap_or_else(|| tokens_in.saturating_add(tokens_out));
        Self {
            tokens_in,
            tokens_out,
            budget_tokens,
        }
    }
}
