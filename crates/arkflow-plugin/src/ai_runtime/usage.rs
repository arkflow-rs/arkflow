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
