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

//! Shared AI call runtime (`ai-call-runtime` capability).
//!
//! Provides per-processor-instance request/token rate limiting, circuit
//! breaking, OpenAI-compatible usage extraction (with deterministic client-side
//! `ceil(chars / 4)` fallback), structured JSON Schema output validation, and
//! governed HTTP execution with metrics reporting for `llm` and `embedding`.

pub(crate) mod circuit_breaker;
pub(crate) mod clock;
pub(crate) mod http;
pub(crate) mod rate_limit;
pub(crate) mod usage;
pub(crate) mod validation;

use std::sync::atomic::Ordering;
use std::sync::Arc;

use arkflow_core::executor::metrics::ChainMetrics;
use arkflow_core::Error;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::http_util::build_http_client;
use crate::retry::RetryConfig;

pub(crate) use circuit_breaker::AiCircuitBreaker;
#[cfg(test)]
pub(crate) use clock::MockClock;
pub(crate) use clock::{Clock, SystemClock};
pub(crate) use rate_limit::AiRateLimiter;
pub(crate) use usage::{RawUsage, SettledUsage};
pub(crate) use validation::{build_correction_message, OutputValidator};

pub(crate) const MAX_RATE_LIMIT_WAIT_MS: u64 = 300_000;
pub(crate) const DEFAULT_RATE_LIMIT_WAIT_MS: u64 = 30_000;

pub(crate) const DEFAULT_CB_FAILURE_THRESHOLD: usize = 5;
pub(crate) const MAX_CB_FAILURE_THRESHOLD: usize = 100;
pub(crate) const DEFAULT_CB_COOLDOWN_MS: u64 = 30_000;
pub(crate) const MIN_CB_COOLDOWN_MS: u64 = 1_000;
pub(crate) const MAX_CB_COOLDOWN_MS: u64 = 3_600_000;
pub(crate) const DEFAULT_CB_HALF_OPEN_MAX_CALLS: usize = 1;
pub(crate) const MAX_CB_HALF_OPEN_MAX_CALLS: usize = 10;

fn default_max_wait_ms() -> u64 {
    DEFAULT_RATE_LIMIT_WAIT_MS
}
fn default_failure_threshold() -> usize {
    DEFAULT_CB_FAILURE_THRESHOLD
}
fn default_cooldown_ms() -> u64 {
    DEFAULT_CB_COOLDOWN_MS
}
fn default_half_open_max_calls() -> usize {
    DEFAULT_CB_HALF_OPEN_MAX_CALLS
}

/// Shared `rate_limit` configuration block for AI processors (`llm`, `embedding`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AiRateLimitConfig {
    /// Maximum HTTP attempts per minute (burst capacity equals this value).
    #[serde(default)]
    pub requests_per_minute: Option<u64>,
    /// Client-side approximate token budget per minute (`usage` preferred,
    /// `ceil(chars / 4)` fallback).
    #[serde(default)]
    pub tokens_per_minute: Option<u64>,
    /// Upper bound on time spent waiting for rate-limit or token-budget
    /// capacity (0..=300000 ms, default 30000; 0 fails immediately when
    /// capacity is unavailable).
    #[serde(default = "default_max_wait_ms")]
    pub max_wait_ms: u64,
}

/// Shared `circuit_breaker` configuration block for AI processors (`llm`, `embedding`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AiCircuitBreakerConfig {
    /// Consecutive transient logical-call failures required to open the circuit
    /// (1..=100, default 5).
    #[serde(default = "default_failure_threshold")]
    pub failure_threshold: usize,
    /// Cooldown duration in milliseconds while the circuit stays open before
    /// allowing half-open probes (1000..=3600000, default 30000).
    #[serde(default = "default_cooldown_ms")]
    pub cooldown_ms: u64,
    /// Maximum probe calls allowed in half-open state before closing
    /// (1..=10, default 1).
    #[serde(default = "default_half_open_max_calls")]
    pub half_open_max_calls: usize,
}

impl Default for AiCircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: DEFAULT_CB_FAILURE_THRESHOLD,
            cooldown_ms: DEFAULT_CB_COOLDOWN_MS,
            half_open_max_calls: DEFAULT_CB_HALF_OPEN_MAX_CALLS,
        }
    }
}

/// JSON Schema fragment for the `rate_limit` configuration property.
pub(crate) fn rate_limit_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "description": "Optional per-instance request-rate and token-budget rate limiter.",
        "properties": {
            "requests_per_minute": {
                "type": "integer",
                "minimum": 1,
                "description": "Maximum HTTP attempts per minute (initial burst equals this quota). Omit for unlimited."
            },
            "tokens_per_minute": {
                "type": "integer",
                "minimum": 1,
                "description": "Approximate token budget per minute settled from response usage (or ceil(chars/4) fallback). Omit for unlimited."
            },
            "max_wait_ms": {
                "type": "integer",
                "minimum": 0,
                "maximum": MAX_RATE_LIMIT_WAIT_MS,
                "default": DEFAULT_RATE_LIMIT_WAIT_MS,
                "description": "Maximum wait time in milliseconds when rate-limit or token-budget capacity is exhausted (0..=300000; 0 fails immediately). Defaults to 30000."
            }
        }
    })
}

/// JSON Schema fragment for the `circuit_breaker` configuration property.
pub(crate) fn circuit_breaker_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "description": "Optional per-instance circuit breaker tripping on consecutive transient failures (429/5xx/transport/timeout).",
        "properties": {
            "failure_threshold": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_CB_FAILURE_THRESHOLD,
                "default": DEFAULT_CB_FAILURE_THRESHOLD,
                "description": "Consecutive transient logical-call failures required to open the circuit (1..=100). Defaults to 5."
            },
            "cooldown_ms": {
                "type": "integer",
                "minimum": MIN_CB_COOLDOWN_MS,
                "maximum": MAX_CB_COOLDOWN_MS,
                "default": DEFAULT_CB_COOLDOWN_MS,
                "description": "Cooldown duration in milliseconds while open before half-open probing (1000..=3600000). Defaults to 30000."
            },
            "half_open_max_calls": {
                "type": "integer",
                "minimum": 1,
                "maximum": MAX_CB_HALF_OPEN_MAX_CALLS,
                "default": DEFAULT_CB_HALF_OPEN_MAX_CALLS,
                "description": "Number of probe calls allowed in half-open state; all must succeed to close the circuit (1..=10). Defaults to 1."
            }
        }
    })
}

pub(crate) fn validate_rate_limit(
    processor: &str,
    config: &AiRateLimitConfig,
) -> Result<(), Error> {
    if config.requests_per_minute == Some(0) {
        return Err(Error::Config(format!(
            "{processor}: 'rate_limit.requests_per_minute' must be greater than 0"
        )));
    }
    if config.tokens_per_minute == Some(0) {
        return Err(Error::Config(format!(
            "{processor}: 'rate_limit.tokens_per_minute' must be greater than 0"
        )));
    }
    if config.max_wait_ms > MAX_RATE_LIMIT_WAIT_MS {
        return Err(Error::Config(format!(
            "{processor}: 'rate_limit.max_wait_ms' must be between 0 and {MAX_RATE_LIMIT_WAIT_MS}, got {}",
            config.max_wait_ms
        )));
    }
    Ok(())
}

pub(crate) fn validate_circuit_breaker(
    processor: &str,
    config: &AiCircuitBreakerConfig,
) -> Result<(), Error> {
    if config.failure_threshold == 0 || config.failure_threshold > MAX_CB_FAILURE_THRESHOLD {
        return Err(Error::Config(format!(
            "{processor}: 'circuit_breaker.failure_threshold' must be between 1 and {MAX_CB_FAILURE_THRESHOLD}, got {}",
            config.failure_threshold
        )));
    }
    if config.cooldown_ms < MIN_CB_COOLDOWN_MS || config.cooldown_ms > MAX_CB_COOLDOWN_MS {
        return Err(Error::Config(format!(
            "{processor}: 'circuit_breaker.cooldown_ms' must be between {MIN_CB_COOLDOWN_MS} and {MAX_CB_COOLDOWN_MS}, got {}",
            config.cooldown_ms
        )));
    }
    if config.half_open_max_calls == 0 || config.half_open_max_calls > MAX_CB_HALF_OPEN_MAX_CALLS {
        return Err(Error::Config(format!(
            "{processor}: 'circuit_breaker.half_open_max_calls' must be between 1 and {MAX_CB_HALF_OPEN_MAX_CALLS}, got {}",
            config.half_open_max_calls
        )));
    }
    Ok(())
}

/// Per-processor-instance AI call governance runtime.
///
/// When neither `rate_limit` nor `circuit_breaker` is configured, both slots
/// remain `None` and allocate neither a rate limiter nor a circuit breaker.
pub(crate) struct AiRuntime {
    pub(crate) client: reqwest::Client,
    pub(crate) rate_limiter: Option<Arc<AiRateLimiter>>,
    pub(crate) circuit_breaker: Option<Arc<AiCircuitBreaker>>,
}

impl AiRuntime {
    pub(crate) fn build_with_clock(
        processor: &str,
        timeout_ms: u64,
        api_base: &str,
        rate_limit: Option<&AiRateLimitConfig>,
        circuit_breaker: Option<&AiCircuitBreakerConfig>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, Error> {
        let rate_limiter = match rate_limit {
            Some(cfg) => {
                validate_rate_limit(processor, cfg)?;
                Some(Arc::new(AiRateLimiter::new(
                    cfg.requests_per_minute,
                    cfg.tokens_per_minute,
                    cfg.max_wait_ms,
                    Arc::clone(&clock),
                )))
            }
            None => None,
        };
        let circuit_breaker = match circuit_breaker {
            Some(cfg) => {
                validate_circuit_breaker(processor, cfg)?;
                Some(Arc::new(AiCircuitBreaker::new(cfg, clock)))
            }
            None => None,
        };
        let client = build_http_client(timeout_ms, api_base)?;
        Ok(Self {
            client,
            rate_limiter,
            circuit_breaker,
        })
    }

    /// Execute one logical AI HTTP call under circuit breaker, rate limit,
    /// bounded transient retry, token budget settlement, and metrics recording.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_call<T, FBuild, FParse, FOutChars>(
        &self,
        component: &str,
        operation_name: &str,
        retry_config: &RetryConfig,
        metrics: Option<&ChainMetrics>,
        prompt_chars: usize,
        has_completion: bool,
        build_request: FBuild,
        parse_response: FParse,
        completion_chars_fn: FOutChars,
    ) -> Result<T, Error>
    where
        FBuild: Fn(&reqwest::Client) -> reqwest::RequestBuilder,
        FParse: Fn(&str) -> Result<(T, Option<RawUsage>), Error>,
        FOutChars: Fn(&T) -> usize,
    {
        let call_start = web_time::Instant::now();
        if let Some(m) = metrics {
            m.ai_requests_total.fetch_add(1, Ordering::Relaxed);
        }

        let record_end = |m: Option<&ChainMetrics>, failed: bool| {
            if let Some(m) = m {
                if failed {
                    m.ai_errors_total.fetch_add(1, Ordering::Relaxed);
                }
                let elapsed_us = call_start.elapsed().as_micros().min(u64::MAX as u128) as u64;
                m.ai_latency_us_total
                    .fetch_add(elapsed_us, Ordering::Relaxed);
            }
        };

        // Circuit-breaker gate runs ahead of rate limiting: open/half-open-saturated
        // calls fail fast without waiting for tokens or issuing HTTP.
        let permit = match &self.circuit_breaker {
            Some(breaker) => match breaker.acquire_permit(component, metrics) {
                Ok(permit) => Some(permit),
                Err(err) => {
                    record_end(metrics, true);
                    return Err(err);
                }
            },
            None => None,
        };

        let body = match http::send_http_with_retry(
            &self.client,
            self.rate_limiter.as_deref(),
            retry_config,
            component,
            operation_name,
            metrics,
            build_request,
        )
        .await
        {
            Ok(body) => body,
            Err(http::HttpCallError::Governance(err)) => {
                // Governance rejection (rate-limit timeout) is neither an upstream
                // transient outage nor retried; release any half-open probe slot.
                if let Some(permit) = permit {
                    permit.record_deterministic_failure();
                }
                record_end(metrics, true);
                return Err(err);
            }
            Err(http::HttpCallError::Deterministic(err)) => {
                if let Some(permit) = permit {
                    permit.record_deterministic_failure();
                }
                record_end(metrics, true);
                return Err(err);
            }
            Err(http::HttpCallError::TransientExhausted(err)) => {
                if let Some(permit) = permit {
                    permit.record_transient_failure(metrics);
                }
                record_end(metrics, true);
                return Err(err);
            }
        };

        let (parsed, raw_usage) = match parse_response(&body) {
            Ok(pair) => pair,
            Err(err) => {
                // HTTP 200 succeeded (provider may have billed tokens even when
                // the payload failed domain parsing, e.g. empty choices). Settle
                // consumed usage before returning the deterministic parse error.
                let raw_usage = usage::extract_raw_usage(&body);
                let settled = SettledUsage::from_raw(raw_usage, prompt_chars, 0, has_completion);
                if let Some(limiter) = &self.rate_limiter {
                    limiter.settle_tokens(settled.budget_tokens);
                }
                if let Some(m) = metrics {
                    m.ai_tokens_in_total
                        .fetch_add(settled.tokens_in, Ordering::Relaxed);
                    m.ai_tokens_out_total
                        .fetch_add(settled.tokens_out, Ordering::Relaxed);
                }
                if let Some(permit) = permit {
                    permit.record_deterministic_failure();
                }
                record_end(metrics, true);
                return Err(err);
            }
        };

        let completion_chars = if has_completion {
            completion_chars_fn(&parsed)
        } else {
            0
        };
        let settled =
            SettledUsage::from_raw(raw_usage, prompt_chars, completion_chars, has_completion);
        if let Some(limiter) = &self.rate_limiter {
            limiter.settle_tokens(settled.budget_tokens);
        }
        if let Some(m) = metrics {
            m.ai_tokens_in_total
                .fetch_add(settled.tokens_in, Ordering::Relaxed);
            m.ai_tokens_out_total
                .fetch_add(settled.tokens_out, Ordering::Relaxed);
        }
        if let Some(permit) = permit {
            permit.record_success();
        }
        record_end(metrics, false);
        Ok(parsed)
    }
}

#[cfg(test)]
mod tests;
