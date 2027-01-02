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

//! Governed HTTP execution loop for AI processors: acquires rate-limit tokens
//! before every attempt (including retries), delegates backoff math and status
//! classification to `crate::retry`, and preserves exact error text parity with
//! `crate::http_util::send_with_retry`.

use std::sync::atomic::Ordering;

use arkflow_core::executor::metrics::ChainMetrics;
use arkflow_core::Error;
use reqwest::Client;

use crate::http_util::truncate_body;
use crate::retry::{advance_backoff, is_retryable_status, sleep_duration, RetryConfig};

use super::rate_limit::AiRateLimiter;

/// Outcome classification of one HTTP attempt cycle (including transient retries).
pub(crate) enum HttpCallError {
    /// Transient failure (429 / 5xx / transport / timeout) whose retry budget
    /// was exhausted. Counts toward the circuit breaker.
    TransientExhausted(Error),
    /// Deterministic failure (4xx other than 429). Does not retry and does not
    /// count toward the circuit breaker.
    Deterministic(Error),
    /// Governance failure (rate-limit / token-budget wait timeout). Does not
    /// retry and does not count toward the circuit breaker.
    Governance(Error),
}

/// Send an HTTP request with per-attempt rate limiting and bounded exponential
/// backoff retries via `crate::retry`.
pub(crate) async fn send_http_with_retry<FBuild>(
    client: &Client,
    rate_limiter: Option<&AiRateLimiter>,
    retry_config: &RetryConfig,
    component: &str,
    operation_name: &str,
    metrics: Option<&ChainMetrics>,
    build_request: FBuild,
) -> Result<String, HttpCallError>
where
    FBuild: Fn(&Client) -> reqwest::RequestBuilder,
{
    let max_attempts = retry_config.max_attempts.max(1);
    let mut attempt = 0u32;
    let mut base_ms = retry_config.initial_delay_ms as f64;

    loop {
        attempt += 1;

        // Acquire rate-limit / token-budget capacity before EVERY HTTP attempt
        // (including retries). A rate-limit timeout aborts immediately without
        // triggering `retry_count`.
        if let Some(limiter) = rate_limiter {
            match limiter.acquire(component).await {
                Ok(waited) => {
                    if let Some(m) = metrics {
                        let waited_us = waited.as_micros().min(u64::MAX as u128) as u64;
                        if waited_us > 0 {
                            m.ai_rate_limit_wait_us_total
                                .fetch_add(waited_us, Ordering::Relaxed);
                        }
                    }
                }
                Err(timeout) => {
                    if let Some(m) = metrics {
                        let waited_us = timeout.waited.as_micros().min(u64::MAX as u128) as u64;
                        if waited_us > 0 {
                            m.ai_rate_limit_wait_us_total
                                .fetch_add(waited_us, Ordering::Relaxed);
                        }
                        m.ai_rate_limit_timeouts_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    return Err(HttpCallError::Governance(timeout.error));
                }
            }
        }

        if attempt > 1 {
            if let Some(m) = metrics {
                m.ai_retries_total.fetch_add(1, Ordering::Relaxed);
            }
        }

        let request = build_request(client);
        let attempt_result: Result<String, (String, bool)> = match request.send().await {
            Err(e) => Err((format!("{component} request failed: {e}"), true)),
            Ok(response) => {
                let status = response.status();
                match response.text().await {
                    Err(e) => {
                        // Preserve deterministic 4xx classification even if reading
                        // the error response body fails (e.g. truncated body), so a
                        // 400/401/403/404 is never retried or counted by the breaker.
                        let retryable = status.is_success() || is_retryable_status(status.as_u16());
                        Err((format!("{component} response read failed: {e}"), retryable))
                    }
                    Ok(body) => {
                        if !status.is_success() {
                            Err((
                                format!(
                                    "{component} returned {}: {}",
                                    status,
                                    truncate_body(&body)
                                ),
                                is_retryable_status(status.as_u16()),
                            ))
                        } else {
                            Ok(body)
                        }
                    }
                }
            }
        };

        match attempt_result {
            Ok(body) => return Ok(body),
            Err((error, false)) => {
                tracing::error!(
                    "{} failed deterministically (not retrying): {}",
                    operation_name,
                    error
                );
                return Err(HttpCallError::Deterministic(Error::Process(error)));
            }
            Err((error, true)) => {
                if attempt >= max_attempts {
                    tracing::error!(
                        "Failed {} after {} attempts: {}",
                        operation_name,
                        attempt,
                        error
                    );
                    return Err(HttpCallError::TransientExhausted(Error::Process(error)));
                }

                let delay = sleep_duration(base_ms, retry_config, jitter_draw);
                base_ms = advance_backoff(base_ms, retry_config);

                tracing::warn!(
                    "Attempt {} for {} failed, retrying in {:?}: {}",
                    attempt,
                    operation_name,
                    delay,
                    error
                );
                tokio::time::sleep(delay).await;
            }
        }
    }
}

fn jitter_draw() -> f64 {
    #[cfg(test)]
    {
        0.0
    }
    #[cfg(not(test))]
    {
        rand::RngExt::random(&mut rand::rng())
    }
}
