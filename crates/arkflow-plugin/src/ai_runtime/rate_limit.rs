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

//! Request-rate and client-side token-budget token buckets with bounded,
//! cancel-safe async waiting.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arkflow_core::Error;

use super::clock::Clock;

/// Failure returned when capacity cannot be acquired within `max_wait_ms`.
#[derive(Debug)]
pub(crate) struct AcquireError {
    /// Total time spent waiting before timing out (recorded into metrics).
    pub(crate) waited: Duration,
    /// User-facing process error naming the waited/configured bounds.
    pub(crate) error: Error,
}

struct BucketState {
    request_tokens: f64,
    token_balance: f64,
    last_refill: Duration,
}

/// Per-processor-instance rate limiter combining an optional request-rate
/// bucket (`requests_per_minute`) and an optional post-response token-budget
/// bucket (`tokens_per_minute`).
pub(crate) struct AiRateLimiter {
    requests_per_minute: Option<u64>,
    tokens_per_minute: Option<u64>,
    max_wait: Duration,
    state: Mutex<BucketState>,
    clock: Arc<dyn Clock>,
}

impl AiRateLimiter {
    pub(crate) fn new(
        requests_per_minute: Option<u64>,
        tokens_per_minute: Option<u64>,
        max_wait_ms: u64,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let initial_tokens = requests_per_minute.unwrap_or(0) as f64;
        let initial_budget = tokens_per_minute.unwrap_or(0) as f64;
        let now = clock.now();
        Self {
            requests_per_minute,
            tokens_per_minute,
            max_wait: Duration::from_millis(max_wait_ms),
            state: Mutex::new(BucketState {
                request_tokens: initial_tokens,
                token_balance: initial_budget,
                last_refill: now,
            }),
            clock,
        }
    }

    fn refill_locked(&self, state: &mut BucketState, now: Duration) {
        let elapsed_secs = now.saturating_sub(state.last_refill).as_secs_f64();
        state.last_refill = now;
        if elapsed_secs <= 0.0 {
            return;
        }
        if let Some(rpm) = self.requests_per_minute {
            let cap = rpm as f64;
            let refill_per_sec = cap / 60.0;
            state.request_tokens = (state.request_tokens + elapsed_secs * refill_per_sec).min(cap);
        }
        if let Some(tpm) = self.tokens_per_minute {
            let cap = tpm as f64;
            let refill_per_sec = cap / 60.0;
            state.token_balance = (state.token_balance + elapsed_secs * refill_per_sec).min(cap);
        }
    }

    /// Wait until both token budget (`>= 0`) and request rate (`>= 1`) are
    /// available, deducting 1 request token only once both hold.
    ///
    /// Cancel-safe: dropping the future while awaiting never deducts any token.
    pub(crate) async fn acquire(&self, component: &str) -> Result<Duration, AcquireError> {
        let start = self.clock.now();
        let deadline = start + self.max_wait;
        let mut waited_once = false;

        loop {
            let wait_for: Option<(Duration, &'static str, String)> = {
                let mut state = self.state.lock().unwrap();
                let now = self.clock.now();
                self.refill_locked(&mut state, now);
                let elapsed = now.saturating_sub(start);

                // Recheck the wait bound after waking from a sleep: if executor
                // scheduling delayed resumption past `max_wait`, fail rather
                // than admitting after the documented deadline. Immediate
                // zero-wait admission (`!waited_once`) still succeeds even when
                // `max_wait_ms == 0`.
                if waited_once && elapsed > self.max_wait {
                    return Err(AcquireError {
                        waited: elapsed,
                        error: Error::Process(format!(
                            "{component} rate limit timeout after waiting {}ms \
                             (exceeded max_wait_ms={})",
                            elapsed.as_millis(),
                            self.max_wait.as_millis()
                        )),
                    });
                }

                // 1. Token budget check first (non-negative balance required;
                //    does not deduct here — settlement happens after response).
                if let Some(tpm) = self.tokens_per_minute {
                    if state.token_balance < 0.0 {
                        let deficit = -state.token_balance;
                        let refill_per_sec = (tpm as f64) / 60.0;
                        let needed = duration_for_deficit(deficit, refill_per_sec);
                        let remaining = deadline.saturating_sub(now);
                        if needed > remaining {
                            let waited = now.saturating_sub(start);
                            return Err(AcquireError {
                                waited,
                                error: Error::Process(format!(
                                    "{component} rate limit timeout: token budget exhausted \
                                     (deficit ~{:.1} tokens, required wait {}ms exceeds max_wait_ms={})",
                                    deficit,
                                    needed.as_millis(),
                                    self.max_wait.as_millis()
                                )),
                            });
                        }
                        Some((
                            needed,
                            "tokens_per_minute",
                            format!("tokens_per_minute={tpm}"),
                        ))
                    } else {
                        None
                    }
                } else {
                    None
                }
                .or_else(|| {
                    // 2. Request-rate check: deduct 1 token when available.
                    let rpm = self.requests_per_minute?;
                    if state.request_tokens >= 1.0 {
                        state.request_tokens -= 1.0;
                        return None;
                    }
                    let deficit = 1.0 - state.request_tokens;
                    let refill_per_sec = (rpm as f64) / 60.0;
                    let needed = duration_for_deficit(deficit, refill_per_sec);
                    let remaining = deadline.saturating_sub(now);
                    if needed > remaining {
                        let waited = now.saturating_sub(start);
                        return Some((
                            needed,
                            "__timeout__",
                            format!(
                                "{component} rate limit timeout after waiting {}ms: \
                                 request quota exhausted (requests_per_minute={rpm}, \
                                 required wait {}ms exceeds max_wait_ms={})",
                                waited.as_millis(),
                                needed.as_millis(),
                                self.max_wait.as_millis()
                            ),
                        ));
                    }
                    Some((
                        needed,
                        "requests_per_minute",
                        format!("requests_per_minute={rpm}"),
                    ))
                })
            };

            match wait_for {
                None => return Ok(self.clock.now().saturating_sub(start)),
                Some((_, "__timeout__", message)) => {
                    return Err(AcquireError {
                        waited: self.clock.now().saturating_sub(start),
                        error: Error::Process(message),
                    });
                }
                Some((needed, _, _)) => {
                    waited_once = true;
                    self.clock.sleep(needed).await;
                }
            }
        }
    }

    /// Deduct observed (or estimated) tokens after a successful response.
    /// Balance may turn negative; subsequent `acquire` calls wait until it
    /// refills back to `>= 0`.
    pub(crate) fn settle_tokens(&self, total_tokens: u64) {
        let Some(tpm) = self.tokens_per_minute else {
            return;
        };
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now();
        self.refill_locked(&mut state, now);
        let cap = tpm as f64;
        state.token_balance = (state.token_balance - total_tokens as f64).min(cap);
    }

    #[cfg(test)]
    pub(crate) fn token_balance(&self) -> f64 {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now();
        self.refill_locked(&mut state, now);
        state.token_balance
    }

    #[cfg(test)]
    pub(crate) fn available_request_tokens(&self) -> f64 {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now();
        self.refill_locked(&mut state, now);
        state.request_tokens
    }
}

/// Convert token deficit and refill rate (tokens/sec) into a ceiling-rounded
/// wait duration at nanosecond precision so waking up always refills enough.
fn duration_for_deficit(deficit: f64, refill_per_sec: f64) -> Duration {
    if deficit <= 0.0 || refill_per_sec <= 0.0 {
        return Duration::ZERO;
    }
    let secs = deficit / refill_per_sec;
    let nanos = (secs * 1_000_000_000.0).ceil();
    if !nanos.is_finite() || nanos <= 0.0 {
        return Duration::from_nanos(1);
    }
    let capped = nanos.min(u64::MAX as f64) as u64;
    Duration::from_nanos(capped.max(1))
}
