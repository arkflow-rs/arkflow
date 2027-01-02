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

//! Per-processor-instance circuit breaker (`closed -> open -> half-open`).
//!
//! Counts consecutive logical calls whose transient retry budget was exhausted
//! (429 / 5xx / transport / timeout). Deterministic 4xx and data/parse/validation
//! failures never increment or reset the consecutive failure counter.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arkflow_core::executor::metrics::ChainMetrics;
use arkflow_core::Error;

use super::clock::Clock;
use super::AiCircuitBreakerConfig;

#[derive(Debug, Clone, Copy)]
enum BreakerState {
    Closed {
        consecutive_failures: usize,
    },
    Open {
        opened_at: Duration,
    },
    HalfOpen {
        in_flight_probes: usize,
        succeeded_probes: usize,
    },
}

pub(crate) struct AiCircuitBreaker {
    failure_threshold: usize,
    cooldown: Duration,
    half_open_max_calls: usize,
    state: Mutex<BreakerState>,
    clock: Arc<dyn Clock>,
}

/// Permit returned by [`AiCircuitBreaker::acquire_permit`].
pub(crate) enum BreakerPermit {
    Normal(Arc<AiCircuitBreaker>),
    Probe {
        breaker: Arc<AiCircuitBreaker>,
        armed: bool,
    },
}

impl BreakerPermit {
    pub(crate) fn record_success(mut self) {
        match &mut self {
            BreakerPermit::Normal(breaker) => breaker.on_normal_success(),
            BreakerPermit::Probe { breaker, armed } => {
                *armed = false;
                breaker.on_probe_success();
            }
        }
    }

    pub(crate) fn record_transient_failure(mut self, metrics: Option<&ChainMetrics>) {
        match &mut self {
            BreakerPermit::Normal(breaker) => breaker.on_normal_transient_failure(metrics),
            BreakerPermit::Probe { breaker, armed } => {
                *armed = false;
                breaker.on_probe_transient_failure(metrics);
            }
        }
    }

    pub(crate) fn record_deterministic_failure(mut self) {
        match &mut self {
            BreakerPermit::Normal(_) => {}
            BreakerPermit::Probe { breaker, armed } => {
                *armed = false;
                breaker.on_probe_aborted();
            }
        }
    }
}

impl Drop for BreakerPermit {
    fn drop(&mut self) {
        if let BreakerPermit::Probe {
            breaker,
            armed: true,
        } = self
        {
            breaker.on_probe_aborted();
        }
    }
}

impl AiCircuitBreaker {
    pub(crate) fn new(config: &AiCircuitBreakerConfig, clock: Arc<dyn Clock>) -> Self {
        Self {
            failure_threshold: config.failure_threshold,
            cooldown: Duration::from_millis(config.cooldown_ms),
            half_open_max_calls: config.half_open_max_calls,
            state: Mutex::new(BreakerState::Closed {
                consecutive_failures: 0,
            }),
            clock,
        }
    }

    /// Gate a new logical call before rate limiting or HTTP I/O.
    pub(crate) fn acquire_permit(
        self: &Arc<Self>,
        component: &str,
        metrics: Option<&ChainMetrics>,
    ) -> Result<BreakerPermit, Error> {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now();
        match *state {
            BreakerState::Closed { .. } => Ok(BreakerPermit::Normal(Arc::clone(self))),
            BreakerState::Open { opened_at } => {
                let elapsed = now.saturating_sub(opened_at);
                if elapsed < self.cooldown {
                    if let Some(m) = metrics {
                        m.ai_circuit_rejected_total.fetch_add(1, Ordering::Relaxed);
                    }
                    let remaining_ms = (self.cooldown - elapsed).as_millis();
                    return Err(Error::Process(format!(
                        "{component} circuit breaker is open (retry after cooldown: {remaining_ms}ms remaining)"
                    )));
                }
                *state = BreakerState::HalfOpen {
                    in_flight_probes: 1,
                    succeeded_probes: 0,
                };
                Ok(BreakerPermit::Probe {
                    breaker: Arc::clone(self),
                    armed: true,
                })
            }
            BreakerState::HalfOpen {
                in_flight_probes,
                succeeded_probes,
            } => {
                if in_flight_probes + succeeded_probes < self.half_open_max_calls {
                    *state = BreakerState::HalfOpen {
                        in_flight_probes: in_flight_probes + 1,
                        succeeded_probes,
                    };
                    Ok(BreakerPermit::Probe {
                        breaker: Arc::clone(self),
                        armed: true,
                    })
                } else {
                    if let Some(m) = metrics {
                        m.ai_circuit_rejected_total.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(Error::Process(format!(
                        "{component} circuit breaker is half-open (max {} probe call(s) already active)",
                        self.half_open_max_calls
                    )))
                }
            }
        }
    }

    fn on_normal_success(&self) {
        let mut state = self.state.lock().unwrap();
        if let BreakerState::Closed {
            consecutive_failures,
        } = &mut *state
        {
            *consecutive_failures = 0;
        }
    }

    fn on_normal_transient_failure(&self, metrics: Option<&ChainMetrics>) {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now();
        if let BreakerState::Closed {
            consecutive_failures,
        } = &mut *state
        {
            *consecutive_failures += 1;
            if *consecutive_failures >= self.failure_threshold {
                *state = BreakerState::Open { opened_at: now };
                if let Some(m) = metrics {
                    m.ai_circuit_open_total.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    fn on_probe_success(&self) {
        let mut state = self.state.lock().unwrap();
        if let BreakerState::HalfOpen {
            in_flight_probes,
            succeeded_probes,
        } = &mut *state
        {
            *in_flight_probes = in_flight_probes.saturating_sub(1);
            *succeeded_probes += 1;
            if *succeeded_probes >= self.half_open_max_calls {
                *state = BreakerState::Closed {
                    consecutive_failures: 0,
                };
            }
        }
    }

    fn on_probe_transient_failure(&self, metrics: Option<&ChainMetrics>) {
        let mut state = self.state.lock().unwrap();
        let now = self.clock.now();
        if matches!(*state, BreakerState::HalfOpen { .. }) {
            *state = BreakerState::Open { opened_at: now };
            if let Some(m) = metrics {
                m.ai_circuit_open_total.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn on_probe_aborted(&self) {
        let mut state = self.state.lock().unwrap();
        if let BreakerState::HalfOpen {
            in_flight_probes, ..
        } = &mut *state
        {
            *in_flight_probes = in_flight_probes.saturating_sub(1);
        }
    }

    #[cfg(test)]
    pub(crate) fn state_name(&self) -> &'static str {
        match *self.state.lock().unwrap() {
            BreakerState::Closed { .. } => "closed",
            BreakerState::Open { .. } => "open",
            BreakerState::HalfOpen { .. } => "half_open",
        }
    }
}
