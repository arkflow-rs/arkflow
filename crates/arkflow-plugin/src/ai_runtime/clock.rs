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

//! Monotonic clock + async sleep abstraction so rate-limiter and
//! circuit-breaker tests can drive time deterministically without real sleeps.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

pub(crate) trait Clock: Send + Sync {
    fn now(&self) -> Duration;
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
}

pub(crate) struct SystemClock {
    origin: web_time::Instant,
}

impl SystemClock {
    pub(crate) fn new() -> Self {
        Self {
            origin: web_time::Instant::now(),
        }
    }
}

impl Clock for SystemClock {
    fn now(&self) -> Duration {
        self.origin.elapsed()
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(tokio::time::sleep(duration))
    }
}

#[cfg(test)]
pub(crate) struct MockClock {
    auto_advance: bool,
    state: std::sync::Mutex<MockClockState>,
}

#[cfg(test)]
struct MockClockState {
    now: Duration,
    waiters: Vec<(Duration, tokio::sync::oneshot::Sender<()>)>,
}

#[cfg(test)]
impl MockClock {
    /// Manual clock: sleeps park until `advance` moves time past their deadline.
    pub(crate) fn manual() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            auto_advance: false,
            state: std::sync::Mutex::new(MockClockState {
                now: Duration::ZERO,
                waiters: Vec::new(),
            }),
        })
    }

    /// Auto-advancing clock for full-processor async tests: each sleep advances
    /// simulated time immediately so rate-limit / cooldown tests complete in <1ms.
    pub(crate) fn auto_advance() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            auto_advance: true,
            state: std::sync::Mutex::new(MockClockState {
                now: Duration::ZERO,
                waiters: Vec::new(),
            }),
        })
    }

    pub(crate) fn advance(&self, delta: Duration) {
        let ready = {
            let mut guard = self.state.lock().unwrap();
            guard.now += delta;
            let now = guard.now;
            let mut woken = Vec::new();
            let mut remaining = Vec::new();
            for (deadline, tx) in guard.waiters.drain(..) {
                if deadline <= now {
                    woken.push(tx);
                } else {
                    remaining.push((deadline, tx));
                }
            }
            guard.waiters = remaining;
            woken
        };
        for tx in ready {
            let _ = tx.send(());
        }
    }

    pub(crate) fn now_duration(&self) -> Duration {
        self.state.lock().unwrap().now
    }
}

#[cfg(test)]
impl Clock for MockClock {
    fn now(&self) -> Duration {
        self.state.lock().unwrap().now
    }

    fn sleep(&self, duration: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            if duration.is_zero() {
                return;
            }
            if self.auto_advance {
                {
                    let mut guard = self.state.lock().unwrap();
                    guard.now += duration;
                    let now = guard.now;
                    let mut remaining = Vec::new();
                    let mut woken = Vec::new();
                    for (deadline, tx) in guard.waiters.drain(..) {
                        if deadline <= now {
                            woken.push(tx);
                        } else {
                            remaining.push((deadline, tx));
                        }
                    }
                    guard.waiters = remaining;
                    drop(guard);
                    for tx in woken {
                        let _ = tx.send(());
                    }
                }
                // Yield once so concurrent tasks observe the progression cleanly.
                tokio::task::yield_now().await;
                return;
            }

            let rx = {
                let mut guard = self.state.lock().unwrap();
                let deadline = guard.now + duration;
                if deadline <= guard.now {
                    return;
                }
                let (tx, rx) = tokio::sync::oneshot::channel();
                guard.waiters.push((deadline, tx));
                rx
            };
            let _ = rx.await;
        })
    }
}
