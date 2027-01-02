//! Kernel-wide metrics: per-chain counters surfaced through the runtime
//! metrics snapshot (6.1). Chains update shared atomics; the handle exposes
//! a snapshot for control-plane reporting.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

/// Counters for one chain (vertex).
#[derive(Debug, Default)]
pub struct ChainMetrics {
    /// Batches accepted into the chain.
    pub batches_in: AtomicU64,
    /// Batches emitted downstream (or written by a sink chain).
    pub batches_out: AtomicU64,
    /// Rows flowing through.
    pub rows: AtomicU64,
    /// Processing errors (processor failures).
    pub errors: AtomicU64,
    /// Records routed to `error_output` under the structured-DLQ policy.
    pub dlq_routed: AtomicU64,
    /// Records discarded by `on_error: drop`.
    pub dlq_dropped: AtomicU64,
    /// Consecutive-error circuit-breaker trips on this chain.
    pub circuit_breaker_trips: AtomicU64,
    /// Error-sink write retries actually taken on this chain (bounded by the
    /// configured DLQ retry budget).
    pub dlq_sink_retries: AtomicU64,
    /// Envelopes currently parked on this chain's outbound edges (backlog),
    /// maintained by senders as in-flight counts.
    pub in_flight: AtomicI64,
    /// Sum of per-batch processing times in microseconds (divide by
    /// batches_out for mean latency).
    pub processing_us_total: AtomicU64,
    /// Logical AI calls started (`llm` per-row calls incl. validation retries,
    /// `embedding` per-chunk calls).
    pub ai_requests_total: AtomicU64,
    /// Transient-error retry attempts actually issued for AI calls.
    pub ai_retries_total: AtomicU64,
    /// Logical AI calls that failed terminally (retries exhausted, rate-limit
    /// timeout, circuit-breaker rejection, output_schema validation exhausted).
    pub ai_errors_total: AtomicU64,
    /// Cumulative input tokens consumed by AI calls (`usage` preferred, else
    /// estimated via `ceil(chars / 4)`).
    pub ai_tokens_in_total: AtomicU64,
    /// Cumulative output tokens produced by AI calls (`usage` preferred, else
    /// estimated via `ceil(chars / 4)`).
    pub ai_tokens_out_total: AtomicU64,
    /// Cumulative end-to-end latency of logical AI calls in microseconds.
    pub ai_latency_us_total: AtomicU64,
    /// Cumulative time spent waiting for AI rate-limit / token-budget tokens
    /// in microseconds.
    pub ai_rate_limit_wait_us_total: AtomicU64,
    /// Number of AI calls that timed out waiting for rate-limit / token-budget
    /// capacity.
    pub ai_rate_limit_timeouts_total: AtomicU64,
    /// Number of times the per-processor AI circuit breaker transitioned to
    /// open.
    pub ai_circuit_open_total: AtomicU64,
    /// Number of AI calls immediately rejected because the circuit breaker was
    /// open or half-open probes were saturated.
    pub ai_circuit_rejected_total: AtomicU64,
    /// Number of `output_schema` validation failures (including attempts that
    /// triggered a validation correction retry).
    pub ai_validation_failures_total: AtomicU64,
}

impl ChainMetrics {
    pub fn snapshot(&self) -> ChainMetricsSnapshot {
        ChainMetricsSnapshot {
            batches_in: self.batches_in.load(Ordering::Relaxed),
            batches_out: self.batches_out.load(Ordering::Relaxed),
            rows: self.rows.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
            dlq_routed: self.dlq_routed.load(Ordering::Relaxed),
            dlq_dropped: self.dlq_dropped.load(Ordering::Relaxed),
            circuit_breaker_trips: self.circuit_breaker_trips.load(Ordering::Relaxed),
            dlq_sink_retries: self.dlq_sink_retries.load(Ordering::Relaxed),
            in_flight: self.in_flight.load(Ordering::Relaxed).max(0) as u64,
            mean_latency_us: {
                let batches = self.batches_out.load(Ordering::Relaxed);
                match batches {
                    0 => 0,
                    _ => self.processing_us_total.load(Ordering::Relaxed) / batches,
                }
            },
            ai_requests_total: self.ai_requests_total.load(Ordering::Relaxed),
            ai_retries_total: self.ai_retries_total.load(Ordering::Relaxed),
            ai_errors_total: self.ai_errors_total.load(Ordering::Relaxed),
            ai_tokens_in_total: self.ai_tokens_in_total.load(Ordering::Relaxed),
            ai_tokens_out_total: self.ai_tokens_out_total.load(Ordering::Relaxed),
            ai_latency_us_total: self.ai_latency_us_total.load(Ordering::Relaxed),
            ai_rate_limit_wait_us_total: self.ai_rate_limit_wait_us_total.load(Ordering::Relaxed),
            ai_rate_limit_timeouts_total: self.ai_rate_limit_timeouts_total.load(Ordering::Relaxed),
            ai_circuit_open_total: self.ai_circuit_open_total.load(Ordering::Relaxed),
            ai_circuit_rejected_total: self.ai_circuit_rejected_total.load(Ordering::Relaxed),
            ai_validation_failures_total: self.ai_validation_failures_total.load(Ordering::Relaxed),
        }
    }
}

/// Serializable view of one chain's counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainMetricsSnapshot {
    pub batches_in: u64,
    pub batches_out: u64,
    pub rows: u64,
    pub errors: u64,
    #[serde(default)]
    pub dlq_routed: u64,
    #[serde(default)]
    pub dlq_dropped: u64,
    #[serde(default)]
    pub circuit_breaker_trips: u64,
    #[serde(default)]
    pub dlq_sink_retries: u64,
    pub in_flight: u64,
    pub mean_latency_us: u64,
    #[serde(default)]
    pub ai_requests_total: u64,
    #[serde(default)]
    pub ai_retries_total: u64,
    #[serde(default)]
    pub ai_errors_total: u64,
    #[serde(default)]
    pub ai_tokens_in_total: u64,
    #[serde(default)]
    pub ai_tokens_out_total: u64,
    #[serde(default)]
    pub ai_latency_us_total: u64,
    #[serde(default)]
    pub ai_rate_limit_wait_us_total: u64,
    #[serde(default)]
    pub ai_rate_limit_timeouts_total: u64,
    #[serde(default)]
    pub ai_circuit_open_total: u64,
    #[serde(default)]
    pub ai_circuit_rejected_total: u64,
    #[serde(default)]
    pub ai_validation_failures_total: u64,
}

/// Job-wide metrics registry: chains keyed by entry task id plus checkpoint
/// and watermark aggregates. Interior-mutable so chains can register their
/// counters through a shared reference.
#[derive(Default)]
pub struct KernelMetrics {
    chains: std::sync::Mutex<BTreeMap<String, Arc<ChainMetrics>>>,
    /// Lifetime flush-failure counter of the Job's input WAL. Set once at
    /// startup when the adapter owns a WAL; `None` for Jobs without WAL
    /// durability. Sampled on snapshot, so the data path pays nothing.
    ///
    /// Shares the counter only (not the `Wal`): a `Wal` reference here would
    /// outlive the run and keep the redb store's exclusive lock, so
    /// restarting the Stream could not reopen its WAL path.
    wal_flush_failures: std::sync::Mutex<Option<Arc<AtomicU64>>>,
    /// Last checkpoint duration in milliseconds (0 = none yet).
    pub checkpoint_duration_ms: AtomicU64,
    pub checkpoint_failures: AtomicU64,
    /// Max watermark lag across sources (0 = no event-time sources).
    pub watermark_lag_ms: AtomicI64,
    /// Latest lag per source, with the observation instant. The gauge must
    /// fall after a source catches up; a lifetime `fetch_max` kept the
    /// historical maximum forever. Entries idle for over a minute are
    /// dropped so a stopped source stops pinning the gauge.
    watermark_lag_by_source: std::sync::Mutex<BTreeMap<String, (i64, std::time::Instant)>>,
    /// Late events dropped/routed/updated across gates.
    pub late_events: AtomicU64,
}

impl KernelMetrics {
    /// Record one source's CURRENT watermark lag and publish the maximum
    /// across recently reporting sources.
    pub fn record_watermark_lag(&self, source: &str, lag_ms: i64) {
        self.refresh_watermark_lag(Some((source, lag_ms)));
    }

    /// Expire observations even if all event-time sources have gone quiet
    /// since the last snapshot. Keep the published gauge in sync under the lock.
    fn refresh_watermark_lag(&self, observation: Option<(&str, i64)>) -> i64 {
        let mut sources = self.watermark_lag_by_source.lock().unwrap();
        let now = std::time::Instant::now();
        if let Some((source, lag_ms)) = observation {
            sources.insert(source.to_owned(), (lag_ms.max(0), now));
        } else if sources.is_empty() {
            return self.watermark_lag_ms.load(Ordering::Relaxed);
        }
        sources.retain(|_, (_, observed)| {
            now.duration_since(*observed) < std::time::Duration::from_secs(60)
        });
        let max = sources.values().map(|(lag, _)| *lag).max().unwrap_or(0);
        self.watermark_lag_ms.store(max, Ordering::Relaxed);
        max
    }
}

impl std::fmt::Debug for KernelMetrics {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KernelMetrics")
            .field("chains", &self.chains.lock().unwrap().keys())
            .field(
                "wal_flush_failures",
                &self
                    .wal_flush_failures
                    .lock()
                    .unwrap()
                    .as_ref()
                    .map(|counter| counter.load(Ordering::Relaxed)),
            )
            .field("checkpoint_duration_ms", &self.checkpoint_duration_ms)
            .field("checkpoint_failures", &self.checkpoint_failures)
            .field("watermark_lag_ms", &self.watermark_lag_ms)
            .field("late_events", &self.late_events)
            .finish()
    }
}

impl KernelMetrics {
    /// Register (or fetch) the counters for one chain.
    pub fn chain(&self, task_id: &str) -> Arc<ChainMetrics> {
        self.chains
            .lock()
            .unwrap()
            .entry(task_id.to_owned())
            .or_default()
            .clone()
    }

    /// Attach the input WAL whose flush failures this Job reports. Only the
    /// lifetime counter is retained, so a finished run drops the WAL and
    /// releases its store lock while the exported total stays put.
    pub(crate) fn set_wal(&self, wal: &Arc<crate::wal::Wal>) {
        *self.wal_flush_failures.lock().unwrap() = Some(wal.flush_failures_handle());
    }

    /// Whether a WAL counter is attached. Test-only probe for the runner
    /// wiring: a bound-but-healthy WAL and an unbound one both snapshot 0.
    #[cfg(test)]
    pub(crate) fn wal_bound(&self) -> bool {
        self.wal_flush_failures.lock().unwrap().is_some()
    }

    pub fn record_checkpoint(&self, duration_ms: u64) {
        self.checkpoint_duration_ms
            .store(duration_ms, Ordering::Relaxed);
    }

    pub fn record_checkpoint_failure(&self) {
        self.checkpoint_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> KernelMetricsSnapshot {
        KernelMetricsSnapshot {
            chains: self
                .chains
                .lock()
                .unwrap()
                .iter()
                .map(|(task_id, metrics)| (task_id.clone(), metrics.snapshot()))
                .collect(),
            checkpoint_duration_ms: self.checkpoint_duration_ms.load(Ordering::Relaxed),
            checkpoint_failures: self.checkpoint_failures.load(Ordering::Relaxed),
            watermark_lag_ms: self.refresh_watermark_lag(None).max(0) as u64,
            late_events: self.late_events.load(Ordering::Relaxed),
            wal_flush_failures: self
                .wal_flush_failures
                .lock()
                .unwrap()
                .as_ref()
                .map(|counter| counter.load(Ordering::Relaxed))
                .unwrap_or(0),
        }
    }
}

/// Serializable view of the job-wide metrics.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct KernelMetricsSnapshot {
    pub chains: BTreeMap<String, ChainMetricsSnapshot>,
    pub checkpoint_duration_ms: u64,
    pub checkpoint_failures: u64,
    pub watermark_lag_ms: u64,
    pub late_events: u64,
    /// Cumulative background-flush failures of the Job's input WAL (0 when
    /// the Job has no WAL). `serde(default)` keeps mixed-version Hub/Agent
    /// heartbeats decodable.
    #[serde(default)]
    pub wal_flush_failures: u64,
}

/// Stream-level aggregated AI counters derived from a snapshot's `kernel_chains`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StreamAiMetricsSummary {
    pub requests_total: u64,
    pub errors_total: u64,
    pub tokens_in_total: u64,
    pub tokens_out_total: u64,
    pub latency_us_total: u64,
    pub mean_latency_us: u64,
    pub rate_limit_wait_us_total: u64,
    pub circuit_rejected_total: u64,
}

impl KernelMetricsSnapshot {
    /// Aggregate AI counters across all chains in this snapshot.
    pub(crate) fn ai_summary(&self) -> StreamAiMetricsSummary {
        let mut summary = StreamAiMetricsSummary::default();
        for chain in self.chains.values() {
            summary.requests_total = summary
                .requests_total
                .saturating_add(chain.ai_requests_total);
            summary.errors_total = summary.errors_total.saturating_add(chain.ai_errors_total);
            summary.tokens_in_total = summary
                .tokens_in_total
                .saturating_add(chain.ai_tokens_in_total);
            summary.tokens_out_total = summary
                .tokens_out_total
                .saturating_add(chain.ai_tokens_out_total);
            summary.latency_us_total = summary
                .latency_us_total
                .saturating_add(chain.ai_latency_us_total);
            summary.rate_limit_wait_us_total = summary
                .rate_limit_wait_us_total
                .saturating_add(chain.ai_rate_limit_wait_us_total);
            summary.circuit_rejected_total = summary
                .circuit_rejected_total
                .saturating_add(chain.ai_circuit_rejected_total);
        }
        summary.mean_latency_us = summary
            .latency_us_total
            .checked_div(summary.requests_total)
            .unwrap_or(0);
        summary
    }
}

impl StreamAiMetricsSummary {
    pub(crate) fn apply_to(self, snapshot: &mut crate::control::StreamMetricsSnapshot) {
        snapshot.ai_requests_total = self.requests_total;
        snapshot.ai_errors_total = self.errors_total;
        snapshot.ai_tokens_in_total = self.tokens_in_total;
        snapshot.ai_tokens_out_total = self.tokens_out_total;
        snapshot.ai_latency_us_total = self.latency_us_total;
        snapshot.ai_mean_latency_us = self.mean_latency_us;
        snapshot.ai_rate_limit_wait_us_total = self.rate_limit_wait_us_total;
        snapshot.ai_circuit_rejected_total = self.circuit_rejected_total;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chain_counters_aggregate_and_snapshot() {
        let metrics = KernelMetrics::default();
        let chain = metrics.chain("source-0");
        chain.batches_in.fetch_add(3, Ordering::Relaxed);
        chain.batches_out.fetch_add(2, Ordering::Relaxed);
        chain.processing_us_total.fetch_add(100, Ordering::Relaxed);
        chain.in_flight.store(1, Ordering::Relaxed);
        metrics.record_checkpoint(42);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.chains["source-0"].batches_in, 3);
        assert_eq!(snapshot.chains["source-0"].mean_latency_us, 50);
        assert_eq!(snapshot.checkpoint_duration_ms, 42);
    }

    #[test]
    fn snapshot_expires_idle_sources_without_a_new_watermark() {
        let metrics = KernelMetrics::default();
        metrics.record_watermark_lag("orders", 180);
        metrics.record_watermark_lag("returns", 25);
        assert_eq!(metrics.snapshot().watermark_lag_ms, 180);

        // Age just one observation, without delivering another event to the kernel.
        let expired = std::time::Instant::now() - std::time::Duration::from_secs(61);
        metrics
            .watermark_lag_by_source
            .lock()
            .unwrap()
            .get_mut("orders")
            .unwrap()
            .1 = expired;
        assert_eq!(metrics.snapshot().watermark_lag_ms, 25);

        metrics
            .watermark_lag_by_source
            .lock()
            .unwrap()
            .get_mut("returns")
            .unwrap()
            .1 = expired;
        assert_eq!(metrics.snapshot().watermark_lag_ms, 0);
        // A previously idle source resumes, then catches up.
        metrics.record_watermark_lag("orders", 15);
        metrics.record_watermark_lag("orders", 6);
        assert_eq!(metrics.snapshot().watermark_lag_ms, 6);
    }

    #[test]
    fn unbound_wal_reports_zero_flush_failures() {
        let metrics = KernelMetrics::default();
        assert_eq!(metrics.snapshot().wal_flush_failures, 0);
    }

    #[test]
    fn snapshots_default_the_wal_field_when_absent() {
        // Payload shape of a peer that predates the field: every earlier
        // required member present, `wal_flush_failures` absent.
        let job: KernelMetricsSnapshot = serde_json::from_str(
            r#"{"chains":{},"checkpoint_duration_ms":0,"checkpoint_failures":0,"watermark_lag_ms":0,"late_events":0}"#,
        )
        .unwrap();
        assert_eq!(job.wal_flush_failures, 0);
        let stream: crate::control::StreamMetricsSnapshot = serde_json::from_str(
            r#"{"input_batches":0,"input_messages":0,"processing_errors":0,"output_batches":0,"output_messages":0,"input_errors":0,"input_reconnects":0,"output_errors":0,"restarts":0}"#,
        )
        .unwrap();
        assert_eq!(stream.wal_flush_failures, 0);
        // A report that does carry the field round-trips it unchanged.
        let reported: KernelMetricsSnapshot = serde_json::from_str(
            r#"{"chains":{},"checkpoint_duration_ms":0,"checkpoint_failures":0,"watermark_lag_ms":0,"late_events":0,"wal_flush_failures":7}"#,
        )
        .unwrap();
        assert_eq!(reported.wal_flush_failures, 7);
    }

    #[test]
    fn old_chain_and_stream_snapshots_default_ai_fields_to_zero() {
        let old_chain: ChainMetricsSnapshot = serde_json::from_str(
            r#"{"batches_in":3,"batches_out":2,"rows":10,"errors":0,"in_flight":1,"mean_latency_us":42}"#,
        )
        .unwrap();
        assert_eq!(old_chain.ai_requests_total, 0);
        assert_eq!(old_chain.ai_retries_total, 0);
        assert_eq!(old_chain.ai_errors_total, 0);
        assert_eq!(old_chain.ai_tokens_in_total, 0);
        assert_eq!(old_chain.ai_tokens_out_total, 0);
        assert_eq!(old_chain.ai_latency_us_total, 0);
        assert_eq!(old_chain.ai_rate_limit_wait_us_total, 0);
        assert_eq!(old_chain.ai_rate_limit_timeouts_total, 0);
        assert_eq!(old_chain.ai_circuit_open_total, 0);
        assert_eq!(old_chain.ai_circuit_rejected_total, 0);
        assert_eq!(old_chain.ai_validation_failures_total, 0);

        let old_stream: crate::control::StreamMetricsSnapshot = serde_json::from_str(
            r#"{"input_batches":1,"input_messages":2,"processing_errors":0,"output_batches":1,"output_messages":2,"input_errors":0,"input_reconnects":0,"output_errors":0,"restarts":0}"#,
        )
        .unwrap();
        assert_eq!(old_stream.ai_requests_total, 0);
        assert_eq!(old_stream.ai_errors_total, 0);
        assert_eq!(old_stream.ai_tokens_in_total, 0);
        assert_eq!(old_stream.ai_tokens_out_total, 0);
        assert_eq!(old_stream.ai_latency_us_total, 0);
        assert_eq!(old_stream.ai_mean_latency_us, 0);
        assert_eq!(old_stream.ai_rate_limit_wait_us_total, 0);
        assert_eq!(old_stream.ai_circuit_rejected_total, 0);
    }

    #[test]
    fn runtime_metrics_aggregates_ai_counters_and_guards_zero_mean() {
        let runtime = crate::runtime::RuntimeMetrics::default();
        // Zero requests -> mean latency must be 0 without panicking.
        let empty = runtime.snapshot();
        assert_eq!(empty.ai_requests_total, 0);
        assert_eq!(empty.ai_mean_latency_us, 0);

        let c1 = runtime.kernel.chain("chain-a");
        c1.ai_requests_total.fetch_add(2, Ordering::Relaxed);
        c1.ai_errors_total.fetch_add(1, Ordering::Relaxed);
        c1.ai_tokens_in_total.fetch_add(100, Ordering::Relaxed);
        c1.ai_tokens_out_total.fetch_add(40, Ordering::Relaxed);
        c1.ai_latency_us_total.fetch_add(500, Ordering::Relaxed);
        c1.ai_rate_limit_wait_us_total
            .fetch_add(120, Ordering::Relaxed);
        c1.ai_circuit_rejected_total.fetch_add(1, Ordering::Relaxed);

        let c2 = runtime.kernel.chain("chain-b");
        c2.ai_requests_total.fetch_add(3, Ordering::Relaxed);
        c2.ai_tokens_in_total.fetch_add(200, Ordering::Relaxed);
        c2.ai_tokens_out_total.fetch_add(60, Ordering::Relaxed);
        c2.ai_latency_us_total.fetch_add(700, Ordering::Relaxed);
        c2.ai_rate_limit_wait_us_total
            .fetch_add(80, Ordering::Relaxed);
        c2.ai_circuit_rejected_total.fetch_add(2, Ordering::Relaxed);

        let snap = runtime.snapshot();
        assert_eq!(snap.ai_requests_total, 5);
        assert_eq!(snap.ai_errors_total, 1);
        assert_eq!(snap.ai_tokens_in_total, 300);
        assert_eq!(snap.ai_tokens_out_total, 100);
        assert_eq!(snap.ai_latency_us_total, 1200);
        assert_eq!(snap.ai_mean_latency_us, 240);
        assert_eq!(snap.ai_rate_limit_wait_us_total, 200);
        assert_eq!(snap.ai_circuit_rejected_total, 3);
    }
}
