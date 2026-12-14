//! Data-plane Prometheus export: kernel Job and legacy Stream metric
//! snapshots rendered as Prometheus text exposition (format 0.0.4).
//!
//! Families are rebuilt from snapshots on every scrape — no global registry,
//! so Job start/stop cannot race collector registration. The label vocabulary
//! is closed: `node`, `job`, `chain`, and `stream_id` only. Message content,
//! error text, and correlation IDs never become labels.

use arkflow_core::control::StreamMetricsSnapshot;
use arkflow_core::executor::metrics::KernelMetricsSnapshot;
use prometheus::proto::{Counter, Gauge, LabelPair, Metric, MetricFamily, MetricType};
use prometheus::{Encoder, TextEncoder};
use std::collections::BTreeMap;

type Label = (&'static str, String);

fn label_pairs(pairs: &[Label]) -> Vec<LabelPair> {
    pairs
        .iter()
        .map(|(name, value)| {
            let mut label = LabelPair::default();
            label.set_name((*name).to_string());
            label.set_value(value.clone());
            label
        })
        .collect()
}

/// Build one family from `(labels, value)` series; skipped when empty so a
/// Job without chains does not produce an empty exposition entry.
fn family(
    name: &str,
    help: &str,
    metric_type: MetricType,
    series: Vec<(Vec<Label>, u64)>,
) -> Option<MetricFamily> {
    if series.is_empty() {
        return None;
    }
    let mut output = MetricFamily::default();
    output.set_name(name.to_string());
    output.set_help(help.to_string());
    output.set_field_type(metric_type);
    for (labels, value) in series {
        let mut metric = Metric::default();
        metric.set_label(label_pairs(&labels));
        match metric_type {
            MetricType::COUNTER => {
                let mut counter = Counter::default();
                counter.set_value(value as f64);
                metric.set_counter(counter);
            }
            _ => {
                let mut gauge = Gauge::default();
                gauge.set_value(value as f64);
                metric.set_gauge(gauge);
            }
        }
        output.mut_metric().push(metric);
    }
    Some(output)
}

/// Prometheus families for one kernel Job snapshot. `extra` carries
/// aggregation labels (currently only `node` for the Hub export).
pub fn kernel_job_families(
    job_id: &str,
    snapshot: &KernelMetricsSnapshot,
    extra: &[Label],
) -> Vec<MetricFamily> {
    let with_chain = |chain: &str| {
        let mut labels = extra.to_vec();
        labels.push(("job", job_id.to_string()));
        labels.push(("chain", chain.to_string()));
        labels
    };
    let job_labels = || {
        let mut labels = extra.to_vec();
        labels.push(("job", job_id.to_string()));
        labels
    };

    let mut families = Vec::new();
    let mut batches_in = Vec::new();
    let mut batches_out = Vec::new();
    let mut rows = Vec::new();
    let mut errors = Vec::new();
    let mut dlq_routed = Vec::new();
    let mut dlq_dropped = Vec::new();
    let mut dlq_retry_exhausted = Vec::new();
    let mut circuit_breaker_trips = Vec::new();
    let mut dlq_sink_retries = Vec::new();
    let mut in_flight = Vec::new();
    let mut mean_latency_us = Vec::new();
    for (chain_id, chain) in &snapshot.chains {
        batches_in.push((with_chain(chain_id), chain.batches_in));
        batches_out.push((with_chain(chain_id), chain.batches_out));
        rows.push((with_chain(chain_id), chain.rows));
        errors.push((with_chain(chain_id), chain.errors));
        dlq_routed.push((with_chain(chain_id), chain.dlq_routed));
        dlq_dropped.push((with_chain(chain_id), chain.dlq_dropped));
        dlq_retry_exhausted.push((with_chain(chain_id), chain.dlq_retry_exhausted));
        circuit_breaker_trips.push((with_chain(chain_id), chain.circuit_breaker_trips));
        dlq_sink_retries.push((with_chain(chain_id), chain.dlq_sink_retries));
        in_flight.push((with_chain(chain_id), chain.in_flight));
        mean_latency_us.push((with_chain(chain_id), chain.mean_latency_us));
    }
    families.extend(family(
        "arkflow_job_chain_batches_in_total",
        "Batches accepted into the chain.",
        MetricType::COUNTER,
        batches_in,
    ));
    families.extend(family(
        "arkflow_job_chain_batches_out_total",
        "Batches emitted downstream (or written by a sink chain).",
        MetricType::COUNTER,
        batches_out,
    ));
    families.extend(family(
        "arkflow_job_chain_rows_total",
        "Rows flowing through the chain.",
        MetricType::COUNTER,
        rows,
    ));
    families.extend(family(
        "arkflow_job_chain_errors_total",
        "Processing errors in the chain.",
        MetricType::COUNTER,
        errors,
    ));
    families.extend(family(
        "arkflow_job_chain_dlq_routed_total",
        "Records routed to error_output under the structured-DLQ policy.",
        MetricType::COUNTER,
        dlq_routed,
    ));
    families.extend(family(
        "arkflow_job_chain_dlq_dropped_total",
        "Records discarded by on_error: drop.",
        MetricType::COUNTER,
        dlq_dropped,
    ));
    families.extend(family(
        "arkflow_job_chain_dlq_retry_exhausted_total",
        "DLQ-sink write retries that ran out of attempts: the delivery could \
         not be dead-lettered and the job fails (fatal). For a NoopAck source \
         the delivery is really lost.",
        MetricType::COUNTER,
        dlq_retry_exhausted,
    ));
    families.extend(family(
        "arkflow_job_chain_circuit_breaker_trips_total",
        "Consecutive-error circuit-breaker trips in the chain.",
        MetricType::COUNTER,
        circuit_breaker_trips,
    ));
    families.extend(family(
        "arkflow_job_chain_dlq_sink_retries_total",
        "Error-sink write retries taken under the DLQ retry budget.",
        MetricType::COUNTER,
        dlq_sink_retries,
    ));
    families.extend(family(
        "arkflow_job_chain_in_flight",
        "Envelopes currently parked on the chain's outbound edges (backlog).",
        MetricType::GAUGE,
        in_flight,
    ));
    families.extend(family(
        "arkflow_job_chain_mean_latency_us",
        "Mean per-batch processing time in microseconds.",
        MetricType::GAUGE,
        mean_latency_us,
    ));

    families.extend(family(
        "arkflow_job_checkpoint_duration_ms",
        "Last checkpoint duration in milliseconds.",
        MetricType::GAUGE,
        vec![(job_labels(), snapshot.checkpoint_duration_ms)],
    ));
    families.extend(family(
        "arkflow_job_checkpoint_failures_total",
        "Failed checkpoints.",
        MetricType::COUNTER,
        vec![(job_labels(), snapshot.checkpoint_failures)],
    ));
    families.extend(family(
        "arkflow_job_watermark_lag_ms",
        "Max watermark lag across sources in milliseconds.",
        MetricType::GAUGE,
        vec![(job_labels(), snapshot.watermark_lag_ms)],
    ));
    families.extend(family(
        "arkflow_job_late_events_total",
        "Late events dropped/routed/updated across event-time gates.",
        MetricType::COUNTER,
        vec![(job_labels(), snapshot.late_events)],
    ));
    families.extend(family(
        "arkflow_job_wal_flush_failures_total",
        "Background flush failures of the Job's input WAL (0 when the Job has no WAL).",
        MetricType::COUNTER,
        vec![(job_labels(), snapshot.wal_flush_failures)],
    ));
    families
}

/// Prometheus families for one Stream. Names, labels, and meanings of the
/// legacy `arkflow_stream_*` series are preserved; HELP/TYPE metadata is new.
pub fn stream_families(
    stream_id: &str,
    metrics: &StreamMetricsSnapshot,
    extra: &[Label],
) -> Vec<MetricFamily> {
    let labels = || {
        let mut all = extra.to_vec();
        all.push(("stream_id", stream_id.to_string()));
        all
    };
    let one = |value: u64| vec![(labels(), value)];
    let mut families = Vec::new();
    families.extend(family(
        "arkflow_stream_input_messages",
        "Cumulative input messages per Stream.",
        MetricType::COUNTER,
        one(metrics.input_messages),
    ));
    families.extend(family(
        "arkflow_stream_output_messages",
        "Cumulative output messages per Stream.",
        MetricType::COUNTER,
        one(metrics.output_messages),
    ));
    families.extend(family(
        "arkflow_stream_restarts",
        "Cumulative Stream restarts.",
        MetricType::COUNTER,
        one(metrics.restarts),
    ));
    families.extend(family(
        "arkflow_stream_in_flight",
        "Envelopes in flight across the Stream's kernel chains.",
        MetricType::GAUGE,
        one(metrics.in_flight),
    ));
    families.extend(family(
        "arkflow_stream_mean_latency_us",
        "Max mean per-batch processing time across kernel chains (microseconds).",
        MetricType::GAUGE,
        one(metrics.mean_latency_us),
    ));
    families.extend(family(
        "arkflow_stream_checkpoint_duration_ms",
        "Last checkpoint duration in milliseconds.",
        MetricType::GAUGE,
        one(metrics.checkpoint_duration_ms),
    ));
    families.extend(family(
        "arkflow_stream_checkpoint_failures",
        "Cumulative failed checkpoints.",
        MetricType::COUNTER,
        one(metrics.checkpoint_failures),
    ));
    families.extend(family(
        "arkflow_stream_watermark_lag_ms",
        "Max watermark lag across sources in milliseconds.",
        MetricType::GAUGE,
        one(metrics.watermark_lag_ms),
    ));
    families.extend(family(
        "arkflow_stream_late_events",
        "Cumulative late events across event-time gates.",
        MetricType::COUNTER,
        one(metrics.late_events),
    ));
    families.extend(family(
        "arkflow_stream_wal_flush_failures_total",
        "Cumulative background flush failures of the Stream's input WAL.",
        MetricType::COUNTER,
        one(metrics.wal_flush_failures),
    ));
    families
}

/// Prometheus families for the standalone local Jobs' lifecycle statuses
/// (`job_failure_policy` supervision): two low-cardinality counters per
/// declared Job, labeled only by the Job id. Error text never becomes a
/// label; isolated failures stay visible through `arkflow_job_failures_total`
/// and the engine logs.
pub fn local_job_families(
    statuses: &BTreeMap<String, arkflow_core::runtime::LocalJobStatus>,
) -> Vec<MetricFamily> {
    let series = |value: &dyn Fn(&arkflow_core::runtime::LocalJobStatus) -> u64| {
        statuses
            .values()
            .map(|status| (vec![("job", status.job_id.clone())], value(status)))
            .collect::<Vec<(Vec<Label>, u64)>>()
    };
    let restarts = series(&|status: &arkflow_core::runtime::LocalJobStatus| status.restarts);
    let failures = series(&|status: &arkflow_core::runtime::LocalJobStatus| status.failures);
    vec![
        family(
            "arkflow_job_restarts_total",
            "Restart attempts initiated by job_failure_policy: restart.",
            MetricType::COUNTER,
            restarts,
        ),
        family(
            "arkflow_job_failures_total",
            "Startup or runtime failures of the Job under job_failure_policy supervision.",
            MetricType::COUNTER,
            failures,
        ),
    ]
    .into_iter()
    .flatten()
    .collect()
}

/// Process-global gauge of pooled SQL session contexts currently leased (the
/// sum over every SQL processor's context pool, maintained by
/// arkflow-plugin's `SessionContextPool`). Renders unconditionally from zero
/// so dashboards can alert on the family's presence; the gauge is
/// process-wide — no per-job attribution — because the component owns its
/// pool and receives no per-chain handle at construction time.
pub fn sql_pool_families() -> Vec<MetricFamily> {
    family(
        "arkflow_sql_pool_in_use",
        "Pooled SQL session contexts currently leased across the process.",
        MetricType::GAUGE,
        vec![(vec![], arkflow_core::executor::sql_pool_in_use())],
    )
    .into_iter()
    .collect()
}

/// Render the full local data-plane exposition: legacy Stream series plus
/// every locally running kernel Job. Streams sort by id, jobs by id, and
/// chain series follow the snapshot's (sorted) chain map order.
pub fn data_plane_exposition(
    streams: &[(String, StreamMetricsSnapshot)],
    jobs: &BTreeMap<String, KernelMetricsSnapshot>,
) -> String {
    let mut families = Vec::new();
    for (stream_id, metrics) in streams {
        families.extend(stream_families(stream_id, metrics, &[]));
    }
    for (job_id, snapshot) in jobs {
        families.extend(kernel_job_families(job_id, snapshot, &[]));
    }
    encode_families(families)
}

/// Control-plane storage actor observability: the queue-depth gauge is a
/// process-global snapshot, so it renders as a single unlabeled series.
pub fn storage_families() -> Vec<MetricFamily> {
    let depth = crate::storage::STORAGE_QUEUE_DEPTH.load(std::sync::atomic::Ordering::Relaxed);
    family(
        "arkflow_storage_queue_depth",
        "Commands buffered in the storage actor queue (plus the one in flight).",
        MetricType::GAUGE,
        vec![(vec![], depth)],
    )
    .into_iter()
    .collect()
}

/// Single-node data-plane connection-rejection counter, backed by the
/// process's `NetworkManager`. Renders only while a data plane runs in this
/// process (a colocated-only node exports no series); the value starts at 0
/// so scrapes can alert on the family's presence.
pub fn data_plane_rejection_family(active: bool, rejected: u64) -> Vec<MetricFamily> {
    if !active {
        return Vec::new();
    }
    family(
        "arkflow_data_plane_rejected_connections_total",
        "Cumulative data-plane shuffle connections rejected by bounded-resource limits.",
        MetricType::COUNTER,
        vec![(vec![], rejected)],
    )
    .into_iter()
    .collect()
}

/// Hub export of the data-plane connection-rejection counter: one
/// `{node="<id>"}` series per reporting node. Nodes running colocated-only
/// never report the metric, and an expired lease drops a node's series with
/// the rest of its report. No labels beyond the closed `node` vocabulary.
pub fn hub_data_plane_rejection_families(nodes: &[(String, u64)]) -> Vec<MetricFamily> {
    family(
        "arkflow_data_plane_rejected_connections_total",
        "Cumulative data-plane shuffle connections rejected by bounded-resource limits.",
        MetricType::COUNTER,
        nodes
            .iter()
            .map(|(node_id, value)| (vec![("node", node_id.clone())], *value))
            .collect(),
    )
    .into_iter()
    .collect()
}

/// Control-plane rate-limit rejection counters (`control-plane-rate-limiting`
/// capability): one series per plane and bucket class. Series render only/// after their first rejection, so a fresh process (and the observability-only
/// router, where no API is served) exports an empty exposition; labels are a
/// closed vocabulary and never carry credential-derived values.
pub fn rate_limit_families() -> Vec<MetricFamily> {
    use crate::api::rate_limit::{rejection_total, KeyKind, Plane};
    let planes = [("local", Plane::Local), ("hub", Plane::Hub)];
    let kinds = [
        ("principal", KeyKind::Principal),
        ("node", KeyKind::Node),
        ("catch_all", KeyKind::CatchAll),
    ];
    let series: Vec<(Vec<Label>, u64)> = planes
        .iter()
        .flat_map(|(plane_label, plane)| {
            kinds
                .iter()
                .filter_map(move |(kind_label, kind)| {
                    let total = rejection_total(*plane, *kind);
                    (total > 0).then(|| {
                        (
                            vec![
                                ("plane", (*plane_label).to_string()),
                                ("key_kind", (*kind_label).to_string()),
                            ],
                            total,
                        )
                    })
                })
                .collect::<Vec<_>>()
        })
        .collect();
    family(
        "arkflow_control_plane_rate_limit_rejections_total",
        "Requests rejected by control-plane rate limiting.",
        MetricType::COUNTER,
        series,
    )
    .into_iter()
    .collect()
}

/// Encode families as Prometheus text format 0.0.4 (HELP/TYPE included).
/// Merge families that share a metric name. The exporter builds one family
/// per Stream/Job, so a scrape spanning several of them would otherwise
/// repeat that family's HELP/TYPE header and split its samples across
/// declarations — which stricter collectors reject.
fn merge_families(families: Vec<MetricFamily>) -> Vec<MetricFamily> {
    let mut merged: Vec<MetricFamily> = Vec::with_capacity(families.len());
    let mut index_by_name: BTreeMap<String, usize> = BTreeMap::new();
    for family in families {
        let name = family.name().to_string();
        match index_by_name.get(&name).copied() {
            Some(index) => {
                let samples = family.metric.to_vec();
                merged[index].mut_metric().extend(samples);
            }
            None => {
                index_by_name.insert(name, merged.len());
                merged.push(family);
            }
        }
    }
    merged
}

pub fn encode_families(families: Vec<MetricFamily>) -> String {
    let families = merge_families(families);
    let encoder = TextEncoder::new();
    let mut buffer = Vec::new();
    encoder
        .encode(&families, &mut buffer)
        .expect("Prometheus text encoding cannot fail");
    String::from_utf8(buffer).expect("Prometheus text exposition is UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;
    use arkflow_core::executor::metrics::ChainMetricsSnapshot;
    use arkflow_core::runtime::LocalJobStatus;
    use std::collections::BTreeMap;

    fn chain(batches_in: u64, errors: u64, in_flight: u64) -> ChainMetricsSnapshot {
        let mut snapshot = ChainMetricsSnapshot {
            dlq_routed: 0,
            dlq_dropped: 0,
            dlq_retry_exhausted: 0,
            circuit_breaker_trips: 0,
            dlq_sink_retries: 0,
            batches_in,
            batches_out: batches_in,
            rows: batches_in * 3,
            errors,
            in_flight,
            mean_latency_us: 42,
        };
        if errors > 0 {
            // The erroring fixture chain also exercises the DLQ counters.
            snapshot.dlq_routed = 5;
            snapshot.dlq_dropped = 1;
            snapshot.circuit_breaker_trips = 1;
        }
        snapshot
    }

    fn job_snapshot() -> KernelMetricsSnapshot {
        let mut chains = BTreeMap::new();
        chains.insert("src".to_string(), chain(7, 0, 2));
        chains.insert("sql".to_string(), chain(5, 3, 0));
        KernelMetricsSnapshot {
            chains,
            checkpoint_duration_ms: 120,
            checkpoint_failures: 1,
            watermark_lag_ms: 250,
            late_events: 4,
            wal_flush_failures: 2,
        }
    }

    fn exposition_text() -> String {
        let mut jobs = BTreeMap::new();
        jobs.insert("orders-job".to_string(), job_snapshot());
        data_plane_exposition(&[], &jobs)
    }

    #[test]
    fn counters_declared_with_total_names_and_gauges_without() {
        let text = exposition_text();
        assert!(text.contains("# TYPE arkflow_job_chain_batches_in_total counter"));
        assert!(text.contains("# TYPE arkflow_job_chain_errors_total counter"));
        assert!(text.contains("# TYPE arkflow_job_checkpoint_failures_total counter"));
        assert!(text.contains("# TYPE arkflow_job_late_events_total counter"));
        assert!(text.contains("# TYPE arkflow_job_wal_flush_failures_total counter"));
        assert!(text.contains("# TYPE arkflow_job_chain_in_flight gauge"));
        assert!(text.contains("# TYPE arkflow_job_chain_mean_latency_us gauge"));
        assert!(text.contains("# TYPE arkflow_job_checkpoint_duration_ms gauge"));
        assert!(text.contains("# TYPE arkflow_job_watermark_lag_ms gauge"));
        for name in [
            "arkflow_job_chain_batches_in_total",
            "arkflow_job_chain_in_flight",
        ] {
            assert!(
                text.contains(&format!("# HELP {name} ")),
                "missing HELP for {name}"
            );
        }
    }

    #[test]
    fn dlq_retry_exhaustion_renders_as_a_counter_with_help() {
        let mut jobs = BTreeMap::new();
        jobs.insert("orders-job".to_string(), job_snapshot());
        let text = data_plane_exposition(&[], &jobs);
        assert!(text.contains("# TYPE arkflow_job_chain_dlq_retry_exhausted_total counter"));
        assert!(
            text.contains("# HELP arkflow_job_chain_dlq_retry_exhausted_total "),
            "the exhaustion counter must carry HELP"
        );
        assert!(
            text.contains(
                "arkflow_job_chain_dlq_retry_exhausted_total{job=\"orders-job\",chain=\"sql\"} 0"
            ),
            "zero series renders so scrapes can alert on presence:\n{text}"
        );
    }

    #[test]
    fn sql_pool_gauge_renders_unconditionally_from_zero() {
        let text = encode_families(sql_pool_families());
        assert!(
            text.contains("# TYPE arkflow_sql_pool_in_use gauge"),
            "{text}"
        );
        assert!(text.contains("# HELP arkflow_sql_pool_in_use "), "{text}");
        assert!(text.contains("arkflow_sql_pool_in_use 0"), "{text}");
    }

    #[test]
    fn multi_job_exposition_declares_each_family_once() {
        let mut jobs = BTreeMap::new();
        jobs.insert("job-a".to_string(), job_snapshot());
        jobs.insert("job-b".to_string(), job_snapshot());
        let text = data_plane_exposition(&[], &jobs);
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("# HELP arkflow_job_chain_batches_in_total "))
                .count(),
            1,
            "one HELP header per metric family:\n{text}"
        );
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("arkflow_job_chain_batches_in_total{"))
                .count(),
            4,
            "samples from both jobs stay in the same family:\n{text}"
        );
    }

    #[test]
    fn exposition_is_parseable_and_values_match_the_snapshot() {
        let text = exposition_text();
        // Format 0.0.4 sample lines: name{labels} value. Label order follows
        // the vocabulary insertion order: extra labels, then job, then chain.
        assert!(
            text.contains("arkflow_job_chain_batches_in_total{job=\"orders-job\",chain=\"src\"} 7"),
            "unexpected exposition:\n{text}"
        );
        assert!(text.contains("arkflow_job_chain_errors_total{job=\"orders-job\",chain=\"sql\"} 3"));
        assert!(
            text.contains("arkflow_job_chain_dlq_routed_total{job=\"orders-job\",chain=\"sql\"} 5"),
            "the dlq_routed family must reach the exposition:\n{text}"
        );
        assert!(text
            .contains("arkflow_job_chain_dlq_dropped_total{job=\"orders-job\",chain=\"sql\"} 1"));
        assert!(text.contains(
            "arkflow_job_chain_circuit_breaker_trips_total{job=\"orders-job\",chain=\"sql\"} 1"
        ));
        assert!(text.contains("arkflow_job_watermark_lag_ms{job=\"orders-job\"} 250"));
        assert!(text.contains("arkflow_job_checkpoint_duration_ms{job=\"orders-job\"} 120"));
        assert!(text.contains("arkflow_job_wal_flush_failures_total{job=\"orders-job\"} 2"));
        // Only the closed vocabulary appears as label names.
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            let (name, rest) = line.split_once('{').expect("sample line with labels");
            assert!(name.starts_with("arkflow_"), "unexpected series {name}");
            for label in rest.trim_end_matches('}').split("\",") {
                let key = label.split('=').next().unwrap_or("").trim_matches('"');
                assert!(
                    matches!(key, "job" | "chain" | "stream_id" | "node" | ""),
                    "unexpected label `{key}` in line `{line}`"
                );
            }
        }
    }

    #[test]
    fn error_values_never_change_the_series_vocabulary() {
        let mut quiet = job_snapshot();
        quiet.chains.get_mut("sql").unwrap().errors = 0;
        let mut loud = job_snapshot();
        loud.chains.get_mut("sql").unwrap().errors = 99_999;

        let render = |snapshot: &KernelMetricsSnapshot| {
            let mut jobs = BTreeMap::new();
            jobs.insert("orders-job".to_string(), snapshot.clone());
            // Compare the series vocabulary (family + label sets), not values.
            data_plane_exposition(&[], &jobs)
                .lines()
                .filter(|line| !line.starts_with('#'))
                .map(|line| line.split(' ').next().unwrap_or(line).to_string())
                .collect::<Vec<_>>()
        };
        assert_eq!(render(&quiet), render(&loud));
    }

    #[test]
    fn empty_snapshots_produce_a_valid_but_empty_exposition() {
        let text = data_plane_exposition(&[], &BTreeMap::new());
        assert!(text.is_empty());
    }

    #[test]
    fn job_without_wal_exports_a_zero_flush_failure_counter() {
        let mut jobs = BTreeMap::new();
        jobs.insert("no-wal".to_string(), KernelMetricsSnapshot::default());
        let text = data_plane_exposition(&[], &jobs);
        assert!(
            text.contains("arkflow_job_wal_flush_failures_total{job=\"no-wal\"} 0"),
            "unexpected exposition:\n{text}"
        );
    }

    #[test]
    fn stream_families_preserve_legacy_names_and_labels() {
        let metrics = StreamMetricsSnapshot {
            input_batches: 1,
            input_messages: 11,
            processing_errors: 0,
            output_batches: 1,
            output_messages: 9,
            input_errors: 0,
            input_reconnects: 0,
            output_errors: 0,
            restarts: 2,
            kernel_chains: BTreeMap::new(),
            in_flight: 0,
            mean_latency_us: 15,
            checkpoint_duration_ms: 0,
            checkpoint_failures: 0,
            watermark_lag_ms: 0,
            late_events: 0,
            wal_flush_failures: 3,
            dlq_sink_retries: 0,
        };
        let text = encode_families(stream_families("orders", &metrics, &[]));
        assert!(text.contains("arkflow_stream_input_messages{stream_id=\"orders\"} 11"));
        assert!(text.contains("arkflow_stream_output_messages{stream_id=\"orders\"} 9"));
        assert!(text.contains("arkflow_stream_restarts{stream_id=\"orders\"} 2"));
        assert!(text.contains("arkflow_stream_wal_flush_failures_total{stream_id=\"orders\"} 3"));
        assert!(text.contains("# TYPE arkflow_stream_input_messages counter"));
        assert!(text.contains("# TYPE arkflow_stream_in_flight gauge"));
        assert!(text.contains("# TYPE arkflow_stream_wal_flush_failures_total counter"));
    }

    #[test]
    fn hub_export_adds_a_node_label_in_front_of_the_vocabulary() {
        let text = encode_families(kernel_job_families(
            "orders-job",
            &job_snapshot(),
            &[("node", "node-a".to_string())],
        ));
        assert!(
            text.contains(
                "arkflow_job_chain_batches_in_total{node=\"node-a\",job=\"orders-job\",chain=\"src\"} 7"
            )
        );
        assert!(
            text.contains(
                "arkflow_job_wal_flush_failures_total{node=\"node-a\",job=\"orders-job\"} 2"
            ),
            "the WAL counter must carry the reporting node's label on the Hub export"
        );
    }

    #[test]
    fn data_plane_rejection_counter_renders_only_for_an_active_data_plane() {
        // Colocated-only process: no family at all.
        assert!(data_plane_rejection_family(false, 0).is_empty());
        // Active data plane: the family renders from zero, typed counter.
        let text = encode_families(data_plane_rejection_family(true, 0));
        assert!(text.contains("# TYPE arkflow_data_plane_rejected_connections_total counter"));
        assert!(text.contains("# HELP arkflow_data_plane_rejected_connections_total "));
        assert!(
            text.contains("arkflow_data_plane_rejected_connections_total 0"),
            "{text}"
        );
        let text = encode_families(data_plane_rejection_family(true, 2));
        assert!(
            text.contains("arkflow_data_plane_rejected_connections_total 2"),
            "{text}"
        );
    }

    #[test]
    fn hub_rejection_counter_carries_only_the_node_label() {
        let text = encode_families(hub_data_plane_rejection_families(&[
            ("node-a".to_string(), 2),
            ("node-b".to_string(), 7),
        ]));
        assert!(text.contains("# TYPE arkflow_data_plane_rejected_connections_total counter"));
        assert!(
            text.contains("arkflow_data_plane_rejected_connections_total{node=\"node-a\"} 2"),
            "{text}"
        );
        assert!(
            text.contains("arkflow_data_plane_rejected_connections_total{node=\"node-b\"} 7"),
            "{text}"
        );
        // One HELP header for the merged family.
        assert_eq!(
            text.lines()
                .filter(|line| line
                    .starts_with("# HELP arkflow_data_plane_rejected_connections_total "))
                .count(),
            1
        );
        // No reporting nodes: no family.
        assert!(hub_data_plane_rejection_families(&[]).is_empty());
    }

    #[test]
    fn rate_limit_rejections_render_a_closed_low_cardinality_family() {
        // Fresh process: no rejections, no family. (Cannot be asserted here —
        // the counters are process-global statics and other tests in this
        // binary record rejections concurrently.)
        use crate::api::rate_limit::{record_rejection_for_tests, KeyKind, Plane};
        record_rejection_for_tests(Plane::Local, KeyKind::Principal);
        let text = encode_families(rate_limit_families());
        assert!(text.contains("# TYPE arkflow_control_plane_rate_limit_rejections_total counter"));
        assert!(
            text.contains(
                "arkflow_control_plane_rate_limit_rejections_total{plane=\"local\",key_kind=\"principal\"}"
            ),
            "rejected series must render: {text}"
        );
        assert!(
            !text.contains("credential") && !text.contains("cred-"),
            "labels must never carry credential-derived values: {text}"
        );
    }

    fn local_status(job_id: &str, restarts: u64, failures: u64) -> LocalJobStatus {
        LocalJobStatus {
            job_id: job_id.to_string(),
            state: arkflow_core::runtime::LocalJobState::Restarting,
            restarts,
            failures,
            last_error: Some("injected".to_string()),
        }
    }

    #[test]
    fn local_job_counters_declare_help_type_and_job_label_only() {
        let mut statuses = BTreeMap::new();
        statuses.insert("ingest-a".to_string(), local_status("ingest-a", 2, 3));
        let text = encode_families(local_job_families(&statuses));
        assert!(
            text.contains("# TYPE arkflow_job_restarts_total counter"),
            "{text}"
        );
        assert!(
            text.contains("# TYPE arkflow_job_failures_total counter"),
            "{text}"
        );
        assert!(
            text.contains("# HELP arkflow_job_restarts_total "),
            "{text}"
        );
        assert!(
            text.contains("# HELP arkflow_job_failures_total "),
            "{text}"
        );
        assert!(
            text.contains("arkflow_job_restarts_total{job=\"ingest-a\"} 2"),
            "{text}"
        );
        assert!(
            text.contains("arkflow_job_failures_total{job=\"ingest-a\"} 3"),
            "{text}"
        );
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            let (_, rest) = line.split_once('{').expect("sample line with labels");
            for label in rest.trim_end_matches('}').split("\",") {
                let key = label.split('=').next().unwrap_or("").trim_matches('"');
                assert!(
                    matches!(key, "job" | ""),
                    "local Job counters must be labeled by `job` only: `{line}`"
                );
            }
        }
        // The error text never leaks into the exposition.
        assert!(!text.contains("injected"), "{text}");
    }

    #[test]
    fn healthy_local_job_exports_zero_value_counters_and_empty_registry_exports_none() {
        let mut statuses = BTreeMap::new();
        statuses.insert(
            "healthy-job".to_string(),
            LocalJobStatus {
                job_id: "healthy-job".to_string(),
                state: arkflow_core::runtime::LocalJobState::Running,
                restarts: 0,
                failures: 0,
                last_error: None,
            },
        );
        let text = encode_families(local_job_families(&statuses));
        assert!(
            text.contains("arkflow_job_restarts_total{job=\"healthy-job\"} 0"),
            "{text}"
        );
        assert!(
            text.contains("arkflow_job_failures_total{job=\"healthy-job\"} 0"),
            "{text}"
        );
        // No declared local Jobs: no families at all.
        assert!(local_job_families(&BTreeMap::new()).is_empty());
    }

    #[test]
    fn multi_job_local_counters_share_one_family_declaration() {
        let mut statuses = BTreeMap::new();
        statuses.insert("job-a".to_string(), local_status("job-a", 1, 1));
        statuses.insert("job-b".to_string(), local_status("job-b", 0, 2));
        let text = encode_families(local_job_families(&statuses));
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("# HELP arkflow_job_restarts_total "))
                .count(),
            1,
            "one HELP header per family:\n{text}"
        );
        assert_eq!(
            text.lines()
                .filter(|line| line.starts_with("arkflow_job_failures_total{"))
                .count(),
            2,
            "samples from both jobs stay in the same family:\n{text}"
        );
    }
}
