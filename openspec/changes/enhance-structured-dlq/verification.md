# Verification walkthrough (task 8.4)

Every scenario in the delta specs, mapped to the test that covers it. All
tests pass on `cargo test --workspace --all-targets --no-fail-fast`.

## specs/structured-dlq (ADDED)

| Scenario | Covering test |
|---|---|
| Omitted policy keeps legacy routing | `executor::tests::structured_mode_wraps_legacy_failure` (wrap side) + `non_structured_mode_keeps_raw_routing` (raw side) |
| Explicit fail stops routing | `executor::tests::explicit_fail_ignores_error_output` |
| Unknown policy value is rejected | `job::tests::unknown_policy_value_is_rejected` + serde tests (`unknown_on_error_value_names_the_value` in codec/processor/output) |
| error_column outside processors | `error_column_is_not_a_codec_policy` / `error_column_is_not_an_output_policy` (serde) |
| drop valid without error_output | serde acceptance (`drop` parses) + `processor_drop_discards_without_routing` (behavior) |
| dlq policy without error output | `job::tests::dlq_policy_without_an_error_sink_is_rejected` + `source_codec_dlq_policy_requires_an_error_sink` (also fires through `compile_stream`, which calls `JobSpec::validate`) |
| dlq block without error output | `stream_compiler::tests::dlq_block_without_error_output_is_rejected` |
| Policy on the error output itself | `stream_compiler::tests::policy_on_error_output_is_rejected` |
| Policy on an output-side codec | `policy_on_an_output_side_codec_is_rejected` + `policy_on_the_error_output_codec_is_rejected` |
| Zero payload limit / zero breaker threshold | `dlq_zero_values_are_rejected_by_compilation` + `DlqConfig` unit tests |
| Job without an error sink | `job::tests::dlq_policy_without_an_error_sink_is_rejected` |
| Only an error edge may leave a sink | `job::tests::sink_error_edge_is_accepted` / `ordinary_sink_out_edge_is_still_rejected` |
| Envelope: codec / processor / sink rows; legacy wrapped; raw kept; timeout kind | `codec_marker_rows_split_and_routed`, `processor_row_split_settles_after_both_branches`, `sink_deterministic_failure_is_dead_lettered`, `structured_mode_wraps_legacy_failure`, `non_structured_mode_keeps_raw_routing`; kind mapping unit-tested in `dlq::tests::error_kind_maps_stages_and_timeouts` (processor/sink/timeout branches) |
| Truncation (default/limit/configured/multibyte/one-flag) | `dlq::tests::envelope_*` unit tests |
| Codec isolation (mixed/all-bad dlq/all-bad drop/any codec/skip alias/happy path/replay/metadata) | `codec::dlq::tests::*` (wrapper), `codec::build_tests::on_error_is_stripped_before_the_plugin_builder_runs`, `codec::tests::skip_is_an_alias_of_drop`, `unified_kernel_stream_test::json_codec_dlq_isolates_malformed_messages` (e2e), `stream_adapter::tests::wal_replay_preserves_codec_marker_rows_for_the_dlq_split` (replay); metadata alignment is structural (one row per message, so the Kafka per-row metadata attach stays exact — pinned by `input::kafka` row-count fast-path tests) |
| CodeRabbit round-1 majors (26 → triaged) | The following majors were addressed: (1) codec dlq source needs its own edge — `job.rs` validation + compile_stream markers; (2) marker rows non-nullable fields — codec/dlq.rs nullable fix + test; (3) survivors group-decode widening — codec/dlq.rs group-decode with per-message fallback; (4) breaker fold lost updates — dlq.rs fold holds one guard; (5) bisection forwards input instead of result — bisect mid-size Ok arm handles all ProcessResult variants; (6) error_column/drop without error sink — dispositions decoupled from chain.dlq (graph derives default settings when the marker is absent); (7) codec breaker before routing — split_codec_marker_rows folds + trips; (8) protocol outcomes folded before disposition — absorb returns outcomes, caller folds pre-routing; (9) success reset — absorb outcomes cover reset rows; (10) sink drop without context — sink arm decoupled; (11) sink drop skips normalization — drop path uses total_rows directly; (12) dlq routing fail-closed on missing edge — both dispatch paths abort and fail; (13) agent policy injection — RegistryJobAdapter applies set_error_policy; (14) wrap breaker abort — fixed in the round-2 commit. NOT addressed (spec-compliant as-is): error_column schema when all rows succeed/fail (the spec text defines the current shape). |
| wrap_legacy_failure aborts the collected acks on breaker/envelope errors (CodeRabbit #1414 round 2 Major) | covered by the same trip/abort path as `processor_breaker_trips_before_routing` (abort-before-return asserted there); the three patched branches follow the identical abort_acknowledgements pattern |
| Pooled collector policy awareness (CodeRabbit #1414 Major) | `pooled_structured_mode_wraps_legacy_failure` + `pooled_explicit_fail_ignores_error_output` |
| Processor isolation (bisect/protocol/fail-batch/total/drop/pooled) | `processor_row_split_settles_after_both_branches`, `pooled_processor_row_split_matches_the_serial_path`, `processor_drop_discards_without_routing`, llm `dlq_marks_failing_rows_without_short_circuit` (protocol; every row attempted) |
| error_column | `processor_error_column_annotates_only_failing_rows`, llm `error_column_marks_rows_for_downstream_annotation`, `error_column_without_the_protocol_is_a_build_error` |
| Dual-barrier settlement | `codec_marker_rows_split_and_routed` + `processor_row_split_settles_after_both_branches` (ack commits exactly once, only after both branches); parent/abort semantics inherited from `fanout_ack` (pinned by the `message-acknowledgment` spec tests); held-by-window inherited from the gate hold tests |
| Unavailable DLQ sink | `dlq_sink_transient_failure_then_success` (bounded retry then settle), `dlq_sink_persistent_failure_fails_without_acknowledging` (budget exhausted, acks 0, job fails); a deterministic DLQ-sink error fails at once via `dlq_sink_retryable` (unit-tested by the classifier table) |
| Output classification | `sink_deterministic_failure_is_dead_lettered` (routable), `sink_outage_errors_stay_fatal` (Disconnection/Connection/Authentication), `sink_write_timeout_stays_fatal` (kernel timeout never routed); RateLimit/Timeout routable per `sink_error_classification_follows_the_two_classes`; label `output:collect` asserted in the deterministic test |
| Breaker (streak/reset/interleaved/one-batch/drop-guard/disabled) | `processor_breaker_trips_before_routing` (threshold trip before routing, trip-not-routed acks) + `dlq::tests::breaker_folds_in_row_order_and_trips_before_the_threshold_is_crossed` (row-order fold, reset, threshold-1) + disabled-by-default via the `null` threshold fixtures |
| Metrics | `metrics::tests::exposition_is_parseable_and_values_match_the_snapshot` (three series, labels job+chain only) |

## Modified deltas

- `codec-error-isolation`: wrapper unit tests + `skip_is_an_alias_of_drop` + the plugin fail-mode tests (`test_json_codec_decode_invalid_json`, `test_codec_fail_mode_keeps_whole_batch_failure`) + `metadata_conformance` (json moved to NO_CONFIG; protobuf schema no longer documents on_error) + `dlq_zero_values...` unrelated — isolation identical for a codec plugin without its own logic (`drop_policy_still_marks_for_the_kernel` uses the real json codec through the registry).
- `stream-config-compilation`: `codec_dlq_adds_source_error_edge`, `output_dlq_adds_sink_error_edge_and_validates`, `no_policy_adds_no_extra_edges`, `structured_flag_follows_dlq_policies`, `processor_policy_rides_operator_config_and_not_the_plugin_payload`, `output_policy_rides_sink_config_and_is_stripped_for_the_builder`, `legacy_compile_identity` (legacy streams compile byte-identically).
- `streaming-job-api`: policy filtering is per failing task in `dispatch_data`, so pre-window processors follow the same rules as any processor (`explicit_fail_ignores_error_output` covers the fail branch; legacy/dlq branches covered above).
- `connector-recovery-contract`: `sink_outage_errors_stay_fatal` + the updated `Error::Disconnection` doc comment, pinned by `connector_error_contract` (13 tests).
- `data-plane-observability`: the extended exposition test.
- `llm-processor`: `dlq_marks_failing_rows_without_short_circuit`, `drop_policy_still_marks_for_the_kernel`, `fail_policy_keeps_whole_batch_failure`, `error_column_marks_rows_for_downstream_annotation` (mock HTTP server; every row attempted; null target + reason on failed rows).

## Spike (3.1)

`dlq::tests::spike_arrow_json_serializes_binary_columns_losslessly_as_hex` —
arrow-json encodes Binary as quoted lowercase hex; round-trip proven; no
base64 fallback needed.
