//! StreamConfig → JobSpec compiler.
//!
//! Every legacy YAML stream compiles deterministically into a JobSpec executed
//! by the unified kernel: input → source operator, the linear processor chain
//! → fused Map chain operators (same processor configs), output → sink
//! operator. Window buffers become window operators in processing-time mode;
//! the error output becomes a side sink reachable from a filter chain; WAL
//! durability passes through to the built input unchanged (the WAL is a
//! property of the input, not the execution model).

use crate::job::{
    EdgeSpec, JobId, JobSpec, JobVersion, LateEventPolicy, OperatorKind, OperatorSpec, SinkSpec,
    SourceSpec, TimeMode, TimeSpec,
};
use crate::stream::StreamConfig;
use crate::Error;
use serde_json::json;

/// Key under which the compiled source/sink payloads carry the original
/// codec config (see `StreamJobAdapter::decode_codec`).
pub(crate) const CODEC_PAYLOAD_KEY: &str = "__stream_codec";

/// Compile one stream (by config index) into a JobSpec.
pub fn compile_stream(stream: &StreamConfig, index: usize) -> Result<JobSpec, Error> {
    let stream_id = stream
        .id
        .as_deref()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("stream-{index}"));
    // Stream-only policy checks (structured-dlq). The generic policy rules
    // run later inside `JobSpec::validate`; these need the whole StreamConfig
    // shape, so they live here.
    if let Some(dlq) = &stream.dlq {
        if stream.error_output.is_none() {
            return Err(Error::Config(format!(
                "stream '{stream_id}' declares a dlq block but has no error_output; add an \
                 error_output to receive dead letters"
            )));
        }
        dlq.validate()
            .map_err(|error| Error::Config(format!("stream '{stream_id}': {error}")))?;
    }
    if let Some(error_output) = &stream.error_output {
        if error_output
            .on_error
            .is_some_and(|policy| policy != crate::output::OutputOnError::Fail)
        {
            return Err(Error::Config(format!(
                "stream '{stream_id}' sets on_error on error_output; error_output only supports \
                 on_error: fail (omit the key)"
            )));
        }
        if let Some(codec) = &error_output.codec {
            if codec
                .on_error
                .is_some_and(|policy| policy != crate::codec::CodecOnError::Fail)
            {
                return Err(Error::Config(format!(
                    "stream '{stream_id}' sets on_error on error_output.codec; the codec policy \
                     applies to input decoding only"
                )));
            }
        }
    }
    if let Some(codec) = &stream.output.codec {
        if codec
            .on_error
            .is_some_and(|policy| policy != crate::codec::CodecOnError::Fail)
        {
            return Err(Error::Config(format!(
                "stream '{stream_id}' sets on_error on output.codec; the codec policy applies \
                 to input decoding only"
            )));
        }
    }
    let job_id = JobId::new(sanitize_id(&stream_id)).map_err(|_| {
        Error::Config(format!(
            "stream id '{stream_id}' cannot map to a Job id; use letters, numbers, '-' or '_'"
        ))
    })?;
    // Structured-DLQ settings ride the error-sink operator config: the graph
    // builder parses them once into the chain's `DlqContext`. `structured` is
    // true only when an operator explicitly opted in with `on_error: dlq`.
    let dlq_settings = stream.dlq.clone().unwrap_or_default();
    let structured = structured_dlq_mode(stream);

    let mut operators = Vec::new();
    let mut edges = Vec::new();
    let mut sources = Vec::new();
    let mut sinks = Vec::new();

    // Source operator: the stream's input config rides along in `config` so
    // the registry adapter can rebuild it verbatim (type + codec + settings).
    let source_operator_id = "source".to_string();
    // Preserve `pipeline.thread_num` as bounded chain-level processor
    // worker concurrency (the legacy Stream contract) without changing
    // the source partition topology: the value rides the source config
    // and the graph builder copies it onto the source chain.
    //
    // A window buffer makes the chain single-parallelism (keyed state and
    // the window operator's internal ordering need one worker). An
    // explicitly configured thread_num above one is rejected here: the
    // graph always clamped it to 1, so the setting never took effect and
    // silently ignoring it hides a misconfiguration. The DEFAULT thread
    // num (CPU count) is not an explicit choice and compiles to 1 exactly
    // as the old clamp behaved.
    let window_buffered = stream.buffer.as_ref().is_some_and(|buffer| {
        matches!(
            buffer.buffer_type.as_str(),
            "tumbling_window" | "session_window"
        )
    });
    let requested_parallelism = stream.pipeline.thread_num.max(1);
    // The worker pool allocates channel capacity, task handles, and spawned
    // workers from this value; an absurd configuration must fail validation
    // instead of exhausting memory at start.
    if requested_parallelism > 1024 {
        return Err(Error::Config(format!(
            "stream '{stream_id}' pipeline.thread_num is {requested_parallelism}; the maximum \
             supported processor parallelism is 1024"
        )));
    }
    let chain_parallelism = if window_buffered && requested_parallelism > 1 {
        if requested_parallelism == crate::pipeline::default_thread_num() {
            1
        } else {
            return Err(Error::Config(format!(
                "stream '{stream_id}' uses a window buffer, so its processor chain runs \
                 single-threaded; pipeline.thread_num is {requested_parallelism} — set it to \
                 1 or remove it"
            )));
        }
    } else {
        requested_parallelism
    };
    operators.push(OperatorSpec {
        id: source_operator_id.clone(),
        kind: OperatorKind::Source,
        stateful: false,
        key_field: None,
        config: json!({
            "__arkflow_processor_parallelism": chain_parallelism,
        }),
    });
    sources.push(SourceSpec {
        operator_id: source_operator_id.clone(),
        input_type: stream.input.input_type.clone(),
        config: input_config_payload(stream),
        codec: stream.input.codec.clone(),
        time: TimeSpec {
            mode: TimeMode::ProcessingTime,
            timestamp_field: None,
            watermark: None,
            allowed_lateness_ms: 0,
            late_event_policy: LateEventPolicy::Drop,
            late_event_route: None,
        },
    });

    // A legacy window emits a batch before the configured pipeline processors
    // see it. Keep that established order in the compiled graph so processors
    // transform the concatenated payload, rather than changing what is
    // grouped and when it is emitted.
    let mut upstream = source_operator_id.clone();
    let mut error_source_operator_ids = Vec::new();
    if let Some(buffer) = &stream.buffer {
        let buffer_type = buffer.buffer_type.as_str();
        match buffer_type {
            "memory" => { /* no-op: bounded channels already provide buffering */ }
            "tumbling_window" | "session_window" => {
                let window_config = window_config(buffer_type, buffer)?;
                let operator_id = "window".to_string();
                operators.push(OperatorSpec {
                    id: operator_id.clone(),
                    kind: OperatorKind::Window,
                    stateful: true,
                    key_field: Some(
                        window_config
                            .get("key_field")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("__arkflow_window_all")
                            .to_string(),
                    ),
                    config: window_config,
                });
                edges.push(EdgeSpec {
                    id: format!("edge-{upstream}-{operator_id}"),
                    from: upstream.clone(),
                    to: operator_id.clone(),
                    partitioned: false,
                });
                upstream = operator_id.clone();
                error_source_operator_ids.push(operator_id);
            }
            "sliding_window" => {
                return Err(Error::Config(
                    "legacy sliding_window uses row-count window_size/slide_size and cannot be \
                     represented by the event-time window operator; declare a Job window or use \
                     an explicit processor for row-count batching"
                        .into(),
                ));
            }
            "join" => {
                return Err(Error::Config(
                    "buffer type 'join' cannot compile: the unified kernel expresses \
                     stream-stream join as a Job DAG join operator with exactly two inbound \
                     edges; declare a local Job with a join operator instead of a Stream join \
                     buffer"
                        .into(),
                ));
            }
            other => {
                return Err(Error::Config(format!(
                    "unknown buffer type '{other}' while compiling stream '{stream_id}'"
                )));
            }
        }
    }

    // Processor chain: one operator per configured processor, wired linearly.
    // Stateful window buffers already sit upstream, preserving legacy
    // buffer-before-processor semantics.
    for (position, processor) in stream.pipeline.processors.iter().enumerate() {
        let operator_id = processor_operator_id(position, &processor.processor_type);
        operators.push(OperatorSpec {
            id: operator_id.clone(),
            kind: OperatorKind::Map,
            stateful: false,
            key_field: None,
            config: processor_config_payload(processor, structured),
        });
        edges.push(EdgeSpec {
            id: format!("edge-{upstream}-{operator_id}"),
            from: upstream.clone(),
            to: operator_id.clone(),
            partitioned: false,
        });
        upstream = operator_id;
        error_source_operator_ids.push(upstream.clone());
    }

    // Sink operator: the stream's output config rides in `config`.
    let sink_operator_id = "sink".to_string();
    // The sink operator config carries the policy markers the graph builder
    // reads (disposition + envelope label), mirroring the processor path.
    let mut sink_operator_config = json!({});
    if let Some(policy) = stream.output.on_error {
        sink_operator_config["__arkflow_on_error"] = json!(policy);
        if stream.output.on_error != Some(crate::output::OutputOnError::Fail) {
            sink_operator_config["__arkflow_operator_label"] = json!(format!(
                "output:{}",
                stream
                    .output
                    .name
                    .as_deref()
                    .unwrap_or(stream.output.output_type.as_str())
            ));
        }
    }
    operators.push(OperatorSpec {
        id: sink_operator_id.clone(),
        kind: OperatorKind::Sink,
        stateful: false,
        key_field: None,
        config: sink_operator_config,
    });
    sinks.push(SinkSpec {
        operator_id: sink_operator_id.clone(),
        output_type: stream.output.output_type.clone(),
        codec: stream.output.codec.clone(),
        config: output_config_payload(&stream.output),
    });
    edges.push(EdgeSpec {
        id: format!("edge-{upstream}-{sink_operator_id}"),
        from: upstream.clone(),
        to: sink_operator_id.clone(),
        partitioned: false,
    });

    // Error output: an additional sink operator routes failures from every
    // relevant processor/window chain. This keeps failures before a window or
    // in an unfused processor chain on the configured side output. Codec and
    // output policies add their own error edges (source→error-sink and
    // sink→error-sink) so decode failures and dead sink writes can reach it.
    if let Some(error_output) = &stream.error_output {
        let error_operator_id = "error-sink".to_string();
        operators.push(OperatorSpec {
            id: error_operator_id.clone(),
            kind: OperatorKind::Sink,
            stateful: false,
            key_field: None,
            // The graph keeps this edge separate from successful data. The
            // markers are internal JobSpec metadata and are not sent to the
            // output builder.
            config: json!({
                "__arkflow_error_sink": true,
                "__arkflow_dlq": {
                    "structured": structured,
                    "max_payload_bytes": dlq_settings.max_payload_bytes,
                    "max_consecutive_errors": dlq_settings.max_consecutive_errors,
                    "sink_retry_max_attempts": dlq_settings.sink_retry_max_attempts,
                    "sink_retry_max_backoff_ms": dlq_settings.sink_retry_max_backoff_ms,
                    "codec_operator": stream
                        .input
                        .codec
                        .as_ref()
                        .filter(|codec| codec.on_error == Some(crate::codec::CodecOnError::Dlq))
                        .map(|codec| {
                            format!(
                                "codec:{}",
                                codec
                                    .name
                                    .as_deref()
                                    .unwrap_or(codec.codec_type.as_str())
                            )
                        }),
                },
            }),
        });
        let error_sources = if error_source_operator_ids.is_empty() {
            vec![upstream.clone()]
        } else {
            error_source_operator_ids
        };
        for error_source in error_sources.iter() {
            edges.push(EdgeSpec {
                id: format!("edge-{error_source}-{error_operator_id}"),
                from: error_source.clone(),
                to: error_operator_id.clone(),
                partitioned: false,
            });
        }
        // The fallback error source above is the source operator itself when
        // the stream has no processors; adding the codec edge then would
        // duplicate the pair and fail Job validation.
        if stream.input.codec.as_ref().and_then(|codec| codec.on_error)
            == Some(crate::codec::CodecOnError::Dlq)
            && !error_source_ids_contain_source(&error_sources)
        {
            edges.push(EdgeSpec {
                id: format!("edge-source-{error_operator_id}"),
                from: source_operator_id.clone(),
                to: error_operator_id.clone(),
                partitioned: false,
            });
        }
        if stream.output.on_error == Some(crate::output::OutputOnError::Dlq) {
            edges.push(EdgeSpec {
                id: format!("edge-sink-{error_operator_id}"),
                from: sink_operator_id.clone(),
                to: error_operator_id.clone(),
                partitioned: false,
            });
        }
        sinks.push(SinkSpec {
            operator_id: error_operator_id,
            output_type: error_output.output_type.clone(),
            codec: error_output.codec.clone(),
            config: output_config_payload(error_output),
        });
    }

    let spec = JobSpec {
        resources: crate::job::JobResourceSpec::default(),
        rescale: false,
        rebalance: None,
        id: job_id,
        version: JobVersion(1),
        max_parallelism: 1,
        parallelism: 1,
        operators,
        edges,
        sources,
        sinks,
        // Legacy streams must opt into a state contract when they contain a
        // window. A stream-level state section is copied into the compiled
        // Job so the same validation rules apply to both configuration forms.
        state: stream.state.clone(),
        checkpoint: None,
        placement: crate::job::PlacementStrategy::Colocated,
        recovery: Default::default(),
    };
    spec.validate()?;
    Ok(spec)
}

/// Compile every stream in an engine config.
pub fn compile_engine_streams(config: &crate::config::EngineConfig) -> Result<Vec<JobSpec>, Error> {
    config
        .streams
        .iter()
        .enumerate()
        .map(|(index, stream)| compile_stream(stream, index))
        .collect()
}

/// Identity shared by the compiler and the validation diagnostic source map.
pub(crate) fn processor_operator_id(position: usize, processor_type: &str) -> String {
    format!("p{position}-{}", sanitize_id(processor_type))
}

fn sanitize_id(raw: &str) -> String {
    raw.chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '-' || character == '_' {
                character
            } else {
                '-'
            }
        })
        .collect()
}

/// The input's full config (type + codec + settings) as the source payload;
/// the registry adapter unwraps it back into an `InputConfig`.
fn input_config_payload(stream: &StreamConfig) -> serde_json::Value {
    let mut payload = stream.input.config.clone().unwrap_or(json!({}));
    if let Some(object) = payload.as_object_mut() {
        if let Some(name) = &stream.input.name {
            object.insert("name".into(), json!(name));
        }
        if let Some(codec) = &stream.input.codec {
            object.insert(
                "__stream_codec".into(),
                serde_json::to_value(codec).unwrap_or_default(),
            );
        }
    }
    payload
}

fn output_config_payload(output: &crate::output::OutputConfig) -> serde_json::Value {
    let mut payload = output.config.clone().unwrap_or(json!({}));
    if let Some(object) = payload.as_object_mut() {
        if let Some(name) = &output.name {
            object.insert("name".into(), json!(name));
        }
        if let Some(codec) = &output.codec {
            object.insert(
                "__stream_codec".into(),
                serde_json::to_value(codec).unwrap_or_default(),
            );
        }
        // Internal marker: the graph builder reads the policy from the
        // operator/sink config; `strip_payload_keys` removes it before the
        // output builder sees the payload. `error_output` never carries a
        // routing policy (compile-time rejection), so this only fires for
        // the main output.
        if let Some(policy) = output.on_error {
            object.insert("__arkflow_on_error".into(), json!(policy));
        }
        if let Some(policy) = output.on_error {
            if policy != crate::output::OutputOnError::Fail {
                let label = format!(
                    "output:{}",
                    output
                        .name
                        .as_deref()
                        .unwrap_or(output.output_type.as_str())
                );
                object.insert("__arkflow_operator_label".into(), json!(label));
            }
        }
    }
    payload
}

fn processor_config_payload(
    processor: &crate::processor::ProcessorConfig,
    structured: bool,
) -> serde_json::Value {
    let mut payload = json!({ "type": processor.processor_type });
    if let Some(config) = &processor.config {
        if let (Some(target), Some(source)) = (payload.as_object_mut(), config.as_object()) {
            for (key, value) in source {
                target.insert(key.clone(), value.clone());
            }
        }
    }
    if let Some(name) = &processor.name {
        if let Some(object) = payload.as_object_mut() {
            object.insert("name".into(), json!(name));
        }
    }
    // Internal markers read by the graph builder; `build_processor` strips
    // them before the plugin builder sees the config. The label is needed
    // only in structured mode, so legacy streams compile identically.
    if let Some(object) = payload.as_object_mut() {
        if let Some(policy) = processor.on_error {
            object.insert("__arkflow_on_error".into(), json!(policy));
        }
        if structured {
            let label = format!(
                "processor:{}",
                processor
                    .name
                    .as_deref()
                    .unwrap_or(processor.processor_type.as_str())
            );
            object.insert("__arkflow_operator_label".into(), json!(label));
        }
    }
    payload
}

/// Whether any operator in the stream explicitly opted into structured
/// dead-letter routing with `on_error: dlq`.
fn structured_dlq_mode(stream: &StreamConfig) -> bool {
    stream
        .pipeline
        .processors
        .iter()
        .any(|processor| processor.on_error == Some(crate::processor::ProcessorOnError::Dlq))
        || stream.input.codec.as_ref().and_then(|codec| codec.on_error)
            == Some(crate::codec::CodecOnError::Dlq)
        || stream.output.on_error == Some(crate::output::OutputOnError::Dlq)
}

/// Whether the resolved error-source list already contains the source
/// operator (the no-processor fallback wires the source itself).
fn error_source_ids_contain_source(error_sources: &[String]) -> bool {
    error_sources.iter().any(|id| id == "source")
}

/// Map a legacy buffer config to a window operator config
/// (processing-time mode to preserve the batching semantics).
fn window_config(
    buffer_type: &str,
    buffer: &crate::buffer::BufferConfig,
) -> Result<serde_json::Value, Error> {
    let config = buffer.config.clone().unwrap_or(json!({}));
    if matches!(buffer_type, "tumbling_window" | "session_window") && config.get("join").is_some() {
        return Err(Error::Config(
            "legacy window buffers with 'join' cannot compile: the unified kernel expresses \
             stream-stream join as a Job DAG join operator with exactly two inbound edges; \
             declare a local Job with a join operator instead of a Stream join buffer"
                .into(),
        ));
    }
    let get_duration_ms = |field: &str| -> Result<i64, Error> {
        let value = config
            .get(field)
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                Error::Config(format!(
                    "buffer '{buffer_type}' requires a '{field}' duration (e.g. \"1s\")"
                ))
            })?;
        parse_duration_ms(value).ok_or_else(|| {
            Error::Config(format!(
                "buffer '{buffer_type}' field '{field}' has an unsupported duration '{value}': use a duration like '500ms', '1s', '2m', '1h', '500us', or a compound '1h30m'"
            ))
        })
    };
    // Legacy buffer field names: tumbling keys on `interval`, session on
    // `gap`. Sliding buffers are row-count based (`window_size` and
    // `slide_size`) and are rejected explicitly by the caller because a
    // time-window operator cannot preserve those cardinality semantics.
    let kind = match buffer_type {
        "tumbling_window" => {
            // Keep the size alias for older configs, but never let it mask a
            // malformed explicit interval or misidentify the missing field.
            let field = if config.get("interval").is_none() && config.get("size").is_some() {
                "size"
            } else {
                "interval"
            };
            json!({"kind": "tumbling", "size_ms": get_duration_ms(field)?})
        }
        "sliding_window" => {
            return Err(Error::Config(
                "legacy sliding_window uses row-count window_size/slide_size and cannot be \
                 represented by the event-time window operator; declare a Job window or use an \
                 explicit processor for row-count batching"
                    .into(),
            ));
        }
        "session_window" => {
            json!({"kind": "session", "gap_ms": get_duration_ms("gap")?})
        }
        _ => unreachable!("caller matched window buffer types"),
    };
    let timestamp_field = config
        .get("time_field")
        .or_else(|| config.get("timestamp_field"))
        .and_then(serde_json::Value::as_str)
        .unwrap_or("__meta_timestamp")
        .to_string();
    let key_field = config
        .get("key_field")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("__arkflow_window_all")
        .to_string();
    let value_fields = config
        .get("aggregate_fields")
        .or_else(|| config.get("value_fields"))
        .and_then(serde_json::Value::as_array)
        .map(|fields| {
            fields
                .iter()
                .filter_map(|field| field.as_str().map(str::to_owned))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut window = kind;
    if let Some(object) = window.as_object_mut() {
        let trigger_interval_ms = object
            .get("size_ms")
            .or_else(|| object.get("gap_ms"))
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(5_000);
        object.insert("type".into(), json!("window"));
        object.insert("timestamp_field".into(), json!(timestamp_field));
        object.insert("key_field".into(), json!(key_field));
        object.insert("value_fields".into(), json!(value_fields));
        object.insert("trigger".into(), json!("processing_time"));
        object.insert(
            "trigger_interval_ms".into(),
            json!(trigger_interval_ms.max(1)),
        );
        if matches!(buffer_type, "tumbling_window" | "session_window") {
            object.insert("legacy_payload".into(), json!(true));
        }
    }
    Ok(window)
}

/// Parse a human duration string to milliseconds. Accepts the legacy
/// `humantime` grammar the retired Stream runtime used — compound forms such
/// as `1h30m` and sub-millisecond units such as `500us`/`100ns` — in addition
/// to the plain `500ms`/`1s`/`2m`/`1h` forms, so migrated configs keep
/// compiling with identical values.
fn parse_duration_ms(raw: &str) -> Option<i64> {
    let raw = raw.trim();
    if let Ok(duration) = humantime::parse_duration(raw) {
        // Sub-millisecond durations truncate toward zero, matching the
        // legacy runtime's millisecond resolution.
        let millis = i64::try_from(duration.as_millis()).ok()?;
        return Some(millis);
    }
    let (value, unit) =
        raw.split_at(raw.find(|c: char| !c.is_ascii_digit() && c != '.' && c != '-')?);
    let value: f64 = value.parse().ok()?;
    let multiplier = match unit.trim() {
        "ms" => 1.0,
        "s" | "sec" | "secs" | "second" | "seconds" => 1_000.0,
        "m" | "min" | "mins" | "minute" | "minutes" => 60_000.0,
        "h" | "hour" | "hours" => 3_600_000.0,
        _ => return None,
    };
    let millis = value * multiplier;
    // The humantime branch rejects overflow; the float fallback must use the
    // same rule instead of saturating to i64::MAX (a 1e30s window became a
    // gigantic but valid-looking duration).
    if !millis.is_finite() || millis < i64::MIN as f64 || millis > i64::MAX as f64 {
        return None;
    }
    Some(millis as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_stream() -> StreamConfig {
        StreamConfig {
            dlq: None,
            id: Some("orders".into()),
            input: crate::input::InputConfig {
                input_type: "generate".into(),
                name: None,
                codec: None,
                config: Some(json!({"interval": "1s"})),
            },
            pipeline: crate::pipeline::PipelineConfig {
                thread_num: 1,
                processors: vec![crate::processor::ProcessorConfig {
                    on_error: None,
                    processor_type: "sql".into(),
                    name: None,
                    config: Some(json!({"query": "SELECT 1"})),
                }],
            },
            output: crate::output::OutputConfig {
                on_error: None,
                output_type: "stdout".into(),
                name: None,
                codec: None,
                config: None,
            },
            error_output: None,
            buffer: None,
            durability: None,
            state: None,
            temporary: None,
        }
    }

    #[test]
    fn compiles_linear_pipeline_deterministically() {
        let stream = minimal_stream();
        let first = compile_stream(&stream, 0).unwrap();
        let second = compile_stream(&stream, 0).unwrap();
        assert_eq!(first, second);
        // source → p0-sql → sink
        assert_eq!(first.operators.len(), 3);
        assert_eq!(first.edges.len(), 2);
        assert_eq!(first.sources[0].input_type, "generate");
        assert_eq!(first.sinks[0].output_type, "stdout");
        assert!(first.operators.iter().any(|op| op.id == "p0-sql"));
        // Processor config preserved verbatim.
        let sql = first.operators.iter().find(|op| op.id == "p0-sql").unwrap();
        assert_eq!(sql.config.get("type").unwrap(), "sql");
        assert_eq!(sql.config.get("query").unwrap(), "SELECT 1");
    }

    #[test]
    fn tumbling_buffer_becomes_processing_time_window_operator() {
        let mut stream = minimal_stream();
        stream.buffer = Some(crate::buffer::BufferConfig {
            buffer_type: "tumbling_window".into(),
            name: None,
            config: Some(json!({"size": "1m"})),
        });
        stream.state = Some(crate::job::StateSpec {
            backend: "embedded_kv".into(),
            durability: crate::job::StateDurability::Ephemeral,
            root: None,
            namespace: None,
            ttl_ms: None,
            format_version: 1,
            max_pending_transactions: None,
            max_staged_bytes: None,
            max_bytes: None,
        });
        let spec = compile_stream(&stream, 0).unwrap();
        let window = spec
            .operators
            .iter()
            .find(|op| op.kind == OperatorKind::Window)
            .expect("window operator expected");
        assert!(window.stateful);
        assert_eq!(window.config.get("trigger").unwrap(), "processing_time");
        assert_eq!(window.config.get("size_ms").unwrap(), 60_000);
    }

    #[test]
    fn join_buffer_rejected_with_honest_message() {
        let mut stream = minimal_stream();
        stream.buffer = Some(crate::buffer::BufferConfig {
            buffer_type: "join".into(),
            name: None,
            config: Some(json!({})),
        });
        let error = compile_stream(&stream, 0).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("Job DAG join operator"), "{message}");
        assert!(message.contains("two inbound edges"), "{message}");
    }

    #[test]
    fn legacy_window_join_field_rejected_with_same_guidance() {
        let mut stream = minimal_stream();
        stream.buffer = Some(crate::buffer::BufferConfig {
            buffer_type: "tumbling_window".into(),
            name: None,
            config: Some(json!({"size": "1s", "join": {}})),
        });
        let error = compile_stream(&stream, 0).unwrap_err();
        let message = error.to_string();
        assert!(message.contains("Job DAG join operator"), "{message}");
    }

    #[test]
    fn memory_buffer_is_noop() {
        let mut stream = minimal_stream();
        stream.buffer = Some(crate::buffer::BufferConfig {
            buffer_type: "memory".into(),
            name: None,
            config: Some(json!({"capacity": 128})),
        });
        let spec = compile_stream(&stream, 0).unwrap();
        assert!(!spec
            .operators
            .iter()
            .any(|op| op.kind == OperatorKind::Window));
    }

    #[test]
    fn error_output_compiles_to_extra_sink() {
        let mut stream = minimal_stream();
        stream.error_output = Some(crate::output::OutputConfig {
            on_error: None,
            output_type: "kafka".into(),
            name: None,
            codec: None,
            config: Some(json!({"topic": "dead-letter"})),
        });
        let spec = compile_stream(&stream, 0).unwrap();
        assert_eq!(spec.sinks.len(), 2);
        assert_eq!(spec.sinks[1].output_type, "kafka");
    }

    fn stream_with_dlq_surface() -> crate::stream::StreamConfig {
        let mut stream = minimal_stream();
        stream.error_output = Some(crate::output::OutputConfig {
            on_error: None,
            output_type: "stdout".into(),
            name: None,
            codec: None,
            config: None,
        });
        stream
    }

    #[test]
    fn dlq_block_without_error_output_is_rejected() {
        let mut stream = minimal_stream();
        stream.dlq = Some(crate::stream::DlqConfig::default());
        let error = compile_stream(&stream, 0).unwrap_err().to_string();
        assert!(error.contains("dlq block"), "{error}");
        assert!(error.contains("error_output"), "{error}");
    }

    #[test]
    fn policy_on_error_output_is_rejected() {
        let mut stream = minimal_stream();
        stream.error_output = Some(crate::output::OutputConfig {
            on_error: Some(crate::output::OutputOnError::Dlq),
            output_type: "stdout".into(),
            name: None,
            codec: None,
            config: None,
        });
        let error = compile_stream(&stream, 0).unwrap_err().to_string();
        assert!(error.contains("error_output only supports"), "{error}");
    }

    #[test]
    fn policy_on_an_output_side_codec_is_rejected() {
        let mut stream = minimal_stream();
        stream.output.codec = Some(crate::codec::CodecConfig {
            codec_type: "json".into(),
            name: None,
            config: None,
            on_error: Some(crate::codec::CodecOnError::Dlq),
        });
        let error = compile_stream(&stream, 0).unwrap_err().to_string();
        assert!(error.contains("output.codec"), "{error}");
    }

    #[test]
    fn policy_on_the_error_output_codec_is_rejected() {
        let mut stream = stream_with_dlq_surface();
        stream.error_output.as_mut().unwrap().codec = Some(crate::codec::CodecConfig {
            codec_type: "json".into(),
            name: None,
            config: None,
            on_error: Some(crate::codec::CodecOnError::Drop),
        });
        let error = compile_stream(&stream, 0).unwrap_err().to_string();
        assert!(error.contains("error_output.codec"), "{error}");
    }

    #[test]
    fn dlq_zero_values_are_rejected_by_compilation() {
        let mut stream = stream_with_dlq_surface();
        stream.dlq = Some(crate::stream::DlqConfig {
            max_payload_bytes: 0,
            ..crate::stream::DlqConfig::default()
        });
        let error = compile_stream(&stream, 0).unwrap_err().to_string();
        assert!(error.contains("max_payload_bytes"), "{error}");

        let mut stream = stream_with_dlq_surface();
        stream.dlq = Some(crate::stream::DlqConfig {
            max_consecutive_errors: Some(0),
            ..crate::stream::DlqConfig::default()
        });
        let error = compile_stream(&stream, 0).unwrap_err().to_string();
        assert!(error.contains("max_consecutive_errors"), "{error}");
    }

    #[test]
    fn codec_dlq_adds_source_error_edge() {
        let mut stream = stream_with_dlq_surface();
        stream.input.codec = Some(crate::codec::CodecConfig {
            codec_type: "json".into(),
            name: None,
            config: None,
            on_error: Some(crate::codec::CodecOnError::Dlq),
        });
        let spec = compile_stream(&stream, 0).unwrap();
        assert!(
            spec.edges
                .iter()
                .any(|edge| edge.from == "source" && edge.to == "error-sink"),
            "codec dlq must add a source→error-sink edge; edges: {:?}",
            spec.edges
        );
        // Reported to placement as an error side edge.
        assert!(spec.side_edges().iter().any(|edge| edge.from == "source"
            && edge.to == "error-sink"
            && edge.kind == crate::job::SideEdgeKind::Error));
        // The codec policy rides the SourceSpec codec verbatim.
        assert_eq!(
            spec.sources[0].codec.as_ref().unwrap().on_error,
            Some(crate::codec::CodecOnError::Dlq)
        );
    }

    #[test]
    fn output_dlq_adds_sink_error_edge_and_validates() {
        let mut stream = stream_with_dlq_surface();
        stream.output.on_error = Some(crate::output::OutputOnError::Dlq);
        let spec = compile_stream(&stream, 0).unwrap();
        assert!(
            spec.edges
                .iter()
                .any(|edge| edge.from == "sink" && edge.to == "error-sink"),
            "output dlq must add a sink→error-sink edge"
        );
        spec.validate().unwrap();
        assert!(spec.side_edges().iter().any(|edge| edge.from == "sink"
            && edge.to == "error-sink"
            && edge.kind == crate::job::SideEdgeKind::Error));
    }

    #[test]
    fn no_policy_adds_no_extra_edges() {
        let mut stream = stream_with_dlq_surface();
        stream
            .pipeline
            .processors
            .push(crate::processor::ProcessorConfig {
                on_error: None,
                processor_type: "json_to_arrow".into(),
                name: None,
                config: None,
            });
        let spec = compile_stream(&stream, 0).unwrap();
        // Only ordinary processor error edges reach the error sink: no
        // source→error-sink edge without a codec policy, no sink→error-sink
        // edge without an output policy.
        assert!(
            !spec
                .edges
                .iter()
                .any(|edge| edge.to == "error-sink"
                    && (edge.from == "source" || edge.from == "sink")),
            "unexpected extra error edges: {:?}",
            spec.edges
        );
        // One error edge per processor (both processors here).
        let error_edges = spec
            .edges
            .iter()
            .filter(|edge| edge.to == "error-sink")
            .count();
        assert_eq!(error_edges, 2);
    }

    #[test]
    fn structured_flag_follows_dlq_policies() {
        let mut stream = stream_with_dlq_surface();
        let spec = compile_stream(&stream, 0).unwrap();
        let error_operator = spec
            .operators
            .iter()
            .find(|operator| operator.id == "error-sink")
            .unwrap();
        let dlq = error_operator.config.get("__arkflow_dlq").unwrap();
        assert_eq!(
            dlq.get("structured").unwrap(),
            &serde_json::Value::Bool(false)
        );
        assert_eq!(
            dlq.get("max_payload_bytes").unwrap(),
            &serde_json::json!(65_536)
        );
        assert_eq!(
            dlq.get("max_consecutive_errors").unwrap(),
            &serde_json::Value::Null
        );

        // One explicit policy anywhere flips the flag.
        stream
            .pipeline
            .processors
            .push(crate::processor::ProcessorConfig {
                on_error: Some(crate::processor::ProcessorOnError::Dlq),
                processor_type: "json_to_arrow".into(),
                name: None,
                config: None,
            });
        let spec = compile_stream(&stream, 0).unwrap();
        let error_operator = spec
            .operators
            .iter()
            .find(|operator| operator.id == "error-sink")
            .unwrap();
        assert_eq!(
            error_operator
                .config
                .get("__arkflow_dlq")
                .unwrap()
                .get("structured")
                .unwrap(),
            &serde_json::Value::Bool(true)
        );
    }

    #[test]
    fn processor_policy_rides_operator_config_and_not_the_plugin_payload() {
        let mut stream = stream_with_dlq_surface();
        stream
            .pipeline
            .processors
            .push(crate::processor::ProcessorConfig {
                on_error: Some(crate::processor::ProcessorOnError::Drop),
                processor_type: "json_to_arrow".into(),
                name: None,
                config: Some(json!({"field": "value"})),
            });
        let spec = compile_stream(&stream, 0).unwrap();
        let operator = spec
            .operators
            .iter()
            .find(|operator| operator.id.starts_with("p1-"))
            .expect("second processor operator");
        assert_eq!(
            operator.config.get("__arkflow_on_error").unwrap(),
            &json!("drop")
        );

        // The adapter strips the marker before the plugin builder sees it.
        let stripped = crate::executor::stream_adapter_strip_test_hook(&operator.config);
        assert!(stripped.get("__arkflow_on_error").is_none());
        assert_eq!(stripped.get("field").unwrap(), &json!("value"));
    }

    #[test]
    fn output_policy_rides_sink_config_and_is_stripped_for_the_builder() {
        let mut stream = stream_with_dlq_surface();
        stream.output.on_error = Some(crate::output::OutputOnError::Drop);
        let spec = compile_stream(&stream, 0).unwrap();
        let sink = spec
            .sinks
            .iter()
            .find(|sink| sink.operator_id == "sink")
            .unwrap();
        assert_eq!(
            sink.config.get("__arkflow_on_error").unwrap(),
            &json!("drop")
        );
        let stripped = crate::executor::stream_adapter_strip_payload_test_hook(&sink.config);
        assert!(stripped.get("__arkflow_on_error").is_none());
    }

    #[test]
    fn legacy_compile_identity() {
        // A config that uses none of the structured-DLQ keys. Its compiled
        // JobSpec is pinned exactly: adopting the policy surface must never
        // change what a legacy stream compiles to.
        let config_json = r#"{
            "id": "legacy-orders",
            "input": {"type": "generate", "config": {"interval": "1s"}},
            "pipeline": {"thread_num": 1, "processors": [
                {"type": "sql", "query": "SELECT 1"}
            ]},
            "output": {"type": "stdout"}
        }"#;
        let stream: StreamConfig = serde_json::from_str(config_json).unwrap();
        assert!(stream.dlq.is_none());
        assert!(stream
            .pipeline
            .processors
            .iter()
            .all(|p| p.on_error.is_none()));
        let spec = compile_stream(&stream, 0).unwrap();
        let compiled = serde_json::to_value(&spec).unwrap();
        let golden: serde_json::Value =
            serde_json::from_str(GOLDEN_LEGACY_COMPILED_STREAM).unwrap();
        assert_eq!(compiled, golden, "legacy stream compilation drifted");
    }

    /// Pinned compiled JobSpec of the legacy config above. The value is
    /// object-key-order independent (serde_json::Value equality).
    const GOLDEN_LEGACY_COMPILED_STREAM: &str = r#"{
  "id": "legacy-orders",
  "version": 1,
  "max_parallelism": 1,
  "parallelism": 1,
  "operators": [
    {
      "id": "source",
      "kind": "source",
      "stateful": false,
      "key_field": null,
      "config": {
        "__arkflow_processor_parallelism": 1
      }
    },
    {
      "id": "p0-sql",
      "kind": "map",
      "stateful": false,
      "key_field": null,
      "config": {
        "query": "SELECT 1",
        "type": "sql"
      }
    },
    {
      "id": "sink",
      "kind": "sink",
      "stateful": false,
      "key_field": null,
      "config": {}
    }
  ],
  "edges": [
    {
      "id": "edge-source-p0-sql",
      "from": "source",
      "to": "p0-sql",
      "partitioned": false
    },
    {
      "id": "edge-p0-sql-sink",
      "from": "p0-sql",
      "to": "sink",
      "partitioned": false
    }
  ],
  "sources": [
    {
      "operator_id": "source",
      "input_type": "generate",
      "config": {
        "config": {
          "interval": "1s"
        }
      },
      "codec": null,
      "time": {
        "mode": "processing_time",
        "timestamp_field": null,
        "watermark": null,
        "allowed_lateness_ms": 0,
        "late_event_policy": "drop",
        "late_event_route": null
      }
    }
  ],
  "sinks": [
    {
      "operator_id": "sink",
      "output_type": "stdout",
      "codec": null,
      "config": {}
    }
  ],
  "state": null,
  "checkpoint": null,
  "recovery": "latest_checkpoint",
  "rescale": false,
  "placement": "colocated",
  "rebalance": null,
  "resources": {}
}"#;

    #[test]
    fn stream_ids_sanitize_into_valid_job_ids() {
        // Invalid characters map to '-', keeping the compiled Job id valid.
        let mut stream = minimal_stream();
        stream.id = Some("my stream!".into());
        let spec = compile_stream(&stream, 0).unwrap();
        assert_eq!(spec.id.as_str(), "my-stream-");
        // An empty id falls back to the deterministic index id (same rule as
        // effective_id), so it still compiles.
        stream.id = Some("".into());
        let spec = compile_stream(&stream, 3).unwrap();
        assert_eq!(spec.id.as_str(), "stream-3");
    }

    #[test]
    fn parses_duration_units() {
        assert_eq!(parse_duration_ms("500ms"), Some(500));
        assert_eq!(parse_duration_ms("1s"), Some(1_000));
        assert_eq!(parse_duration_ms("2m"), Some(120_000));
        assert_eq!(parse_duration_ms("1h"), Some(3_600_000));
        // The legacy `humantime` grammar keeps migrated configs compiling.
        assert_eq!(parse_duration_ms("500us"), Some(0));
        assert_eq!(parse_duration_ms("1500us"), Some(1));
        assert_eq!(parse_duration_ms("1h30m"), Some(5_400_000));
        assert_eq!(parse_duration_ms("1m30s"), Some(90_000));
        assert_eq!(parse_duration_ms("bogus"), None);
    }
}

#[cfg(test)]
mod window_mapping_tests {
    use super::*;

    fn window_stream(buffer_type: &str, buffer_config: serde_json::Value) -> JobSpec {
        let stream = StreamConfig {
            dlq: None,
            id: Some("w".into()),
            input: crate::input::InputConfig {
                input_type: "generate".into(),
                name: None,
                codec: None,
                config: Some(json!({"count": 1})),
            },
            pipeline: crate::pipeline::PipelineConfig {
                thread_num: 1,
                processors: vec![],
            },
            output: crate::output::OutputConfig {
                on_error: None,
                output_type: "drop".into(),
                name: None,
                codec: None,
                config: None,
            },
            error_output: None,
            buffer: Some(crate::buffer::BufferConfig {
                buffer_type: buffer_type.into(),
                name: None,
                config: Some(buffer_config),
            }),
            durability: None,
            state: Some(crate::job::StateSpec {
                backend: "embedded_kv".into(),
                durability: crate::job::StateDurability::Ephemeral,
                root: None,
                namespace: None,
                ttl_ms: None,
                format_version: 1,
                max_pending_transactions: None,
                max_staged_bytes: None,
                max_bytes: None,
            }),
            temporary: None,
        };
        compile_stream(&stream, 0).unwrap()
    }

    fn tumbling_config(config: serde_json::Value) -> Result<serde_json::Value, Error> {
        let buffer = crate::buffer::BufferConfig {
            buffer_type: "tumbling_window".into(),
            name: None,
            config: Some(config),
        };
        window_config(&buffer.buffer_type, &buffer)
    }

    #[test]
    fn tumbling_interval_reports_the_configured_field() {
        let message = tumbling_config(json!({"interval": "typo"}))
            .unwrap_err()
            .to_string();
        assert!(
            message.contains("'interval'") && message.contains("'typo'"),
            "{message}"
        );
    }

    #[test]
    fn tumbling_invalid_interval_is_not_masked_by_size() {
        let message = tumbling_config(json!({"interval": "typo", "size": "30s"}))
            .unwrap_err()
            .to_string();
        assert!(
            message.contains("'interval'") && message.contains("'typo'"),
            "{message}"
        );
    }

    #[test]
    fn tumbling_duration_alias_preserves_valid_inputs() {
        for (config, expected) in [
            (json!({"size": "30s"}), 30_000),
            (json!({"interval": "1s", "size": "30s"}), 1_000),
        ] {
            assert_eq!(tumbling_config(config).unwrap()["size_ms"], expected);
        }
    }

    #[test]
    fn tumbling_uses_legacy_interval_field() {
        let spec = window_stream("tumbling_window", json!({"interval": "1m"}));
        let window = spec
            .operators
            .iter()
            .find(|op| op.kind == OperatorKind::Window)
            .unwrap();
        assert_eq!(window.config.get("kind").unwrap(), "tumbling");
        assert_eq!(window.config.get("size_ms").unwrap(), 60_000);
    }

    #[test]
    fn sliding_row_count_configuration_is_rejected_explicitly() {
        let error = compile_stream(
            &StreamConfig {
                dlq: None,
                id: Some("w".into()),
                input: crate::input::InputConfig {
                    input_type: "generate".into(),
                    name: None,
                    codec: None,
                    config: Some(json!({"count": 1})),
                },
                pipeline: crate::pipeline::PipelineConfig {
                    thread_num: 1,
                    processors: vec![],
                },
                output: crate::output::OutputConfig {
                    on_error: None,
                    output_type: "drop".into(),
                    name: None,
                    codec: None,
                    config: None,
                },
                error_output: None,
                buffer: Some(crate::buffer::BufferConfig {
                    buffer_type: "sliding_window".into(),
                    name: None,
                    config: Some(json!({"interval": "30s", "slide_size": 5})),
                }),
                durability: None,
                state: None,
                temporary: None,
            },
            0,
        )
        .unwrap_err();
        let message = error.to_string();
        assert!(message.contains("row-count"), "{message}");
        assert!(message.contains("Job"), "{message}");
    }

    #[test]
    fn sliding_config_with_row_count_is_not_reinterpreted_as_time() {
        let error = compile_stream(
            &StreamConfig {
                dlq: None,
                id: Some("w".into()),
                input: crate::input::InputConfig {
                    input_type: "generate".into(),
                    name: None,
                    codec: None,
                    config: Some(json!({"count": 1})),
                },
                pipeline: crate::pipeline::PipelineConfig {
                    thread_num: 1,
                    processors: vec![],
                },
                output: crate::output::OutputConfig {
                    on_error: None,
                    output_type: "drop".into(),
                    name: None,
                    codec: None,
                    config: None,
                },
                error_output: None,
                buffer: Some(crate::buffer::BufferConfig {
                    buffer_type: "sliding_window".into(),
                    name: None,
                    config: Some(json!({
                        "window_size": 100,
                        "interval": "5s",
                        "slide_size": 10
                    })),
                }),
                durability: None,
                state: None,
                temporary: None,
            },
            0,
        )
        .unwrap_err();
        assert!(error.to_string().contains("row-count"));
    }

    #[test]
    fn session_maps_gap() {
        let spec = window_stream("session_window", json!({"gap": "2s"}));
        let window = spec
            .operators
            .iter()
            .find(|op| op.kind == OperatorKind::Window)
            .unwrap();
        assert_eq!(window.config.get("kind").unwrap(), "session");
        assert_eq!(window.config.get("gap_ms").unwrap(), 2_000);
    }
}
