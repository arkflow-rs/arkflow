//! Missing-feature hints for the compile-time gated component families.
//!
//! Minimal builds (`--no-default-features --features engine-minimal`, plus
//! any family feature combination) simply do not register the gated
//! component types, so a config referencing them would fail with an ordinary
//! "Unknown <kind> type" error. This table — compiled unconditionally, one
//! row per gated type name (design D4 of `add-cargo-feature-gating`) — is
//! registered into the core feature-hint registry at `initialize()` time so
//! the error names the exact cargo feature to enable, e.g.
//! `Unknown input type: kafka (requires the 'connectors-kafka' feature)`.

use arkflow_core::component::feature_hints::register_feature_hint;
use arkflow_core::Error;

/// Every cargo feature on this crate that gates a component family, in the
/// order of `[features].default`. The tests below pin the hint table to
/// these names so a renamed or removed feature cannot strand a stale hint.
#[cfg(test)]
pub(crate) const FAMILY_FEATURES: &[&str] = &[
    "connectors-sql",
    "connectors-kafka",
    "connectors-python",
    "connectors-mongodb",
    "connectors-pulsar",
    "connectors-hdfs",
    "connectors-mqtt",
    "connectors-nats",
    "connectors-amqp09",
    "connectors-iceberg",
    "connectors-redis",
    "connectors-websocket",
    "connectors-modbus",
    "ai-vector",
    "processors-vrl",
    "codecs-protobuf",
];

/// (component type name, hint appended to the unknown-type error). Kinds
/// sharing a type name (`kafka` input and output) share one row — the
/// feature family is the same.
const HINTS: &[(&str, &str)] = &[
    ("sql", "requires the 'connectors-sql' feature"),
    ("kafka", "requires the 'connectors-kafka' feature"),
    ("python", "requires the 'connectors-python' feature"),
    ("mongodb", "requires the 'connectors-mongodb' feature"),
    ("pulsar", "requires the 'connectors-pulsar' feature"),
    ("mqtt", "requires the 'connectors-mqtt' feature"),
    ("nats", "requires the 'connectors-nats' feature"),
    ("amqp09", "requires the 'connectors-amqp09' feature"),
    ("iceberg", "requires the 'connectors-iceberg' feature"),
    ("redis", "requires the 'connectors-redis' feature"),
    ("websocket", "requires the 'connectors-websocket' feature"),
    ("modbus", "requires the 'connectors-modbus' feature"),
    ("qdrant", "requires the 'ai-vector' feature"),
    ("milvus", "requires the 'ai-vector' feature"),
    ("pgvector", "requires the 'ai-vector' feature"),
    ("embedding", "requires the 'ai-vector' feature"),
    ("llm", "requires the 'ai-vector' feature"),
    ("text_chunk", "requires the 'ai-vector' feature"),
    ("vector_search", "requires the 'ai-vector' feature"),
    ("milvus_search", "requires the 'ai-vector' feature"),
    ("pgvector_search", "requires the 'ai-vector' feature"),
    ("vrl", "requires the 'processors-vrl' feature"),
    ("protobuf", "requires the 'codecs-protobuf' feature"),
    ("schema_registry", "requires the 'codecs-protobuf' feature"),
    (
        "arrow_to_protobuf",
        "requires the 'codecs-protobuf' feature",
    ),
    (
        "protobuf_to_arrow",
        "requires the 'codecs-protobuf' feature",
    ),
];

/// Register one hint per gated type name. Called from `initialize()` ahead
/// of the kind registrations; re-running is a no-op (same name, same hint).
pub(crate) fn register() -> Result<(), Error> {
    for (type_name, hint) in HINTS {
        register_feature_hint(type_name, hint)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The real run-time contract (spec: missing-feature hint): in a build
    /// without the kafka family, building an input of type `kafka` fails
    /// with an error naming the `connectors-kafka` feature. Only compiled
    /// without the family — a default build registers kafka and the lookup
    /// succeeds.
    #[cfg(not(feature = "connectors-kafka"))]
    #[test]
    fn unknown_gated_type_error_names_the_feature() {
        crate::initialize().expect("plugin initialize");
        let config: arkflow_core::input::InputConfig =
            serde_json::from_str(r#"{"type":"kafka","name":"probe","config":{}}"#)
                .expect("input config parses");
        let resource = arkflow_core::Resource {
            temporary: std::collections::HashMap::new(),
            input_names: std::cell::RefCell::new(Vec::new()),
        };
        let error = match config.build(&resource) {
            Err(error) => error,
            Ok(_) => panic!("kafka input must be absent without connectors-kafka"),
        };
        let message = format!("{error}");
        assert!(
            message.contains("connectors-kafka"),
            "unknown-type error must name the missing feature, got: {message}"
        );
    }

    #[cfg(not(any(feature = "ai-vector", feature = "ai-vector-rustls")))]
    #[test]
    fn text_chunk_absent_and_hinted_without_ai_vector_feature() {
        crate::initialize().expect("plugin initialize");
        assert!(
            !arkflow_core::processor::registered_names().contains(&"text_chunk".to_string()),
            "text_chunk must not be registered without ai-vector"
        );
        let config: arkflow_core::processor::ProcessorConfig =
            serde_json::from_str(r#"{"type":"text_chunk","config":{"field":"text"}}"#)
                .expect("processor config parses");
        let resource = arkflow_core::Resource {
            temporary: std::collections::HashMap::new(),
            input_names: std::cell::RefCell::new(Vec::new()),
        };
        let error = match config.build(&resource) {
            Err(error) => error,
            Ok(_) => panic!("text_chunk must be absent without ai-vector"),
        };
        let message = format!("{error}");
        assert!(
            message.contains("ai-vector"),
            "unknown-type error must name the missing feature, got: {message}"
        );
    }

    /// Every hint must point at a feature that actually exists in this
    /// crate's manifest, so renaming a feature cannot strand the hint table.
    #[test]
    fn hints_reference_real_family_features() {
        let manifest = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml"))
            .expect("read arkflow-plugin Cargo.toml");
        for (_, hint) in HINTS {
            let feature = hint_feature_name(hint);
            assert!(
                FAMILY_FEATURES.contains(&feature),
                "hint {hint:?} names a feature outside FAMILY_FEATURES: {feature:?}"
            );
            assert!(
                manifest.contains(&format!("{feature} = ")),
                "feature {feature:?} not declared in arkflow-plugin/Cargo.toml [features]"
            );
        }
    }

    /// Ungated component type names must not carry hints — their
    /// unknown-type error stays plain (spec: ungated unknown types).
    #[test]
    fn ungated_names_have_no_hint() {
        for ungated in ["http", "file", "generate", "memory", "lookup", "json"] {
            assert!(
                !HINTS.iter().any(|(name, _)| *name == ungated),
                "{ungated} is ungated and must not have a feature hint"
            );
        }
    }

    fn hint_feature_name(hint: &str) -> &str {
        hint.split('\'')
            .nth(1)
            .expect("hint quotes its feature name")
    }
}
