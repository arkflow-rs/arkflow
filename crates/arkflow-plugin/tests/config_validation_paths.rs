//! Field locations from the control plane's real configuration-validation entry:
//! two processors share a type, so selecting the first matching type is wrong.
use arkflow_core::configuration::{
    parse_and_validate, ConfigCandidate, ConfigFormat, ConfigValidationReport,
};

fn stream(processors: serde_json::Value, input: &str) -> serde_json::Value {
    serde_json::json!({
            "input": {"type": input, "context": "{}", "count": 1, "interval": "1ms"},
            "pipeline": {"thread_num": 1, "processors": processors},
            "output": {"type": "drop"}
    })
}

fn candidate(processors: serde_json::Value, input: &str) -> ConfigValidationReport {
    validate(serde_json::json!({"streams": [stream(processors, input)]}))
}

fn validate(content: serde_json::Value) -> ConfigValidationReport {
    parse_and_validate(&ConfigCandidate {
        format: ConfigFormat::Json,
        content: content.to_string(),
        content_verbatim: None,
    })
    .expect("syntactically valid candidate")
}

#[test]
fn report_only_the_failing_processor_and_its_demonstrably_missing_keys() {
    arkflow_plugin::input::generate::init().unwrap();
    arkflow_plugin::output::drop::init().unwrap();
    arkflow_plugin::processor::sql::init().unwrap();
    arkflow_plugin::processor::batch::init().unwrap();

    use serde_json::json;
    let sql = json!({"type":"sql", "query":"SELECT * FROM flow"});
    let absent = json!({"type":"sql"});
    for (index, processors) in [(1, json!([sql, absent])), (0, json!([absent, sql]))] {
        let report = candidate(processors, "generate");
        let path = format!("streams[0].pipeline.processors[{index}]");
        assert!(!report.valid);
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert_eq!(report.errors[0].path, format!("{path}.query"));
        assert!(report.errors[0].message.contains("missing field `query`"));
    }
    // The compiled operator ID is local to a stream. Repeating the same
    // processor IDs in another stream must not misattribute the error.
    let across = validate(json!({"streams":[
        stream(json!([sql, sql]), "generate"), stream(json!([sql, absent]), "generate")
    ]}));
    assert!(!across.valid);
    assert_eq!(across.errors.len(), 1);
    assert_eq!(
        across.errors[0].path,
        "streams[1].pipeline.processors[1].query"
    );
    let valid = candidate(json!([sql, sql]), "generate");
    assert!(valid.valid && valid.errors.is_empty());

    let mistyped = candidate(json!([sql, {"type":"sql", "query":false}]), "generate");
    assert!(!mistyped.valid);
    assert_eq!(mistyped.errors.len(), 1);
    assert_eq!(mistyped.errors[0].path, "streams[0].pipeline.processors[1]");

    let both = candidate(
        json!([sql, {"type":"sql", "temporary_list":false}]),
        "generate",
    );
    assert!(!both.valid);
    assert_eq!(both.errors.len(), 2, "{:?}", both.errors);
    assert_eq!(
        both.errors[0].path,
        "streams[0].pipeline.processors[1].query"
    );
    assert_eq!(both.errors[0].message, "missing field `query`");
    assert_eq!(both.errors[1].path, "streams[0].pipeline.processors[1]");
    assert!(both.errors[1].message.contains("invalid type"));

    // Neither a scalar nor an empty array can contain a missing child key.
    for processor in [
        json!({"type":"sql", "table_name":"events"}),
        json!({"type":"sql", "temporary_list":[]}),
    ] {
        let report = candidate(json!([processor]), "generate");
        assert!(!report.valid);
        assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
        assert_eq!(
            report.errors[0].path,
            "streams[0].pipeline.processors[0].query"
        );
        assert_eq!(report.errors[0].message, "missing field `query`");
    }

    // A nested missing-field error is not a diagnosis of the missing query.
    let nested = candidate(json!([{"type":"sql", "temporary_list":[{}]}]), "generate");
    assert_eq!(nested.errors.len(), 2, "{:?}", nested.errors);
    assert_eq!(nested.errors[0].message, "missing field `query`");
    assert_eq!(nested.errors[1].path, "streams[0].pipeline.processors[0]");
    assert!(nested.errors[1].message.contains("missing field `name`"));

    // With no supplied values, serde's missing-field error is already
    // represented at its exact field. Report each required key just once.
    let multi = candidate(json!([{"type":"batch"}]), "generate");
    assert!(!multi.valid);
    assert_eq!(
        multi
            .errors
            .iter()
            .map(|e| (e.path.as_str(), e.message.as_str()))
            .collect::<Vec<_>>(),
        [
            (
                "streams[0].pipeline.processors[0].count",
                "missing field `count`"
            ),
            (
                "streams[0].pipeline.processors[0].timeout_ms",
                "missing field `timeout_ms`"
            ),
        ]
    );

    // If the failing source or an unregistered processor has no mapping
    // supported by this slice, keep the existing stream-level diagnostic.
    for report in [
        candidate(json!([sql]), "not_a_registered_input"),
        candidate(
            json!([sql, {"type":"not_a_registered_processor"}]),
            "generate",
        ),
    ] {
        assert!(!report.valid);
        assert_eq!(report.errors.len(), 1);
        assert_eq!(report.errors[0].path, "streams[0]");
    }
}
