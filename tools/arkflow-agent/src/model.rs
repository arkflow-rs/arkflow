//! The response types deliberately omit raw configuration, node addresses, and plan bodies.
use crate::{bad_response, Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

macro_rules! record {
    ($name:ident { $($required:ident : $rt:ty),* ; $($optional:ident : $ot:ty),* }) => {
        #[derive(Debug, Deserialize, Serialize)]
        pub struct $name {
            $(pub $required: $rt,)*
            $(#[serde(skip_serializing_if = "Option::is_none")] pub $optional: Option<$ot>,)*
        }
    }
}
record!(Fleet { state:String ; version:String, uptime_seconds:u64, streams_total:u64, streams_running:u64, streams_failed:u64, approval_required:bool });
record!(Node { id:String ; version:String, state:String, streams_total:u64, streams_running:u64, streams_failed:u64, last_seen_at_ms:i64 });
record!(Job { job_id:String ; version:u64, desired_state:String, observed_state:String, convergence:String, generation:u64 });
#[derive(Debug, Deserialize, Serialize)]
pub struct Page<T> {
    pub page: u64,
    pub page_size: u64,
    pub total: u64,
    pub items: Vec<T>,
}
record!(Compatibility { node_id:String, compatible:bool ; state:String, missing_capabilities:Vec<String> });
#[derive(Debug, Deserialize)]
struct Validation {
    valid: bool,
    nodes: Vec<Compatibility>,
    #[serde(default)]
    warnings: Vec<String>,
}
record!(OperationInfo { id:String, operation:String, state:String ; node_id:String, progress:u64, correlation_id:String });
record!(FieldError { path:String ; });
record!(ValidationReport { valid:bool, errors:Vec<FieldError> ; });
record!(DiffReport { from:String, to:String, changed:bool ; from_format:String,to_format:String });
record!(Approval { request_id:String, status:String, targets:Vec<String> ; config_version_id:String, batch_size:u64, requester_id:String, rollout_id:String, created_at_ms:i64,updated_at_ms:i64,expires_at_ms:i64,correlation_id:String });
record!(RolloutInfo { rollout_id:String, state:String ; config_version_id:String,batch_size:u64,current_batch:u64,total_targets:u64,updated_at_ms:i64 });
#[derive(Debug, Deserialize, Serialize)]
pub struct Target {
    pub node_id: String,
    pub state: String,
    pub observed_config_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at_ms: Option<i64>,
}
record!(Rollout { rollout:RolloutInfo, targets:Vec<Target> ; });

pub(crate) fn parse<T: serde::de::DeserializeOwned>(raw: Value) -> Result<T> {
    if !raw.is_object() {
        return Err(bad_response());
    }
    serde_json::from_value(raw).map_err(|_| bad_response())
}
pub(crate) fn project<T: serde::de::DeserializeOwned + Serialize>(raw: Value) -> Result<Value> {
    Ok(json!(parse::<T>(raw)?))
}
// Serde can also deserialize a struct from a positional array; Hub v1 requires objects.
fn object_rows(raw: &Value, key: &str) -> Result<()> {
    if raw
        .get(key)
        .and_then(Value::as_array)
        .is_some_and(|rows| rows.iter().all(Value::is_object))
    {
        Ok(())
    } else {
        Err(bad_response())
    }
}
pub(crate) fn page<T: serde::de::DeserializeOwned + Serialize>(raw: Value) -> Result<Value> {
    object_rows(&raw, "items")?;
    project::<Page<T>>(raw)
}
pub(crate) fn rollout(raw: Value) -> Result<Value> {
    if !raw["rollout"].is_object() {
        return Err(bad_response());
    }
    object_rows(&raw, "targets")?;
    project::<Rollout>(raw)
}
pub(crate) fn validate_job(raw: Value, targets: &[String]) -> Result<Value> {
    object_rows(&raw, "nodes")?;
    let mut result: Validation = parse(raw)?;
    let mut seen = std::collections::BTreeSet::new();
    for node in &mut result.nodes {
        if !targets.contains(&node.node_id) || !seen.insert(node.node_id.clone()) {
            return Err(bad_response());
        }
        node.missing_capabilities.get_or_insert_with(Vec::new);
    }
    let missing: std::collections::BTreeSet<_> =
        targets.iter().filter(|n| !seen.contains(*n)).collect();
    let compatible =
        result.valid && missing.is_empty() && result.nodes.iter().all(|n| n.compatible);
    Ok(
        json!({"valid":result.valid,"nodes":result.nodes,"missing_node_ids":missing,"all_requested_compatible":compatible,"warnings":result.warnings}),
    )
}
pub(crate) fn operation(mut raw: Value) -> Result<Value> {
    let report = raw.as_object_mut().and_then(|o| o.remove("result"));
    let info: OperationInfo = parse(raw)?;
    let mut out = json!(&info);
    if info.state == "succeeded"
        && matches!(
            info.operation.as_str(),
            "validate_configuration" | "diff_configuration"
        )
    {
        let raw = report.filter(Value::is_object).ok_or_else(|| {
            Error::new(
                "missing_report",
                "Operation succeeded without a diagnostic report.",
            )
        })?;
        out["result"] = if info.operation == "validate_configuration" {
            object_rows(&raw, "errors")?;
            project::<ValidationReport>(raw)?
        } else {
            project::<DiffReport>(raw)?
        };
    }
    Ok(out)
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum Diagnostic {
    Validation(ValidationReport),
    Diff(DiffReport),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Operation {
    #[serde(flatten)]
    pub info: OperationInfo,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Diagnostic>,
}
record!(JobValidation { valid:bool, nodes:Vec<Compatibility>, missing_node_ids:Vec<String>, all_requested_compatible:bool, warnings:Vec<String> ; });

/// Projected result of one named operator command. No raw body, plan or spec.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum Reply {
    Fleet(Fleet),
    Nodes(Page<Node>),
    Jobs(Page<Job>),
    Approvals(Page<Approval>),
    Validation(JobValidation),
    Operation(Operation),
    Approval(Approval),
    Rollout(Rollout),
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_positional_arrays_in_place_of_hub_objects() {
        for reply in [json!(["running"]), json!(false)] {
            assert_eq!(
                project::<Fleet>(reply).unwrap_err().code,
                "invalid_hub_response"
            );
        }
        assert_eq!(
            page::<Node>(json!({"page":1,"page_size":1,"total":1,"items":[["edge"]]}))
                .unwrap_err()
                .code,
            "invalid_hub_response"
        );
        assert!(rollout(json!({"rollout":{"rollout_id":"roll","state":"applying"},"targets":[["node-a","pending",null]]})).is_err());
        assert!(validate_job(
            json!({"valid":true,"warnings":[],"nodes":[["node-a",true]]}),
            &["node-a".into()]
        )
        .is_err());
    }
    #[test]
    fn success_without_diagnostic_does_not_establish_validation() {
        assert_eq!(operation(json!({"id":"op","state":"succeeded","operation":"validate_configuration","result":null})).unwrap_err().code,"missing_report");
        assert_eq!(operation(json!({"id":"op","state":"succeeded","operation":"validate_configuration","result":{"valid":false,"errors":[["path"]]}})).unwrap_err().code,"invalid_hub_response");
    }
}
