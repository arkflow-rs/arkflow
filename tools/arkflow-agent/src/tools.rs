use crate::{invalid, Error, Result};
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) const WRITE: &str = "request_config_approval";
const PATTERN: &str = r"^[A-Za-z0-9_:@-][A-Za-z0-9._:@-]{0,255}$";

/// Statuses the Hub accepts on `GET /api/v1/config-approvals`. A value
/// outside this set is rejected locally before any Hub round-trip.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalStatus {
    Pending,
    Approving,
    Approved,
    Rejected,
    Expired,
}
impl ApprovalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approving => "approving",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Expired => "expired",
        }
    }
}

/// Only these named commands can be dispatched. No arbitrary path or HTTP method.
#[derive(Debug, Deserialize)]
#[serde(
    tag = "name",
    content = "arguments",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Command {
    FleetStatus {},
    ListNodes {
        #[serde(default = "one")]
        page: u32,
        #[serde(default = "page_size")]
        page_size: u32,
    },
    ListJobs {
        #[serde(default = "one")]
        page: u32,
        #[serde(default = "page_size")]
        page_size: u32,
    },
    ListApprovals {
        #[serde(default)]
        status: Option<ApprovalStatus>,
        #[serde(default = "one")]
        page: u32,
        #[serde(default = "page_size")]
        page_size: u32,
    },
    ValidateNodeConfig {
        node_id: String,
        format: String,
        content: String,
    },
    ValidateJob {
        spec: serde_json::Map<String, Value>,
        node_ids: Vec<String>,
    },
    DiffNodeConfig {
        node_id: String,
        from_version: String,
        to_version: String,
    },
    GetOperation {
        operation_id: String,
    },
    RequestConfigApproval {
        config_version: String,
        node_ids: Vec<String>,
        batch_size: u32,
    },
    GetApproval {
        request_id: String,
    },
    GetRollout {
        rollout_id: String,
    },
}
fn one() -> u32 {
    1
}
fn page_size() -> u32 {
    25
}
pub(crate) fn id(s: &str) -> Result<&str> {
    if s.is_empty()
        || s.len() > 256
        || s.starts_with('.')
        || !s
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:@-".contains(&b))
    {
        Err(invalid(
            "Expected one explicit resource ID (1-256 ASCII characters).",
        ))
    } else {
        Ok(s)
    }
}
pub(crate) fn targets(ids: &[String]) -> Result<()> {
    let mut set = std::collections::HashSet::new();
    if !(1..=256).contains(&ids.len()) {
        return Err(invalid("Provide 1-256 explicit node IDs."));
    }
    for s in ids {
        id(s)?;
        if !set.insert(s) {
            return Err(invalid("Duplicate node IDs are not allowed."));
        }
    }
    Ok(())
}
pub(crate) fn page(p: u32, s: u32) -> Result<()> {
    if !(1..=i32::MAX as u32).contains(&p) || !(1..=100).contains(&s) {
        Err(invalid("Invalid page or page size."))
    } else {
        Ok(())
    }
}

pub fn catalogue(allow: bool) -> Vec<Value> {
    let id = json!({"type":"string","pattern":PATTERN,"maxLength":256});
    let ids = json!({"type":"array","items":id,"minItems":1,"maxItems":256,"uniqueItems":true});
    let page = json!({"page":{"type":"integer","minimum":1,"maximum":2147483647,"default":1},"page_size":{"type":"integer","minimum":1,"maximum":100,"default":25}});
    let tools=[
        ("fleet_status","Read the Hub's fleet status.",json!({})),
        ("list_nodes","Read one page of registered nodes.",page.clone()),
        ("list_jobs","Read one page of job desired and observed states, without raw specs.",page),
        ("list_approvals","Reconcile after an ambiguous submission: read one page of approval-request metadata, filtered by status. Read-only observation; never a submission entry point.",json!({"status":{"type":"string","enum":["pending","approving","approved","rejected","expired"],"default":null},"page":{"type":"integer","minimum":1,"maximum":2147483647,"default":1},"page_size":{"type":"integer","minimum":1,"maximum":100,"default":25}})),
        ("validate_node_config","Submit a diagnostic to one node without applying the candidate. Look up the returned operation id with get_operation.",json!({"node_id":id,"format":{"type":"string","enum":["yaml","json","toml"]},"content":{"type":"string","minLength":1}})),
        ("validate_job","Validate a Job spec on explicit targets without starting it. Inspect all_requested_compatible rather than valid alone.",json!({"spec":{"type":"object"},"node_ids":ids})),
        ("diff_node_config","Ask one node to compare two node-local versions without applying changes. Follow the returned operation id.",json!({"node_id":id,"from_version":id,"to_version":id})),
        ("get_operation","Read an operation receipt. Only a succeeded diagnostic with a result has a report.",json!({"operation_id":id})),
        (WRITE,"Submit an approval request only. Confirm the pinned Hub version, exact targets and batch size with the human. A separate principal decides. Never retry an ambiguous submission.",json!({"config_version":id,"node_ids":ids,"batch_size":{"type":"integer","minimum":1,"maximum":256}})),
        ("get_approval","Read a request and rollout_id if assigned. Approval is not convergence.",json!({"request_id":id})),
        ("get_rollout","Read rollout state and each target's observed_config_version; the requested version is not evidence of application.",json!({"rollout_id":id})),
    ];
    tools.into_iter().filter(|(name,_,_)| *name!=WRITE||allow).map(|(name,description,props)|{
        let required:Vec<_>=props.as_object().unwrap().iter().filter(|(_,s)|s.get("default").is_none()).map(|(k,_)|k).collect();
        let read=!matches!(name,"validate_node_config"|"diff_node_config"|WRITE);
        json!({"name":name,"description":description,"inputSchema":{"type":"object","properties":props,"required":required,"additionalProperties":false},"annotations":{"readOnlyHint":read,"destructiveHint":false,"idempotentHint":read,"openWorldHint":false}})
    }).collect()
}
pub(crate) fn decode(name: &str, args: Value, enabled: &[Value]) -> Result<Command> {
    if !enabled.iter().any(|t| t["name"] == name) {
        return Err(Error::new("unknown_tool", "Unknown or disabled tool."));
    }
    if !args.is_object() {
        return Err(invalid("Tool arguments must be a JSON object."));
    }
    serde_json::from_value(json!({"name":name,"arguments":args})).map_err(|_| {
        invalid("Invalid, missing or unexpected arguments. Consult the tool's inputSchema.")
    })
}
