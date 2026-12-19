//! A changed parallelism must be the only program change. Bind split snapshots
//! to the original logical plan without changing the manifest/wire format.

use arkflow_core::checkpoint::{
    validate_state_snapshot_task_set, CheckpointManifest, StateSnapshotRef,
};
use arkflow_core::executor::job_runner_adapter::RescaleContext;
use arkflow_core::job::{JobPlan, JobSpec, OperatorKind, PlacementStrategy};
use arkflow_core::state::StateSnapshot;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

/// Do not bind a cold migration to local disk paths, checkpoint endpoints,
/// scheduling policy, rescale flag, or release version. Job/format version
/// compatibility remains the responsibility of the existing identity checks.
pub(super) fn snapshot_layout(spec: &JobSpec) -> Option<String> {
    if spec.placement != PlacementStrategy::Split {
        return None;
    }
    let mut shape = serde_json::json!({
        "id": spec.id, "parallelism": spec.parallelism,
        "max_parallelism": spec.max_parallelism,
        "operators": spec.operators, "edges": spec.edges,
        "sources": spec.sources, "sinks": spec.sinks,
        "state": spec.state,
    });
    if let Some(state) = shape["state"].as_object_mut() {
        state.remove("root");
    }
    shape.sort_all_objects();
    let mut layout = format!("split-plan-v1-{}-", spec.parallelism);
    for byte in Sha256::digest(shape.to_string().as_bytes()) {
        write!(layout, "{byte:02x}").expect("writing to a String cannot fail");
    }
    Some(layout)
}

pub(super) struct SplitCut<'a> {
    original: RescaleContext,
    task_uri: BTreeMap<&'a str, &'a str>,
    shared: BTreeSet<&'a str>,
}

/// Run in both Hub preflight and Agent startup, before installing any state.
/// Old snapshots are still usable at their original width. Layout evidence is
/// mandatory when redistributing; task IDs alone say nothing about key fields,
/// hash space, or a whole missing former worker.
pub(super) fn validate_layout<'a>(
    plan: &JobPlan,
    manifest: &'a CheckpointManifest,
    planned: &BTreeSet<String>,
    rescale: bool,
) -> Result<Option<SplitCut<'a>>, String> {
    if plan.spec.placement != PlacementStrategy::Split {
        // Do not let a changed target placement opt a stamped split cut out
        // of the checks below. The colocated writer does not create this path.
        if manifest.state_snapshots.iter().any(|r| {
            let parts = r
                .uri
                .split('/')
                .filter(|part| !part.is_empty())
                .collect::<Vec<_>>();
            parts.len() >= 4 && parts[parts.len() - 2].starts_with("split-plan-v1-")
        }) {
            return Err("split checkpoint requires its original placement strategy".into());
        }
        return Ok(None);
    }
    let id = &manifest.checkpoint_id;
    let attempts = manifest
        .task_attempts
        .iter()
        .map(|a| (a.task_id.as_str(), a.node_id.as_str()))
        .collect::<BTreeMap<_, _>>();
    if attempts.len() != manifest.task_attempts.len() {
        return Err(format!("checkpoint '{id}' contains duplicate task entries"));
    }
    if attempts
        .keys()
        .copied()
        .eq(planned.iter().map(String::as_str))
    {
        // A 3->2 cut without any of the *-2 tasks looks exactly like an
        // ordinary width-2 restart. Accept only an entirely legacy cut or
        // entirely canonical stamped references. Compare the full string
        // before any object-store path normalization can hide aliases.
        validate_state_snapshot_task_set(&manifest.state_snapshots, planned)?;
        let refs = &manifest.state_snapshots;
        let legacy = refs
            .iter()
            .all(|r| r.uri == format!("checkpoints/{id}/state-{}.json", r.checksum));
        if !legacy {
            let layout = snapshot_layout(&plan.spec).expect("split plan");
            if refs
                .iter()
                .any(|r| r.uri != format!("checkpoints/{id}/{layout}/state-{}.json", r.checksum))
            {
                return Err(format!("checkpoint '{id}' has a mismatched split plan or incomplete original task set; restore the original specification and parallelism"));
            }
        }
        return Ok(None);
    }
    if !rescale {
        return Err(format!(
            "checkpoint '{id}' requires the original parallelism"
        ));
    }
    // Every operator has the same width. Check the exact original set as
    // well: merely comparing the number would accept a renamed/missing task.
    let n = plan.spec.operators.len();
    let width = attempts
        .len()
        .checked_div(n)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|w| *w > 0 && *w as usize * n == manifest.task_attempts.len())
        .ok_or_else(|| format!("checkpoint '{id}' has an incomplete original split task set"))?;
    let previous = JobPlan::compile(JobSpec {
        parallelism: width,
        ..plan.spec.clone()
    })
    .map_err(|e| e.to_string())?;
    let tasks = previous
        .tasks
        .iter()
        .map(|t| t.id.clone())
        .collect::<BTreeSet<_>>();
    if !attempts
        .keys()
        .copied()
        .eq(tasks.iter().map(String::as_str))
    {
        return Err(format!(
            "checkpoint '{id}' does not contain the original split tasks"
        ));
    }
    validate_state_snapshot_task_set(&manifest.state_snapshots, &tasks)?;
    validate_rescalable(plan, manifest)?;
    let layout = snapshot_layout(&previous.spec).expect("split plan");
    let mut by_node = BTreeMap::new();
    let mut task_uri = BTreeMap::new();
    let mut shared = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let stateful = previous
        .spec
        .operators
        .iter()
        .filter(|op| op.stateful || op.kind == OperatorKind::Window)
        .map(|op| op.id.as_str())
        .collect::<BTreeSet<_>>();
    let keyed_tasks = previous
        .tasks
        .iter()
        .filter(|task| stateful.contains(task.operator_id.as_str()))
        .map(|task| task.id.as_str())
        .collect::<BTreeSet<_>>();
    for r in &manifest.state_snapshots {
        let expected = format!("checkpoints/{id}/{layout}/state-{}.json", r.checksum);
        if r.uri != expected {
            return Err(format!(
                "cannot rescale checkpoint '{id}': missing or mismatched split plan fingerprint; \
                 restart with the original parallelism and specification to write a fresh checkpoint"
            ));
        }
        let node = attempts[r.task_id.as_str()];
        let object = (r.uri.as_str(), r.checksum, r.bytes);
        if node.is_empty() || r.node_id.as_deref() != Some(node) {
            return Err(format!(
                "checkpoint '{id}' has inconsistent task/node ownership"
            ));
        }
        if let Some(prior) = by_node.insert(node, object) {
            if prior != object {
                return Err(format!(
                    "checkpoint '{id}' refers to multiple snapshots on one node"
                ));
            }
        } else if !seen.insert(r.uri.as_str()) {
            // Two empty backends may legitimately hash to the same object.
            shared.insert(r.uri.as_str());
        }
        if keyed_tasks.contains(r.task_id.as_str()) {
            task_uri.insert(r.task_id.as_str(), r.uri.as_str());
        }
    }
    Ok(Some(SplitCut {
        original: RescaleContext::from_plan(&previous).map_err(|e| e.to_string())?,
        task_uri,
        shared,
    }))
}

impl SplitCut<'_> {
    pub(super) fn validate_snapshot(
        &self,
        reference: &StateSnapshotRef,
        snapshot: StateSnapshot,
        format_version: u32,
    ) -> Result<(), String> {
        if snapshot.format_version != format_version {
            return Err("split snapshot has a different state format".into());
        }
        if !snapshot.entries.is_empty() && self.shared.contains(reference.uri.as_str()) {
            return Err("nonempty state snapshot claimed by multiple original nodes".into());
        }
        // A task can reference exactly one physical object. A fresh per-object
        // set thus detects duplicate keys without retaining all fleet state.
        let mut keys = BTreeSet::new();
        for entry in snapshot.entries {
            let task =
                RescaleContext::task_of_namespace(&entry.namespace).map_err(|e| e.to_string())?;
            let namespace = entry.namespace.clone();
            let original = self
                .original
                .redistribute(entry)
                .map_err(|e| e.to_string())?;
            if original.namespace != namespace
                || self.task_uri.get(task.as_str()).copied() != Some(reference.uri.as_str())
            {
                return Err("state does not match its original key-group or node owner".into());
            }
            if !keys.insert((namespace, original.key)) {
                return Err("duplicate keyed state in split checkpoint".into());
            }
        }
        Ok(())
    }
}

// Like the local runner, this moves keyed state only. Task-bound offsets and
// event-time gates are not keyed state and cannot be moved by a hash rewrite.
fn validate_rescalable(plan: &JobPlan, manifest: &CheckpointManifest) -> Result<(), String> {
    if !manifest.source_positions.is_empty()
        || manifest
            .source_positions_by_task
            .values()
            .any(|v| !v.is_empty())
        || !manifest.watermarks_ms.is_empty()
        || manifest
            .watermark_partitions
            .values()
            .any(|v| !v.is_empty())
    {
        return Err("task-bound source progress requires the original parallelism".into());
    }
    for op in &plan.spec.operators {
        if (op.stateful || op.kind == OperatorKind::Window)
            && plan
                .spec
                .edges
                .iter()
                .any(|edge| edge.to == op.id && !edge.partitioned)
        {
            return Err(format!(
                "stateful operator '{}' requires partitioned input to rescale",
                op.id
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
