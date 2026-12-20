//! Collection limits applied to a single node report.

use std::collections::BTreeMap;

/// Upper bound on per-Job snapshots kept for one node. Jobs are
/// operator-configured so this is generous; a misbehaving Agent cannot grow
/// Hub memory without bound.
const MAX_REPORTED_JOBS_PER_NODE: usize = 256;

/// Keep the bounded set of reported Job snapshots, discarding finite values
/// only: series cardinality stays at O(jobs x chains) per node.
pub(super) fn bounded_job_snapshots(
    jobs: BTreeMap<String, arkflow_core::executor::metrics::KernelMetricsSnapshot>,
) -> BTreeMap<String, arkflow_core::executor::metrics::KernelMetricsSnapshot> {
    jobs.into_iter().take(MAX_REPORTED_JOBS_PER_NODE).collect()
}

/// Version metadata is small and finite, but the same bounding discipline as
/// job snapshots applies: a misbehaving Agent cannot grow Hub memory.
const MAX_REPORTED_VERSIONS_PER_NODE: usize = 128;
const MAX_REPORTED_TASKS_PER_JOB: usize = 1024;

pub(super) fn bounded_config_versions(
    versions: Vec<arkflow_core::configuration::ConfigVersion>,
) -> Vec<arkflow_core::configuration::ConfigVersion> {
    versions
        .into_iter()
        .take(MAX_REPORTED_VERSIONS_PER_NODE)
        .collect()
}

pub(super) fn bounded_job_tasks(
    map: BTreeMap<String, Vec<String>>,
) -> BTreeMap<String, Vec<String>> {
    map.into_iter()
        .take(MAX_REPORTED_JOBS_PER_NODE)
        .map(|(job, tasks)| {
            (
                job,
                tasks
                    .into_iter()
                    .filter(|task| !task.is_empty())
                    .take(MAX_REPORTED_TASKS_PER_JOB)
                    .collect::<Vec<_>>(),
            )
        })
        .collect()
}
