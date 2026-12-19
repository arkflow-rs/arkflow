use super::tests::base_job;
use super::*;

fn split_job() -> JobSpec {
    let mut job = base_job();
    job.placement = PlacementStrategy::Split;
    job
}

#[test]
fn split_placement_round_robins_tasks_deterministically() {
    let plan = JobPlan::compile(split_job()).unwrap();
    let nodes = vec!["a".to_string(), "b".to_string()];
    let assignments = plan.assignments_for_nodes(&nodes, 7).unwrap();
    assert_eq!(assignments.len(), 6); // 3 operators × 2 subtasks

    // Physical order alternates across the node set.
    assert_eq!(assignments[0].node_id, "a");
    assert_eq!(assignments[1].node_id, "b");
    assert_eq!(assignments[2].node_id, "a");
    assert_eq!(assignments[3].node_id, "b");

    // Deterministic: the same placement input derives the same mapping.
    assert_eq!(plan.assignments_for_nodes(&nodes, 7).unwrap(), assignments);
    // Generation rides the attempt identity.
    assert!(assignments.iter().all(|attempt| attempt.generation == 7));

    // Same-operator subtasks spread across nodes: the aggregate operator's
    // two subtasks land on different nodes.
    let aggregate_nodes: BTreeSet<String> = assignments
        .iter()
        .filter(|attempt| attempt.task_id.starts_with("aggregate"))
        .map(|attempt| attempt.node_id.clone())
        .collect();
    assert_eq!(aggregate_nodes.len(), 2);
}

#[test]
fn split_placement_rejects_cross_node_late_event_route() {
    let mut job = split_job();
    // parallelism 1: source is task 0 (node a); a dedicated late-event
    // sink operator is task 3 (node b) — the route crosses nodes under
    // any alternating assignment.
    job.parallelism = 1;
    job.operators.push(OperatorSpec {
        id: "late_sink".into(),
        kind: OperatorKind::Sink,
        stateful: false,
        key_field: None,
        config: serde_json::json!({}),
    });
    for source in &mut job.sources {
        source.time.late_event_route = Some("late_sink".into());
    }
    let plan = JobPlan::compile(job).unwrap();
    let nodes = vec!["a".to_string(), "b".to_string()];
    let error = plan
        .assignments_for_nodes(&nodes, 1)
        .expect_err("side-edge split must reject the placement");
    assert!(
        error.to_string().contains("co-located side edges"),
        "expected a side-edge placement rejection, got {error}"
    );
}

#[test]
fn side_edge_validation_checks_all_source_target_subtasks() {
    let mut job = split_job();
    job.parallelism = 2;
    job.operators.push(OperatorSpec {
        id: "late_sink".into(),
        kind: OperatorKind::Sink,
        stateful: false,
        key_field: None,
        config: serde_json::json!({}),
    });
    job.sources[0].time.late_event_route = Some("late_sink".into());
    let plan = JobPlan::compile(job).unwrap();

    // Equal-subtask placement is co-located, but the runtime route also
    // broadcasts source-0 to late_sink-1 (and vice versa).
    let assignments = BTreeMap::from([
        ("source-0".to_string(), "a".to_string()),
        ("source-1".to_string(), "b".to_string()),
        ("late_sink-0".to_string(), "a".to_string()),
        ("late_sink-1".to_string(), "b".to_string()),
    ]);
    let error = plan
        .validate_side_edge_nodes(&assignments)
        .expect_err("cross-subtask side route must be rejected");
    assert!(error.to_string().contains("source-0"));
    assert!(error.to_string().contains("late_sink-1"));
}

#[test]
fn split_placement_rejects_dynamic_session_late_route() {
    let mut job = split_job();
    job.parallelism = 1;
    // Keep the source-side route on node a while the session window lands
    // on node b.  The source route alone would pass the old check; the
    // dynamic window route is the regression this test protects.
    let window = job
        .operators
        .iter_mut()
        .find(|operator| operator.id == "aggregate")
        .expect("base job window placeholder");
    window.kind = OperatorKind::Window;
    window.config = serde_json::json!({
        "kind": "session",
        "gap_ms": 1_000,
        "timestamp_field": "timestamp",
        "key_field": "customer_id",
        "value_fields": ["amount"],
        "trigger": "watermark",
        "watermark_field": "timestamp"
    });
    let late_sink = OperatorSpec {
        id: "late_sink".into(),
        kind: OperatorKind::Sink,
        stateful: false,
        key_field: None,
        config: serde_json::json!({}),
    };
    let sink_index = job
        .operators
        .iter()
        .position(|operator| operator.id == "sink")
        .expect("base sink");
    job.operators.insert(sink_index, late_sink);
    job.sources[0].time.late_event_route = Some("late_sink".into());

    let plan = JobPlan::compile(job).unwrap();
    let error = plan
        .assignments_for_nodes(&["a".into(), "b".into()], 1)
        .expect_err("dynamic session side edge must reject the placement");
    assert!(
        error.to_string().contains("aggregate -> late_sink")
            || error.to_string().contains("window -> late_sink"),
        "expected the dynamic window side edge in the rejection, got {error}"
    );
}

#[test]
fn split_placement_rejects_cross_node_error_route() {
    let mut job = split_job();
    job.parallelism = 1;
    job.operators.push(OperatorSpec {
        id: "error_sink".into(),
        kind: OperatorKind::Sink,
        stateful: false,
        key_field: None,
        config: serde_json::json!({"__arkflow_error_sink": true}),
    });
    job.edges.push(EdgeSpec {
        id: "source-error".into(),
        from: "source".into(),
        to: "error_sink".into(),
        partitioned: false,
    });
    let plan = JobPlan::compile(job).unwrap();
    let error = plan
        .assignments_for_nodes(&["a".into(), "b".into()], 1)
        .expect_err("error side edge must reject the placement");
    assert!(
        error
            .to_string()
            .contains("error edge 'source -> error_sink'"),
        "expected the error side edge in the rejection, got {error}"
    );
}

#[test]
fn split_placement_accepts_colocated_side_edge_with_split_data_edges() {
    let mut job = split_job();
    job.parallelism = 1;
    let late_sink = OperatorSpec {
        id: "late_sink".into(),
        kind: OperatorKind::Sink,
        stateful: false,
        key_field: None,
        config: serde_json::json!({}),
    };
    let sink_index = job
        .operators
        .iter()
        .position(|operator| operator.id == "sink")
        .expect("base sink");
    job.operators.insert(sink_index, late_sink);
    job.sources[0].time.late_event_route = Some("late_sink".into());

    let plan = JobPlan::compile(job).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["a".into(), "b".into()], 1)
        .expect("co-located side edge should be accepted");
    assert_eq!(
        assignments
            .iter()
            .find(|assignment| assignment.task_id == "source-0")
            .unwrap()
            .node_id,
        "a"
    );
    assert_eq!(
        assignments
            .iter()
            .find(|assignment| assignment.task_id == "late_sink-0")
            .unwrap()
            .node_id,
        "a"
    );
    assert_ne!(
        assignments
            .iter()
            .find(|assignment| assignment.task_id == "aggregate-0")
            .unwrap()
            .node_id,
        assignments
            .iter()
            .find(|assignment| assignment.task_id == "source-0")
            .unwrap()
            .node_id
    );
}

#[test]
fn colocated_placement_ignores_split_rules() {
    let plan = JobPlan::compile(base_job()).unwrap();
    let nodes = vec!["a".to_string(), "b".to_string()];
    // Colocated keeps whole components: every task of one job lands on ONE
    // node (round-robin over components, single component here).
    let assignments = plan.assignments_for_nodes(&nodes, 1).unwrap();
    assert!(assignments.iter().all(|attempt| attempt.node_id == "a"));
}

#[test]
fn missing_rebalance_field_deserializes_to_none() {
    // An old spec JSON without `rebalance` must deserialize unchanged and
    // keep the stable-placement default.
    let old = serde_json::json!({
        "id": "orders",
        "version": 1,
        "operators": [],
        "sources": [],
        "sinks": [],
        "placement": "colocated"
    });
    let spec: JobSpec = serde_json::from_value(old).unwrap();
    assert_eq!(spec.rebalance, None);
    assert_eq!(spec.placement, PlacementStrategy::Colocated);
}

#[test]
fn rebalance_policy_deserializes_with_defaults() {
    let spec: JobSpec = serde_json::from_value(serde_json::json!({
        "id": "orders",
        "version": 1,
        "operators": [],
        "sources": [],
        "sinks": [],
        "rebalance": {"mode": "auto"}
    }))
    .unwrap();
    let policy = spec.rebalance.expect("auto policy present");
    assert_eq!(policy.mode, RebalanceMode::Auto);
    assert_eq!(policy.pressure_streak, 3, "default streak");
    assert_eq!(policy.cooldown_ms, 300_000, "default cooldown");
    // A full policy round-trips.
    let explicit: JobSpec = serde_json::from_value(serde_json::json!({
        "id": "orders",
        "version": 1,
        "operators": [],
        "sources": [],
        "sinks": [],
        "rebalance": {"mode": "auto", "pressure_streak": 5, "cooldown_ms": 60_000}
    }))
    .unwrap();
    assert_eq!(
        explicit.rebalance,
        Some(RebalancePolicy {
            mode: RebalanceMode::Auto,
            pressure_streak: 5,
            cooldown_ms: 60_000
        })
    );
}

#[test]
fn resource_declarations_parse_per_task_and_validate() {
    let spec: JobSpec = serde_json::from_value(serde_json::json!({
        "id": "quota-job",
        "version": 1,
        "resources": {"cpu_millicores": 500, "memory_bytes": 268435456},
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "e", "from": "source", "to": "sink"}],
        "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    assert!(spec.resources.is_declared());
    assert_eq!(spec.resources.cpu_millicores, Some(500));
    assert_eq!(spec.resources.memory_bytes, Some(268_435_456));
    spec.validate().unwrap();

    let undeclared: JobSpec = serde_json::from_value(serde_json::json!({
        "id": "plain-job",
        "version": 1,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "e", "from": "source", "to": "sink"}],
        "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    assert!(!undeclared.resources.is_declared());
    undeclared.validate().unwrap();

    let zero: JobSpec = serde_json::from_value(serde_json::json!({
        "id": "zero-job",
        "version": 1,
        "resources": {"cpu_millicores": 0},
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "e", "from": "source", "to": "sink"}],
        "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    assert!(zero.validate().is_err());
}

// --- placement affinity (Kafka L3 pairing shape) ---

use crate::codec::Codec;
use crate::input::InputBuilder;
use crate::output::OutputBuilder;
use std::sync::Once;

/// Mirrors the Kafka builders' affinity derivation: the input declares
/// `transactional_offsets` + `consumer_group`, the output declares
/// `offset_commit_group`, and both derive the same key from config only.
struct AffinitySourceBuilder;
struct AffinitySinkBuilder;

impl InputBuilder for AffinitySourceBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Err(Error::Config("stub input never builds".into()))
    }

    fn placement_affinity(
        &self,
        config: &Option<serde_json::Value>,
    ) -> Result<Option<String>, Error> {
        let Some(config) = config.as_ref() else {
            return Ok(None);
        };
        if config
            .get("transactional_offsets")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        {
            let group = config
                .get("consumer_group")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| Error::Config("consumer_group is required".into()))?;
            return Ok(Some(format!("kafka-txn:{group}")));
        }
        Ok(None)
    }
}

impl OutputBuilder for AffinitySinkBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn Codec>>,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Err(Error::Config("stub output never builds".into()))
    }

    fn placement_affinity(
        &self,
        config: &Option<serde_json::Value>,
    ) -> Result<Option<String>, Error> {
        let Some(group) = config
            .as_ref()
            .and_then(|config| config.get("offset_commit_group"))
            .and_then(serde_json::Value::as_str)
        else {
            return Ok(None);
        };
        Ok(Some(format!("kafka-txn:{group}")))
    }
}

static AFFINITY_STUBS: Once = Once::new();

fn affinity_job() -> JobSpec {
    AFFINITY_STUBS.call_once(|| {
        crate::input::register_input_builder("affinity-source", Arc::new(AffinitySourceBuilder))
            .unwrap();
        crate::output::register_output_builder("affinity-sink", Arc::new(AffinitySinkBuilder))
            .unwrap();
    });
    let mut job = split_job();
    job.sources[0].input_type = "affinity-source".into();
    job.sources[0].config = serde_json::json!({
        "transactional_offsets": true,
        "consumer_group": "g1"
    });
    job.sinks[0].output_type = "affinity-sink".into();
    job.sinks[0].config = serde_json::json!({"offset_commit_group": "g1"});
    job
}

fn node_of<'a>(assignments: &'a [TaskAttempt], task_id: &str) -> &'a str {
    &assignments
        .iter()
        .find(|assignment| assignment.task_id == task_id)
        .unwrap_or_else(|| panic!("no assignment for {task_id}"))
        .node_id
}

#[test]
fn affinity_group_derives_from_configs_and_drops_single_members() {
    let mut job = affinity_job();
    // Both sides declare the same key: one group with two members.
    let groups = job.affinity_groups().unwrap();
    assert_eq!(groups.len(), 1, "groups: {groups:?}");
    assert_eq!(groups[0].key, "kafka-txn:g1");
    assert_eq!(
        groups[0].operator_ids,
        vec!["sink".to_string(), "source".to_string()]
    );

    // Only one side declares: a single-member group constrains nothing.
    job.sinks[0].config = serde_json::json!({});
    assert!(job.affinity_groups().unwrap().is_empty());

    // Unregistered types (no builder in this registry) contribute nothing.
    job.sources[0].input_type = "memory".into();
    job.sources[0].config = serde_json::json!({"transactional_offsets": true});
    assert!(job.affinity_groups().unwrap().is_empty());
}

#[test]
fn affinity_pair_pins_onto_the_source_node_deterministically() {
    // parallelism 2 → tasks 0..5 alternate a/b/a/b/a/b; the pair
    // (source, sink) pins onto the source's node, the middle aggregate
    // keeps its spread.
    let plan = JobPlan::compile(affinity_job()).unwrap();
    let nodes = vec!["a".to_string(), "b".to_string()];
    let assignments = plan.assignments_for_nodes(&nodes, 7).unwrap();

    for task_id in ["source-0", "source-1", "sink-0", "sink-1"] {
        assert_eq!(node_of(&assignments, task_id), "a", "task {task_id}");
    }
    let aggregate_nodes: BTreeSet<String> = assignments
        .iter()
        .filter(|attempt| attempt.task_id.starts_with("aggregate"))
        .map(|attempt| attempt.node_id.clone())
        .collect();
    assert_eq!(aggregate_nodes.len(), 2, "middle operator stays spread");

    // Deterministic: same plan + node list derives the same mapping, and
    // the moved task's attempt id carries the pinned node.
    assert_eq!(plan.assignments_for_nodes(&nodes, 7).unwrap(), assignments);
    let moved = assignments
        .iter()
        .find(|assignment| assignment.task_id == "sink-1")
        .unwrap();
    assert_eq!(moved.id, "sink-1:a:7");
}

#[test]
fn validate_affinity_nodes_rejects_a_split_pair_and_missing_assignments() {
    let mut job = affinity_job();
    job.parallelism = 1;
    let plan = JobPlan::compile(job).unwrap();

    let split = BTreeMap::from([
        ("source-0".to_string(), "a".to_string()),
        ("aggregate-0".to_string(), "a".to_string()),
        ("sink-0".to_string(), "b".to_string()),
    ]);
    let error = plan
        .validate_affinity_nodes(&split)
        .expect_err("a split affinity pair must be rejected");
    let message = error.to_string();
    assert!(message.contains("kafka-txn:g1"), "names the key: {message}");
    assert!(message.contains("source-0"), "names both tasks: {message}");
    assert!(message.contains("sink-0"), "names both tasks: {message}");
    assert!(
        message.contains("'a'") && message.contains("'b'"),
        "names both nodes: {message}"
    );

    let mut missing = split.clone();
    missing.remove("sink-0");
    let error = plan
        .validate_affinity_nodes(&missing)
        .expect_err("a missing member task must fail closed");
    assert!(
        error
            .to_string()
            .contains("missing assignment for task 'sink-0'"),
        "got {error}"
    );
}

#[test]
fn affinity_pinning_that_breaks_a_side_edge_rejects_the_assignment() {
    let mut job = affinity_job();
    job.parallelism = 1;
    // Operator order fixes the task indices: source(0→a), aggregate(1→b),
    // x(2→a), sink(3→b). The data path runs source→x→aggregate→sink, and
    // aggregate→sink is the error side edge — co-located on b before
    // pinning. The affinity pin then moves the sink to the source's node
    // (a) and the side edge splits.
    let x = OperatorSpec {
        id: "x".into(),
        kind: OperatorKind::Map,
        stateful: false,
        key_field: None,
        config: serde_json::json!({}),
    };
    let aggregate_index = job
        .operators
        .iter()
        .position(|operator| operator.id == "aggregate")
        .unwrap();
    job.operators.insert(aggregate_index + 1, x);
    let sink_operator = job
        .operators
        .iter_mut()
        .find(|operator| operator.id == "sink")
        .unwrap();
    sink_operator.config = serde_json::json!({"__arkflow_error_sink": true});
    // Re-wire: source→x, x→aggregate; aggregate→sink stays as the error edge.
    job.edges.retain(|edge| edge.id != "source-aggregate");
    job.edges.push(EdgeSpec {
        id: "source-x".into(),
        from: "source".into(),
        to: "x".into(),
        partitioned: true,
    });
    job.edges.push(EdgeSpec {
        id: "x-aggregate".into(),
        from: "x".into(),
        to: "aggregate".into(),
        partitioned: true,
    });

    let plan = JobPlan::compile(job.clone()).unwrap();
    let error = plan
        .assignments_for_nodes(&["a".into(), "b".into()], 1)
        .expect_err("a pin that splits an error side edge must reject the placement");
    assert!(
        error.to_string().contains("co-located side edges"),
        "expected the side-edge rejection, got {error}"
    );

    // Without the affinity declaration the same plan stays co-located and
    // is accepted — the rejection comes from the pin, not the shape.
    job.sinks[0].config = serde_json::json!({});
    let plan = JobPlan::compile(job).unwrap();
    let assignments = plan
        .assignments_for_nodes(&["a".into(), "b".into()], 1)
        .expect("without affinity the error edge stays co-located");
    assert_eq!(node_of(&assignments, "sink-0"), "b");
}

#[test]
fn colocated_rejects_an_affinity_pair_split_across_components() {
    // A second disconnected component (source2 -> sink2) whose sink
    // claims the first component's source group: colocated placement
    // puts the components on different nodes, and the affinity check
    // rejects the pairing that could never run.
    let mut job = affinity_job();
    job.placement = PlacementStrategy::Colocated;
    job.operators.push(OperatorSpec {
        id: "source2".into(),
        kind: OperatorKind::Source,
        stateful: false,
        key_field: None,
        config: serde_json::json!({}),
    });
    job.operators.push(OperatorSpec {
        id: "sink2".into(),
        kind: OperatorKind::Sink,
        stateful: false,
        key_field: None,
        config: serde_json::json!({}),
    });
    job.edges.push(EdgeSpec {
        id: "source2-sink2".into(),
        from: "source2".into(),
        to: "sink2".into(),
        partitioned: false,
    });
    job.sources.push(SourceSpec {
        codec: None,
        operator_id: "source2".into(),
        input_type: "memory".into(),
        config: serde_json::json!({}),
        time: TimeSpec {
            mode: TimeMode::ProcessingTime,
            timestamp_field: None,
            watermark: None,
            allowed_lateness_ms: 0,
            late_event_policy: LateEventPolicy::Drop,
            late_event_route: None,
        },
    });
    // sink2 claims g1; the original sink stops claiming it so the group
    // members are exactly the disconnected pair.
    job.sinks[0].config = serde_json::json!({});
    job.sinks.push(SinkSpec {
        codec: None,
        operator_id: "sink2".into(),
        output_type: "affinity-sink".into(),
        config: serde_json::json!({"offset_commit_group": "g1"}),
    });

    let plan = JobPlan::compile(job).unwrap();
    let error = plan
        .assignments_for_nodes(&["a".into(), "b".into()], 1)
        .expect_err("a disconnected affinity pair must be rejected under colocated");
    let message = error.to_string();
    assert!(
        message.contains("kafka-txn:g1") && message.contains("affinity"),
        "expected the affinity rejection, got {message}"
    );
}

// ----- cross-node quad counting (Hub placement + Agent pre-build) -----

#[test]
fn quad_counting_reports_zero_for_a_colocated_mapping() {
    let plan = JobPlan::compile(split_job()).unwrap();
    // Every task on the same node, so no task pair ever crosses a node
    // boundary.
    let task_nodes: BTreeMap<String, String> = plan
        .tasks
        .iter()
        .map(|task| (task.id.clone(), "node-a".to_string()))
        .collect();
    let demand = count_remote_edge_quads(&plan, &task_nodes);
    assert!(
        demand
            .values()
            .all(|node| node.inbound_quads == 0 && node.outbound_quads == 0),
        "co-located endpoints must not produce quads: {demand:?}"
    );
}

#[test]
fn quad_counting_sums_a_two_node_16x16_exchange() {
    // 16-way parallel source→sink with every source subtask on node "a"
    // and every sink subtask on node "b": the full 16×16 gather lands on
    // one receiver — exactly the default max_connections budget.
    let spec: JobSpec = serde_json::from_value(serde_json::json!({
        "id": "wide-shuffle",
        "version": 1,
        "parallelism": 16,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "source-sink", "from": "source", "to": "sink", "partitioned": true}],
        "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    assert_eq!(plan.tasks.len(), 32);
    let task_nodes: BTreeMap<String, String> = plan
        .tasks
        .iter()
        .map(|task| {
            let node = if task.operator_id == "source" {
                "a"
            } else {
                "b"
            };
            (task.id.clone(), node.to_string())
        })
        .collect();
    let demand = count_remote_edge_quads(&plan, &task_nodes);
    assert_eq!(demand.len(), 2);
    assert_eq!(
        demand["a"],
        NodeShuffleDemand {
            inbound_quads: 0,
            outbound_quads: 256
        }
    );
    assert_eq!(
        demand["b"],
        NodeShuffleDemand {
            inbound_quads: 256,
            outbound_quads: 0
        }
    );
}

#[test]
fn quad_counting_stacks_multiple_edges_per_node() {
    // Chain source→agg→sink with the middle operator on a third node: both
    // edges contribute separate quads on node "b" (outbound on one edge,
    // inbound on the other) and they must accumulate, not overwrite.
    let spec: JobSpec = serde_json::from_value(serde_json::json!({
        "id": "chained",
        "version": 1,
        "parallelism": 2,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "agg", "kind": "map"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [
            {"id": "e1", "from": "source", "to": "agg", "partitioned": true},
            {"id": "e2", "from": "agg", "to": "sink"}
        ],
        "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let task_nodes: BTreeMap<String, String> = plan
        .tasks
        .iter()
        .map(|task| {
            let node = match task.operator_id.as_str() {
                "source" => "a",
                "agg" => "b",
                _ => "c",
            };
            (task.id.clone(), node.to_string())
        })
        .collect();
    let demand = count_remote_edge_quads(&plan, &task_nodes);
    // parallelism 2: both subtasks of each operator sit on their operator's
    // node, so each edge is 2×2 = 4 quads in each direction.
    assert_eq!(
        demand["a"],
        NodeShuffleDemand {
            inbound_quads: 0,
            outbound_quads: 4
        }
    );
    assert_eq!(
        demand["b"],
        NodeShuffleDemand {
            inbound_quads: 4,
            outbound_quads: 4
        }
    );
    assert_eq!(
        demand["c"],
        NodeShuffleDemand {
            inbound_quads: 4,
            outbound_quads: 0
        }
    );
}

#[test]
fn quad_counting_counts_a_many_to_one_gather() {
    // Every source subtask sits on node "a" and every sink subtask on
    // node "b": the whole 4×4 gather terminates at one receiver node —
    // 16 inbound quads there, 16 outbound on the sender.
    let spec: JobSpec = serde_json::from_value(serde_json::json!({
        "id": "gather",
        "version": 1,
        "parallelism": 4,
        "operators": [
            {"id": "source", "kind": "source"},
            {"id": "sink", "kind": "sink"}
        ],
        "edges": [{"id": "source-sink", "from": "source", "to": "sink", "partitioned": true}],
        "sources": [{"operator_id": "source", "input_type": "memory", "time": {"mode": "processing_time"}}],
        "sinks": [{"operator_id": "sink", "output_type": "drop"}]
    }))
    .unwrap();
    let plan = JobPlan::compile(spec).unwrap();
    let task_nodes: BTreeMap<String, String> = plan
        .tasks
        .iter()
        .map(|task| {
            let node = if task.operator_id == "source" {
                "a"
            } else {
                "b"
            };
            (task.id.clone(), node.to_string())
        })
        .collect();
    let demand = count_remote_edge_quads(&plan, &task_nodes);
    assert_eq!(
        demand["a"],
        NodeShuffleDemand {
            inbound_quads: 0,
            outbound_quads: 16
        }
    );
    assert_eq!(
        demand["b"],
        NodeShuffleDemand {
            inbound_quads: 16,
            outbound_quads: 0
        }
    );
}

#[test]
fn quad_counting_ignores_tasks_missing_from_the_mapping() {
    let plan = JobPlan::compile(split_job()).unwrap();
    // Drop every aggregate task from the view: the edges touching the
    // aggregate contribute nothing instead of panicking or guessing.
    let task_nodes: BTreeMap<String, String> = plan
        .tasks
        .iter()
        .filter(|task| task.operator_id != "aggregate")
        .map(|task| (task.id.clone(), task.operator_id.clone()))
        .collect();
    let demand = count_remote_edge_quads(&plan, &task_nodes);
    assert!(
        demand.is_empty(),
        "unmapped endpoints must not create demand: {demand:?}"
    );
}
