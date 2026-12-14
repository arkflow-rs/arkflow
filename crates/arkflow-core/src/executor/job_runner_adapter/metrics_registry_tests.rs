use super::*;
use crate::input::{Ack, Input};
use crate::job::{
    EdgeSpec, JobId, JobVersion, OperatorKind, OperatorSpec, SinkSpec, SourceSpec, TimeMode,
    TimeSpec,
};
use crate::output::Output;
use crate::processor::Processor;
use crate::{Error, MessageBatch, MessageBatchRef, ProcessResult};
use async_trait::async_trait;
use datafusion::arrow::{
    array::Int64Array,
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use std::sync::Mutex;

struct DevNullOutput;

#[async_trait]
impl Output for DevNullOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn write(&self, _msg: MessageBatchRef) -> Result<(), Error> {
        Ok(())
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct PassThrough;

#[async_trait]
impl Processor for PassThrough {
    async fn process(&self, batch: MessageBatchRef) -> Result<ProcessResult, Error> {
        Ok(ProcessResult::Single(batch))
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

/// One batch, then the reader parks until `released` flips. The Job
/// stays RUNNING until the test is done observing the registered
/// metrics: with an immediate EOF the run can finish and unregister
/// before a loaded test runner gets to look (the CI flake this guards).
struct OneBatchThenParkInput {
    sent: Mutex<bool>,
    released: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl Input for OneBatchThenParkInput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn read(&self) -> Result<(MessageBatchRef, Arc<dyn Ack>), Error> {
        let already_sent = {
            let mut sent = self.sent.lock().unwrap();
            let was = *sent;
            *sent = true;
            was
        };
        if !already_sent {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "value",
                    DataType::Int64,
                    false,
                )])),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )
            .unwrap();
            return Ok((
                Arc::new(MessageBatch::new_arrow(batch)),
                Arc::new(crate::input::NoopAck),
            ));
        }
        while !self.released.load(std::sync::atomic::Ordering::Relaxed) {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        Err(Error::EOF)
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct MinimalAdapter {
    release: Arc<std::sync::atomic::AtomicBool>,
}

impl crate::job::JobComponentAdapter for MinimalAdapter {
    fn build_input(
        &self,
        _source: &SourceSpec,
        _resource: &Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(OneBatchThenParkInput {
            sent: Mutex::new(false),
            released: self.release.clone(),
        }))
    }
    fn build_output(
        &self,
        _sink: &SinkSpec,
        _resource: &Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(DevNullOutput))
    }
    fn build_processor(
        &self,
        _operator: &OperatorSpec,
        _resource: &Resource,
    ) -> Result<Arc<dyn Processor>, Error> {
        Ok(Arc::new(PassThrough))
    }
}

fn registry_spec() -> JobSpec {
    JobSpec {
        resources: Default::default(),
        rebalance: None,
        id: JobId::new("registry-metrics-job").unwrap(),
        version: JobVersion(1),
        max_parallelism: 1,
        parallelism: 1,
        operators: vec![
            OperatorSpec {
                id: "source".into(),
                kind: OperatorKind::Source,
                stateful: false,
                key_field: None,
                config: serde_json::json!({}),
            },
            OperatorSpec {
                id: "map".into(),
                kind: OperatorKind::Map,
                stateful: false,
                key_field: None,
                config: serde_json::json!({}),
            },
            OperatorSpec {
                id: "sink".into(),
                kind: OperatorKind::Sink,
                stateful: false,
                key_field: None,
                config: serde_json::json!({}),
            },
        ],
        edges: vec![
            EdgeSpec {
                id: "source-map".into(),
                from: "source".into(),
                to: "map".into(),
                partitioned: false,
            },
            EdgeSpec {
                id: "map-sink".into(),
                from: "map".into(),
                to: "sink".into(),
                partitioned: false,
            },
        ],
        sources: vec![SourceSpec {
            codec: None,
            operator_id: "source".into(),
            input_type: "registry-test-input".into(),
            config: serde_json::json!({}),
            time: TimeSpec {
                mode: TimeMode::ProcessingTime,
                timestamp_field: None,
                watermark: None,
                allowed_lateness_ms: 0,
                late_event_policy: Default::default(),
                late_event_route: None,
            },
        }],
        sinks: vec![SinkSpec {
            codec: None,
            operator_id: "sink".into(),
            output_type: "registry-test-output".into(),
            config: serde_json::json!({}),
        }],
        state: None,
        checkpoint: None,
        placement: crate::job::PlacementStrategy::Colocated,
        recovery: Default::default(),
        rescale: false,
    }
}

/// The local runner registers the Job's KernelMetrics once the kernel has
/// spawned (before startup completion is reported) and unregisters them
/// when the run finishes, so export never observes a finished Job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registers_on_startup_and_unregisters_on_completion() {
    let registry = crate::runtime::JobMetricsRegistry::default();
    let (startup_tx, startup_rx) = tokio::sync::oneshot::channel();
    let spec = registry_spec();
    let task_registry = registry.clone();
    let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let run_release = release.clone();
    let run = tokio::spawn(async move {
        let adapter = MinimalAdapter {
            release: run_release,
        };
        let mut resource = Resource {
            temporary: std::collections::HashMap::new(),
            input_names: std::cell::RefCell::new(Vec::new()),
        };
        run_job_with_checkpoints_started(
            &spec,
            &adapter,
            &mut resource,
            CancellationToken::default(),
            Some(startup_tx),
            Some(task_registry),
        )
        .await
    });

    startup_rx.await.unwrap().unwrap();
    let metrics = registry
        .get("registry-metrics-job")
        .expect("Job metrics must be registered once startup completed");
    // The handle is the live kernel registry: chains appear as the graph's
    // event loops spin up.
    let _ = metrics.snapshot();

    // Observations done: let the source EOF so the run completes and
    // unregisters (the parking input is what keeps the window open).
    release.store(true, std::sync::atomic::Ordering::Relaxed);
    run.await.unwrap().unwrap();
    assert!(registry.get("registry-metrics-job").is_none());
    // The live entry is gone, but the registry retains the Job's FINAL
    // snapshot so post-shutdown consumers (the CLI's Ctrl+C summary) still
    // see its last counters.
    let retired = registry.snapshots();
    assert!(retired.contains_key("registry-metrics-job"));
}

/// A run without a registry keeps the legacy behavior (no registration).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runs_without_a_registry_are_untracked() {
    let registry = crate::runtime::JobMetricsRegistry::default();
    let spec = registry_spec();
    // Released up front: the source emits its batch and EOFs exactly
    // like the old one-shot input, so the run completes on its own.
    let adapter = MinimalAdapter {
        release: Arc::new(std::sync::atomic::AtomicBool::new(true)),
    };
    let mut resource = Resource {
        temporary: std::collections::HashMap::new(),
        input_names: std::cell::RefCell::new(Vec::new()),
    };
    run_job_with_checkpoints_started(
        &spec,
        &adapter,
        &mut resource,
        CancellationToken::default(),
        None,
        None,
    )
    .await
    .unwrap();
    assert!(registry.snapshots().is_empty());
}
