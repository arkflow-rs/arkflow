use super::*;
use crate::input::{Input, InputBuilder, InputConfig};
use crate::output::{Output, OutputBuilder, OutputConfig};
use crate::pipeline::PipelineConfig;
use std::sync::Arc;

struct ConnectFailureInput;

#[async_trait::async_trait]
impl Input for ConnectFailureInput {
    async fn connect(&self) -> Result<(), Error> {
        Err(Error::Connection(
            "injected asynchronous input failure".into(),
        ))
    }

    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
        Err(Error::EOF)
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct ConnectFailureInputBuilder;

impl InputBuilder for ConnectFailureInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(ConnectFailureInput))
    }
}

struct ConnectFailureOutput;

#[async_trait::async_trait]
impl Output for ConnectFailureOutput {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }

    async fn write(&self, _msg: crate::MessageBatchRef) -> Result<(), Error> {
        Ok(())
    }

    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct ConnectFailureOutputBuilder;

impl OutputBuilder for ConnectFailureOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(ConnectFailureOutput))
    }
}

/// Task 2.5: a dry-run (compile/build) failure during `start` transitions
/// the runtime from `Starting` to `Failed` before the error is returned,
/// so a later start is not rejected because the old state lingers.
#[tokio::test]
async fn dry_run_failure_marks_runtime_failed() {
    let manager = RuntimeManager::new();
    let mut config = super::tests::stream_config();
    config.input = InputConfig {
        input_type: "definitely-missing-input".into(),
        name: None,
        codec: None,
        config: None,
    };
    config.output = OutputConfig {
        on_error: None,
        output_type: "definitely-missing-output".into(),
        name: None,
        codec: None,
        config: None,
    };
    config.pipeline = PipelineConfig {
        thread_num: 1,
        processors: vec![],
    };
    manager.register("broken".into(), config).await.unwrap();
    assert!(manager.start("broken").await.is_err());
    let entry = manager.get("broken").await.unwrap();
    let runtime = entry.lock().await;
    assert_eq!(runtime.state, StreamState::Failed);
    assert!(runtime.snapshot().last_error.is_some());
    // A later start attempts a fresh build rather than being rejected as
    // "already transitioning".
    drop(runtime);
    assert!(manager.start("broken").await.is_err());
}

/// Resource connection happens after the synchronous dry-run. The startup
/// handshake must keep the runtime out of `Running` when that asynchronous
/// phase fails, and a subsequent start must be allowed to retry.
#[tokio::test]
async fn async_resource_failure_marks_runtime_failed() {
    let _ = crate::input::register_input_builder(
        "runtime-test-connect-failure-input",
        Arc::new(ConnectFailureInputBuilder),
    );
    let _ = crate::output::register_output_builder(
        "runtime-test-connect-failure-output",
        Arc::new(ConnectFailureOutputBuilder),
    );
    let mut config = super::tests::stream_config();
    config.input = InputConfig {
        input_type: "runtime-test-connect-failure-input".into(),
        name: None,
        codec: None,
        config: None,
    };
    config.output = OutputConfig {
        on_error: None,
        output_type: "runtime-test-connect-failure-output".into(),
        name: None,
        codec: None,
        config: None,
    };
    config.pipeline = PipelineConfig {
        thread_num: 1,
        processors: vec![],
    };

    let manager = RuntimeManager::new();
    manager
        .register("connect-broken".into(), config)
        .await
        .unwrap();
    let error = manager.start("connect-broken").await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("injected asynchronous input failure"),
        "unexpected startup error: {error}"
    );
    let entry = manager.get("connect-broken").await.unwrap();
    let runtime = entry.lock().await;
    assert_eq!(runtime.state, StreamState::Failed);
    assert!(runtime.handle.is_none());
}

fn one_row_batch() -> crate::MessageBatchRef {
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    Arc::new(crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap(),
    ))
}

/// The injected-failure helpers settle directly: the connect failure
/// above stops the graph before read/write ever run.
#[tokio::test]
async fn connect_failure_helpers_settle_directly() {
    let input = ConnectFailureInput;
    assert!(input.connect().await.is_err());
    assert!(matches!(input.read().await, Err(Error::EOF)));
    input.close().await.unwrap();

    let output = ConnectFailureOutput;
    output.connect().await.unwrap();
    output.write(one_row_batch()).await.unwrap();
    output.close().await.unwrap();
}
