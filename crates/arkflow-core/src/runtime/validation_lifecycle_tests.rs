use super::*;
use crate::input::{Input, InputBuilder};
use crate::output::{Output, OutputBuilder};
use crate::Error;
use std::sync::Arc;

struct EofInput2;

#[async_trait::async_trait]
impl Input for EofInput2 {
    async fn connect(&self) -> Result<(), Error> {
        Ok(())
    }
    async fn read(&self) -> Result<(crate::MessageBatchRef, Arc<dyn crate::input::Ack>), Error> {
        Err(Error::EOF)
    }
    async fn close(&self) -> Result<(), Error> {
        Ok(())
    }
}

struct EofInputBuilder2;

impl InputBuilder for EofInputBuilder2 {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(EofInput2))
    }
}

struct DevNull2;

#[async_trait::async_trait]
impl Output for DevNull2 {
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

struct DevNullBuilder2;

impl OutputBuilder for DevNullBuilder2 {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(DevNull2))
    }
}

/// Task 6.4: validating a durability-enabled candidate never opens (or
/// leaves open) the WAL or a state backend the real startup needs: after
/// validation, the same stream starts on the same redb path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_releases_resources_before_real_startup() {
    let _ =
        crate::input::register_input_builder("runtime-test-eof-input", Arc::new(EofInputBuilder2));
    let _ = crate::output::register_output_builder(
        "runtime-test-devnull-output",
        Arc::new(DevNullBuilder2),
    );
    let directory = tempfile::tempdir().unwrap();
    let mut config = super::tests::stream_config();
    config.input.input_type = "runtime-test-eof-input".into();
    config.output.output_type = "runtime-test-devnull-output".into();
    config.durability = Some(crate::wal::WalConfig::local(
        true,
        directory.path().to_string_lossy().to_string(),
        crate::wal::SyncPolicy::GroupCommit,
    ));

    let report = crate::configuration::validate_config(&crate::config::EngineConfig {
        streams: vec![config.clone()],
        jobs: Vec::new(),
        job_failure_policy: crate::config::JobFailurePolicy::default(),
        logging: crate::config::LoggingConfig::default(),
        node: crate::config::NodeConfig::default(),
    });
    assert!(report.valid, "{report:?}");

    // The real startup reopens the validated WAL path without an
    // exclusive-lock failure caused by the validator.
    let manager = RuntimeManager::new();
    manager.register("orders".into(), config).await.unwrap();
    manager.start("orders").await.unwrap();
    manager.wait_all().await.unwrap();
    manager.stop("orders").await.unwrap();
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

/// The eof/devnull helpers and builders settle directly. Both this module
/// and the durability module register the same builder names, so exactly
/// one module's builders win the race; the direct calls keep the other
/// module's helpers exercised regardless of test order.
#[tokio::test]
async fn eof_helpers_and_builders_settle_directly() {
    let input = EofInput2;
    input.connect().await.unwrap();
    assert!(matches!(input.read().await, Err(Error::EOF)));
    input.close().await.unwrap();

    let output = DevNull2;
    output.connect().await.unwrap();
    output.write(one_row_batch()).await.unwrap();
    output.close().await.unwrap();

    let resource = crate::Resource {
        temporary: std::collections::HashMap::new(),
        input_names: std::cell::RefCell::new(Vec::new()),
    };
    EofInputBuilder2
        .build(None, &None, None, &resource)
        .unwrap();
    DevNullBuilder2.build(None, &None, None, &resource).unwrap();
}
