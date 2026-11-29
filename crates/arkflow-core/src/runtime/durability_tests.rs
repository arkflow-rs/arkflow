use super::*;
use crate::input::{Input, InputBuilder};
use crate::output::{Output, OutputBuilder};
use crate::Error;
use std::sync::Arc;

struct EofInput;

#[async_trait::async_trait]
impl Input for EofInput {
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

struct EofInputBuilder;

impl InputBuilder for EofInputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Input>, Error> {
        Ok(Arc::new(EofInput))
    }
}

struct DevNullOutput;

#[async_trait::async_trait]
impl Output for DevNullOutput {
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

struct DevNullOutputBuilder;

impl OutputBuilder for DevNullOutputBuilder {
    fn build(
        &self,
        _name: Option<&str>,
        _config: &Option<serde_json::Value>,
        _codec: Option<Arc<dyn crate::codec::Codec>>,
        _resource: &crate::Resource,
    ) -> Result<Arc<dyn Output>, Error> {
        Ok(Arc::new(DevNullOutput))
    }
}

/// Task 2.4: a durability-enabled stream's dry-run validation opens the
/// WAL; the real runtime then rebuilds the adapter and reopens the same
/// redb path. Validation must have flushed and closed its WAL — on every
/// path — or the real start (and every restart) fails with an
/// exclusive-lock error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durability_enabled_start_reopens_the_same_wal_path() {
    let _ =
        crate::input::register_input_builder("runtime-test-eof-input", Arc::new(EofInputBuilder));
    let _ = crate::output::register_output_builder(
        "runtime-test-devnull-output",
        Arc::new(DevNullOutputBuilder),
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

    let manager = RuntimeManager::new();
    manager.register("orders".into(), config).await.unwrap();
    manager.start("orders").await.unwrap();
    manager.wait_all().await.unwrap();
    manager.stop("orders").await.unwrap();

    // Restart: the dry-run and the real runtime must both reopen the WAL
    // path the first start already used.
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

/// The dev-null output settles batches and closes directly; the streams
/// above never produce a row, so the helpers are pinned here.
#[tokio::test]
async fn devnull_output_settles_directly() {
    let output = DevNullOutput;
    output.connect().await.unwrap();
    output.write(one_row_batch()).await.unwrap();
    output.close().await.unwrap();
}
