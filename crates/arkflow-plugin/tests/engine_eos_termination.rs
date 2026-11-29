//! End-to-end EOS-bounded termination (`Engine::with_eos_termination`):
//! a finite stream (generate with `count`) settles the engine without any
//! cancellation request; the default daemon mode keeps running after the
//! stream completes. Component builders come from this crate's
//! `initialize()`, which is why the test lives here rather than in
//! `arkflow-core` (the plugin crate depends on the core, not vice versa).

use arkflow_core::config::EngineConfig;
use arkflow_core::engine::Engine;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

fn write_config(yaml: &str) -> EngineConfig {
    let path = std::env::temp_dir().join(format!(
        "arkflow-eos-test-{}-{}.yaml",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&path, yaml).unwrap();
    let config = EngineConfig::from_file(path.to_str().unwrap()).unwrap();
    let _ = std::fs::remove_file(&path);
    config
}

fn finite_stream_yaml() -> String {
    // generate with `count` is a finite source: it emits EOS after three
    // single-row batches. `drop` swallows the output silently.
    r#"
streams:
  - id: eos-finite
    input:
      type: generate
      context: '{"v": 1}'
      interval: 10ms
      batch_size: 1
      count: 3
    pipeline:
      processors: []
    output:
      type: drop
"#
    .to_string()
}

#[tokio::test]
async fn eos_bounded_engine_returns_when_the_finite_stream_settles() {
    arkflow_plugin::initialize().unwrap();
    let config = write_config(&finite_stream_yaml());
    let engine = Engine::new(config)
        .with_eos_termination(true)
        .with_signal_watchers(false);
    let run = engine.run_with_cancellation(CancellationToken::new());
    let () = tokio::time::timeout(Duration::from_secs(30), run)
        .await
        .expect("EOS-bounded engine must return after the finite stream settles")
        .expect("the finite stream must complete successfully");
}

#[tokio::test]
async fn default_mode_keeps_running_after_the_finite_stream_settles() {
    arkflow_plugin::initialize().unwrap();
    let config = write_config(&finite_stream_yaml());
    let engine = Engine::new(config);
    let token = CancellationToken::new();
    let run = engine.run_with_cancellation(token.clone());
    tokio::pin!(run);
    // Wait well past the stream's full runtime (3 batches at 10ms): daemon
    // mode must still be running.
    tokio::select! {
        result = &mut run => {
            panic!("default daemon mode must not return on stream completion: {result:?}");
        }
        _ = tokio::time::sleep(Duration::from_millis(500)) => {}
    }
    token.cancel();
    let () = tokio::time::timeout(Duration::from_secs(30), &mut run)
        .await
        .expect("cancellation must stop the daemon-mode engine")
        .expect("cancelled run reports shutdown");
}
