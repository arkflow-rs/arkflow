//! EOS-bounded termination settlement mechanics: `wait_streams_settled`
//! resolves through the supervisor's completion notification instead of
//! joining handles, so a task that outlives `SHUTDOWN_TIMEOUT` is *not*
//! aborted (unlike `wait_all`/`await_task`), and handles stay in the
//! registry for the subsequent stop/`wait_all` teardown.

use super::*;

#[tokio::test(start_paused = true)]
async fn wait_streams_settled_resolves_without_aborting_a_long_task() {
    let manager = RuntimeManager::new();
    manager
        .register("orders".to_string(), tests::stream_config())
        .await
        .unwrap();
    let entry = manager.get("orders").await.unwrap();
    let handle = manager.spawn_supervised(entry.clone(), async {
        // Far beyond SHUTDOWN_TIMEOUT (30s): the settlement wait must
        // not join/abort this task the way `wait_all` would.
        tokio::time::sleep(std::time::Duration::from_secs(6 * 3600)).await;
        Ok(())
    });
    // Paused clock auto-advances while both tasks are parked.
    manager.wait_streams_settled().await;
    assert!(
        handle.is_finished(),
        "settlement must come from the completion notification, not an abort"
    );
    let runtime = entry.lock().await;
    assert_eq!(runtime.state, StreamState::Stopped);
    // Recent errors must stay empty for a successful settlement.
    assert!(runtime.recent_errors.is_empty());
}

#[tokio::test(start_paused = true)]
async fn first_failed_stream_error_reports_settled_failures() {
    let manager = RuntimeManager::new();
    manager
        .register("orders".to_string(), tests::stream_config())
        .await
        .unwrap();
    let entry = manager.get("orders").await.unwrap();
    let handle = manager.spawn_supervised(entry.clone(), async {
        Err(crate::Error::Process("boom".to_string()))
    });
    let _ = handle.await;
    manager.wait_streams_settled().await;
    let error = manager
        .first_failed_stream_error()
        .await
        .expect("the failed stream must be reported");
    let message = error.to_string();
    assert!(
        message.contains("orders"),
        "error names the stream: {message}"
    );
    assert!(
        message.contains("boom"),
        "error carries the failure: {message}"
    );

    // A manager with no failures reports none.
    let clean = RuntimeManager::new();
    assert!(clean.first_failed_stream_error().await.is_none());
}

#[tokio::test]
async fn settlement_count_is_balanced_across_spawn_and_completion() {
    let manager = RuntimeManager::new();
    manager
        .register("orders".to_string(), tests::stream_config())
        .await
        .unwrap();
    let entry = manager.get("orders").await.unwrap();
    let handle = manager.spawn_supervised(entry, async { Ok(()) });
    let _ = handle.await;
    // Immediate re-check: the decrement has already run, so a fresh waiter
    // resolves without any further notification.
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        manager.wait_streams_settled(),
    )
    .await
    .expect("waiters resolve once outstanding reaches zero");
}
