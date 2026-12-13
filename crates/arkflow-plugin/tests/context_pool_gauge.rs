//! Pool-gauge integration test (`sql_pool_in_use`).
//!
//! The gauge is process-global and the SQL processor's lib tests lease
//! slots concurrently under `cargo test`, so absolute-value assertions only
//! hold in a dedicated process: this file builds its own binary (and cargo
//! test runs each integration-test binary in its own process), keeping the
//! counter free of cross-test noise.

use arkflow_core::executor::metrics::sql_pool_in_use;
use arkflow_plugin::context_pool::SessionContextPool;

#[tokio::test]
async fn pool_gauge_tracks_leased_slots_and_returns_to_baseline() {
    let before = sql_pool_in_use();
    let pool = std::sync::Arc::new(SessionContextPool::new(2, Some(64 * 1024 * 1024)).unwrap());

    let first = pool.acquire().await.unwrap();
    assert_eq!(
        sql_pool_in_use() - before,
        1,
        "a grant must raise the gauge"
    );
    let second = pool.acquire_guarded().await.unwrap();
    assert_eq!(sql_pool_in_use() - before, 2, "both leases count");

    // A double release must not drive the gauge past the lease count.
    pool.release_context(first.clone());
    pool.release_context(first);
    assert_eq!(sql_pool_in_use() - before, 1, "one lease still held");
    assert_eq!(pool.available_count(), 1, "the double release is absorbed");

    drop(second);
    assert_eq!(
        sql_pool_in_use(),
        before,
        "releasing every lease returns the gauge to its baseline"
    );
}
