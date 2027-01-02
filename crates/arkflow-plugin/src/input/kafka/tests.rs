use super::*;

fn config_from_json(value: serde_json::Value) -> KafkaInputConfig {
    serde_json::from_value(value).unwrap()
}

fn base_config() -> serde_json::Value {
    serde_json::json!({
        "brokers": ["127.0.0.1:9092"],
        "topics": ["orders"],
        "consumer_group": "group-a",
        "start_from_latest": false,
    })
}

fn input_with(value: serde_json::Value) -> KafkaInput {
    KafkaInput::new(None, config_from_json(value), None).unwrap()
}

#[test]
fn client_config_carries_every_tuning_knob() {
    let mut value = base_config();
    value["client_id"] = serde_json::json!("client-1");
    value["fetch_min_bytes"] = serde_json::json!(10);
    value["fetch_max_bytes"] = serde_json::json!(20_000_000);
    value["fetch_max_partition_bytes"] = serde_json::json!(1_000_000);
    value["fetch_wait_max_ms"] = serde_json::json!(250);
    let input = input_with(value);
    let config = input.build_client_config().unwrap();
    let get = |key: &str| config.get(key).map(str::to_string);
    assert_eq!(get("bootstrap.servers").as_deref(), Some("127.0.0.1:9092"));
    assert_eq!(get("group.id").as_deref(), Some("group-a"));
    assert_eq!(get("client.id").as_deref(), Some("client-1"));
    assert_eq!(get("fetch.min.bytes").as_deref(), Some("10"));
    assert_eq!(get("fetch.max.bytes").as_deref(), Some("20000000"));
    assert_eq!(get("max.partition.fetch.bytes").as_deref(), Some("1000000"));
    assert_eq!(get("fetch.wait.max.ms").as_deref(), Some("250"));
    // Crash-safety invariant: offsets are committed explicitly only.
    assert_eq!(get("enable.auto.offset.store").as_deref(), Some("false"));
}

#[test]
fn client_config_latest_offset_reset_and_defaults() {
    let mut value = base_config();
    value["start_from_latest"] = serde_json::json!(true);
    let input = input_with(value);
    let config = input.build_client_config().unwrap();
    assert_eq!(config.get("auto.offset.reset"), Some("latest"));

    let input = input_with(base_config());
    let config = input.build_client_config().unwrap();
    assert_eq!(config.get("auto.offset.reset"), Some("earliest"));
    // Optional knobs stay unset.
    assert!(config.get("client.id").is_none());
    assert!(config.get("fetch.min.bytes").is_none());
}

/// The schema advertises `start_from_latest` with a default: omitting
/// it means `false` (earliest offset), not a missing-field error (spec:
/// component-config-honesty).
#[test]
fn omitted_start_from_latest_defaults_to_false() {
    let mut value = base_config();
    value.as_object_mut().unwrap().remove("start_from_latest");
    let config = input_with(value).build_client_config().unwrap();
    assert_eq!(config.get("auto.offset.reset"), Some("earliest"));
}

#[test]
fn kafka_timestamp_conversion_handles_bounds() {
    assert!(KafkaInput::convert_kafka_timestamp(-1).is_none());
    assert_eq!(
        KafkaInput::convert_kafka_timestamp(0),
        Some(SystemTime::UNIX_EPOCH)
    );
    assert!(KafkaInput::convert_kafka_timestamp(1_700_000_000_000).is_some());
    // Very large-but-positive values stay representable.
    assert!(KafkaInput::convert_kafka_timestamp(i64::MAX).is_some());
}

#[test]
fn applicable_positions_filter_by_topic_and_assigned_partition() {
    let input = input_with(serde_json::json!({
        "brokers": ["b"],
        "topics": ["orders", "billing"],
        "consumer_group": "g",
        "start_from_latest": false,
    }));
    let positions = vec![
        arkflow_core::checkpoint::SourcePosition {
            topic: Some("orders".into()),
            partition: 0,
            offset: 1,
        },
        arkflow_core::checkpoint::SourcePosition {
            topic: Some("orders".into()),
            partition: 3,
            offset: 2,
        },
        arkflow_core::checkpoint::SourcePosition {
            topic: Some("other".into()),
            partition: 0,
            offset: 3,
        },
    ];

    // Subscription mode (no explicit assignment): topic filter only.
    let applicable = input.applicable_positions(&positions).unwrap();
    assert_eq!(applicable.len(), 2);

    // Explicit partition mode: only the assigned partition survives.
    *input.assigned_partition.try_write().expect("write guard") = Some(3);
    let applicable = input.applicable_positions(&positions).unwrap();
    assert_eq!(applicable.len(), 1);
    assert_eq!(applicable[0].partition, 3);
}

#[test]
fn merged_restore_assignment_honors_positions_and_start_policy() {
    let restored = arkflow_core::checkpoint::SourcePosition {
        topic: Some("orders".into()),
        partition: 2,
        offset: 42,
    };
    // A checkpointed topic restores its offset; an uncheckpointed topic
    // follows the start_from_latest policy.
    let assignment = KafkaInput::merged_restore_assignment(
        &["orders".to_string(), "billing".to_string()],
        2,
        &[restored],
        false,
    );
    let elements = assignment.elements();
    assert_eq!(elements.len(), 2);
    let orders = elements
        .iter()
        .find(|e| e.topic() == "orders")
        .expect("orders assigned");
    assert_eq!(orders.offset(), rdkafka::Offset::Offset(42));
    let billing = elements
        .iter()
        .find(|e| e.topic() == "billing")
        .expect("billing assigned");
    assert_eq!(billing.offset(), rdkafka::Offset::Beginning);

    let assignment = KafkaInput::merged_restore_assignment(&["orders".to_string()], 2, &[], true);
    let elements = assignment.elements();
    assert_eq!(elements[0].offset(), rdkafka::Offset::End);
}

#[test]
fn transactional_offsets_register_the_consumer_group() {
    let mut value = base_config();
    value["transactional_offsets"] = serde_json::json!(true);
    let input = input_with(value);
    assert!(
        input.txn_metadata.is_some(),
        "transactional offsets must register group metadata"
    );

    let input = input_with(base_config());
    assert!(input.txn_metadata.is_none());
}

/// Header metadata mapping: duplicate keys keep every value (positional
/// suffix) and binary values are lossy-decoded instead of dropped.
#[test]
fn header_metadata_handles_duplicates_and_binary() {
    use rdkafka::message::OwnedHeaders;

    let headers = OwnedHeaders::new()
        .insert(rdkafka::message::Header {
            key: "trace",
            value: Some(&b"abc"[..]),
        })
        .insert(rdkafka::message::Header {
            key: "trace",
            value: Some(&[0xffu8, 0x00][..]),
        })
        .insert(rdkafka::message::Header {
            key: "trace",
            value: Some(&b""[..]),
        });

    let entries = super::header_metadata(&headers);
    assert_eq!(
        entries,
        vec![
            ("header_trace".to_string(), "abc".to_string()),
            ("header_trace_2".to_string(), "\u{fffd}\u{0}".to_string()),
            ("header_trace_3".to_string(), String::new()),
        ]
    );
}

/// Regression: `wait_for_assignment` used to run inside the per-input
/// acknowledgement lock and its consumer read guard, so one partition
/// waiting out a rebalance blocked every sibling acknowledgement — and the
/// consumer read guard blocked the `connect` that installs the
/// reassignment it was waiting for. The wait must poll with SHORT guard
/// acquisitions (guard dropped before sleeping) and stay outside the
/// acknowledgement lock scope.
#[test]
fn assignment_wait_starts_before_the_acknowledgement_lock() {
    let source = include_str!("../kafka.rs");
    let ack_start = source
        .find("async fn ack_with_compensation_wait(")
        .expect("the Kafka acknowledgement exists");
    // Bound the scanned body at the test module: the assertion literals
    // below would otherwise match their own text embedded by
    // `include_str!`.
    let tests_start = source.find("#[cfg(test)]").expect("the test module exists");
    let ack_body = &source[ack_start..tests_start];
    // The old held-guard wait is gone from the acknowledgement path.
    assert!(
        !ack_body.contains("Some(consumer) => self.wait_for_assignment(consumer).await"),
        "the assignment wait must not run while holding the consumer read guard"
    );
    let wait_at = ack_body
        .find("let wait_deadline")
        .expect("the assignment wait loop exists");
    // The read guard is scoped inside one polling iteration.
    let guard_at = ack_body[wait_at..]
        .find("let consumer_guard = self.consumer.read().await")
        .expect("the polling loop takes the consumer read guard");
    let iteration_scope_end = ack_body[wait_at..]
        .find("if assigned_now {")
        .expect("the polling iteration closes before using the verdict");
    assert!(
        guard_at < iteration_scope_end,
        "the read guard must be released before the assignment verdict is used"
    );
    let sleep_at = ack_body[wait_at..]
        .find("tokio::time::sleep")
        .expect("the polling loop sleeps between iterations");
    assert!(
        iteration_scope_end < sleep_at,
        "the consumer read guard must be dropped before the wait sleeps"
    );
    // The whole wait still precedes the acknowledgement lock scope.
    let lock_at = ack_body
        .find("let ack_guard = self.ack_lock.lock().await;")
        .expect("the acknowledgement lock exists");
    assert!(
        wait_at < lock_at,
        "the assignment wait must be outside the acknowledgement lock scope"
    );
}

#[tokio::test]
async fn test_kafka_input_new() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: Some("test-client".to_string()),
        start_from_latest: false,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };

    let input = KafkaInput::new(None, config, None);
    assert!(input.is_ok());
    let input = input.unwrap();
    assert_eq!(input.config.brokers, vec!["localhost:9092".to_string()]);
    assert_eq!(input.config.topics, vec!["test-topic".to_string()]);
    assert_eq!(input.config.consumer_group, "test-group".to_string());
    assert_eq!(input.config.client_id, Some("test-client".to_string()));
    assert!(!input.config.start_from_latest);
    assert!(input.codec.is_none()); // Verify codec is None
}

#[tokio::test]
async fn test_kafka_input_read_not_connected() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: true,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };

    let input = KafkaInput::new(None, config, None).unwrap();
    // Try to read in unconnected state, should return error
    let result = input.read().await;
    assert!(result.is_err());
    match result {
        Err(Error::Connection(msg)) => {
            assert_eq!(msg, "The input is not connected");
        }
        _ => panic!("Expected Connection error"),
    }
}

#[tokio::test]
async fn test_kafka_ack() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: true,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };

    let input = KafkaInput::new(None, config, None).unwrap();
    assert!(input.current_positions().await.unwrap().is_empty());
    let ack = KafkaAck {
        consumer: input.consumer.clone(),
        frontier: input.frontier.clone(),
        ack_lock: input.ack_lock.clone(),
        ack_notify: input.ack_notify.clone(),
        close: input.close.clone(),
        topic: "test-topic".to_string(),
        partition: 0,
        segment_start: 100,
        offset: 100,
        transactional_offsets: false,
    };

    // Acknowledging without a live consumer must fail; treating this as
    // success would advance the in-memory frontier while no broker offset
    // was stored.
    assert!(matches!(
        ack.ack().await,
        Err(Error::Connection(message)) if message.contains("not connected")
    ));
    let positions = input.current_positions().await.unwrap();
    assert!(positions.is_empty());
}

/// Task 3.3: out-of-order acknowledgements expose only the contiguous
/// frontier — an acknowledged offset beyond a gap does not advance the
/// checkpoint position past the unacknowledged records.
#[tokio::test]
async fn out_of_order_acknowledgements_wait_for_the_gap() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: true,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };
    let input = KafkaInput::new(None, config, None).unwrap();
    let frontier = input.frontier.clone();
    // Deliveries 5, 6, 7 (the frontier anchors at the first delivery).
    frontier.anchor_delivery(&SourcePosition {
        topic: Some("test-topic".into()),
        partition: 0,
        offset: 5,
    });
    // The connector-level acknowledgement requires a live broker. The
    // frontier itself remains unit-testable without one.
    assert_eq!(
        frontier.acknowledge(&SourcePosition {
            topic: Some("test-topic".into()),
            partition: 0,
            offset: 8,
        }),
        AckAdvance::Pending { gap: 6 }
    );
    assert_eq!(
        frontier.acknowledge(&SourcePosition {
            topic: Some("test-topic".into()),
            partition: 0,
            offset: 6,
        }),
        AckAdvance::Advanced { next_offset: 6 }
    );
    assert_eq!(
        frontier.acknowledge(&SourcePosition {
            topic: Some("test-topic".into()),
            partition: 0,
            offset: 7,
        }),
        AckAdvance::Advanced { next_offset: 8 }
    );
    assert_eq!(input.current_positions().await.unwrap()[0].offset, 8);
}

/// Task 3.3: restored positions seed the in-memory frontier, so a
/// checkpoint immediately after restore reports the restored cursor.
#[tokio::test]
async fn restored_positions_seed_the_checkpoint_cursor() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: false,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };
    let input = KafkaInput::new(None, config, None).unwrap();
    // Seed directly (restore_positions itself needs a broker for
    // watermark validation); this is exactly what it does on success.
    input.frontier.seed(&[SourcePosition {
        topic: Some("test-topic".into()),
        partition: 3,
        offset: 42,
    }]);
    let positions = input.current_positions().await.unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].partition, 3);
    assert_eq!(positions[0].offset, 42);
    // A new acknowledgement cannot commit without a live consumer.
    let ack = KafkaAck {
        consumer: input.consumer.clone(),
        frontier: input.frontier.clone(),
        ack_lock: input.ack_lock.clone(),
        ack_notify: input.ack_notify.clone(),
        close: input.close.clone(),
        topic: "test-topic".to_string(),
        partition: 3,
        segment_start: 42,
        offset: 42,
        transactional_offsets: false,
    };
    assert!(ack.ack().await.is_err());
    assert_eq!(input.current_positions().await.unwrap()[0].offset, 42);
}

/// A reconnect must rebuild the explicit assignment from the contiguous
/// acknowledged frontier instead of letting `auto.offset.reset` skip the
/// outage window (`latest`) or replay the whole retained log
/// (`earliest`).
#[tokio::test]
async fn reconnect_assignment_uses_the_acknowledged_frontier() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: true,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };
    let input = KafkaInput::new(None, config, None).unwrap();
    input
        .assign_partition(3)
        .expect("explicit partition assignment");
    // Acknowledged progress before the disconnection.
    input.frontier.seed(&[SourcePosition {
        topic: Some("test-topic".into()),
        partition: 3,
        offset: 42,
    }]);
    input.connect().await.unwrap();
    let consumer_guard = input.consumer.read().await;
    let consumer = consumer_guard.as_ref().expect("connected consumer");
    let assignment = consumer.assignment().expect("assignment readable");
    let element = assignment
        .find_partition("test-topic", 3)
        .expect("configured partition assigned");
    assert!(
        matches!(element.offset(), Offset::Offset(42)),
        "the reconnect assignment must resume at the acknowledged frontier, got {:?}",
        element.offset()
    );
}

/// The first connect keeps the configured start: with an empty frontier
/// and `start_from_latest`, the explicit assignment starts at the end —
/// the same semantics the previous `auto.offset.reset` path produced.
#[tokio::test]
async fn first_connect_keeps_configured_start_semantics() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: true,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };
    let input = KafkaInput::new(None, config, None).unwrap();
    input
        .assign_partition(0)
        .expect("explicit partition assignment");
    input.connect().await.unwrap();
    let consumer_guard = input.consumer.read().await;
    let consumer = consumer_guard.as_ref().expect("connected consumer");
    let assignment = consumer.assignment().expect("assignment readable");
    let element = assignment
        .find_partition("test-topic", 0)
        .expect("configured partition assigned");
    assert!(
        matches!(element.offset(), Offset::End),
        "an empty frontier must keep the configured start, got {:?}",
        element.offset()
    );
}

/// Task 3.2: restoring a subset of configured partitions merges the
/// checkpoint into the complete assignment instead of replacing it —
/// omitted partitions keep their configured start.
#[test]
fn merged_restore_assignment_retains_omitted_partitions() {
    let topics = vec!["orders".to_string(), "payments".to_string()];
    let assignment = KafkaInput::merged_restore_assignment(
        &topics,
        2,
        &[
            SourcePosition {
                topic: Some("orders".into()),
                partition: 2,
                offset: 101,
            },
            // A different task's partition must be ignored.
            SourcePosition {
                topic: Some("orders".into()),
                partition: 5,
                offset: 900,
            },
        ],
        false,
    );
    assert_eq!(
        assignment.count(),
        2,
        "every configured topic stays assigned"
    );
    let elements: Vec<(String, i32, Offset)> = assignment
        .elements()
        .iter()
        .map(|element| {
            (
                element.topic().to_string(),
                element.partition(),
                element.offset(),
            )
        })
        .collect();
    let orders = elements
        .iter()
        .find(|(topic, _, _)| topic == "orders")
        .unwrap();
    assert_eq!(orders.1, 2);
    assert_eq!(orders.2, Offset::Offset(101));
    let payments = elements
        .iter()
        .find(|(topic, _, _)| topic == "payments")
        .unwrap();
    assert_eq!(payments.2, Offset::Beginning);

    let latest = KafkaInput::merged_restore_assignment(&topics, 2, &[], true);
    assert!(latest
        .elements()
        .iter()
        .all(|element| element.offset() == Offset::End));
}

#[test]
fn retryable_receive_errors_are_reconnectable() {
    for code in [
        RDKafkaErrorCode::TimedOutQueue,
        RDKafkaErrorCode::Retry,
        RDKafkaErrorCode::UnknownBroker,
        RDKafkaErrorCode::AssignmentLost,
        RDKafkaErrorCode::ReassignmentInProgress,
        RDKafkaErrorCode::InvalidFetchSessionEpoch,
        RDKafkaErrorCode::OffsetNotAvailable,
    ] {
        assert!(KafkaInput::retryable_receive_error(
            &KafkaError::MessageConsumption(code)
        ));
    }
    assert!(!KafkaInput::retryable_receive_error(
        &KafkaError::MessageConsumption(RDKafkaErrorCode::Authentication)
    ));
}

#[test]
fn test_kafka_metadata_api_compatibility() {
    // Test that metadata API imports work correctly
    use arkflow_core::metadata;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    // Create a simple test batch
    let schema = Arc::new(Schema::new(vec![Field::new("data", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(datafusion::arrow::array::StringArray::from(vec![
            "test",
        ]))],
    )
    .unwrap();

    // Test that metadata functions are callable
    let result = metadata::with_source(batch, "kafka");
    assert!(result.is_ok());

    let batch = result.unwrap();
    let result = metadata::with_partition(batch, 0);
    assert!(result.is_ok());

    let batch = result.unwrap();
    let result = metadata::with_offset(batch, 100);
    assert!(result.is_ok());

    let batch = result.unwrap();
    let result = metadata::with_key(batch, b"test-key");
    assert!(result.is_ok());

    let batch = result.unwrap();
    let result = metadata::with_timestamp(batch, std::time::SystemTime::now());
    assert!(result.is_ok());

    let batch = result.unwrap();
    let result = metadata::with_ingest_time(batch, std::time::SystemTime::now());
    assert!(result.is_ok());

    let batch = result.unwrap();
    use std::collections::HashMap;
    let mut ext_meta = HashMap::new();
    ext_meta.insert("topic".to_string(), "test-topic".to_string());
    let result = metadata::with_ext_metadata(batch, &ext_meta);
    assert!(result.is_ok());
}

#[test]
fn rejects_checkpoint_offsets_outside_broker_range() {
    assert!(KafkaInput::validate_checkpoint_offset(9, 10, 20).is_err());
    assert!(KafkaInput::validate_checkpoint_offset(21, 10, 20).is_err());
    assert!(KafkaInput::validate_checkpoint_offset(u64::MAX, 0, i64::MAX).is_err());
    assert_eq!(
        KafkaInput::validate_checkpoint_offset(10, 10, 20).unwrap(),
        10
    );
    assert_eq!(
        KafkaInput::validate_checkpoint_offset(20, 10, 20).unwrap(),
        20
    );
}

#[test]
fn classifies_broker_transport_errors_as_reconnectable() {
    assert!(KafkaInput::retryable_receive_error(&KafkaError::Global(
        RDKafkaErrorCode::AllBrokersDown,
    )));
    assert!(KafkaInput::retryable_receive_error(
        &KafkaError::MessageConsumption(RDKafkaErrorCode::OperationTimedOut,)
    ));
    assert!(!KafkaInput::retryable_receive_error(&KafkaError::Global(
        RDKafkaErrorCode::InvalidArgument,
    )));
}

#[tokio::test]
async fn closing_kafka_wakes_a_frontier_gap_waiter() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: true,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };
    let input = KafkaInput::new(None, config, None).unwrap();
    input.frontier.anchor_delivery(&SourcePosition {
        topic: Some("test-topic".into()),
        partition: 0,
        offset: 0,
    });
    let ack = KafkaAck {
        consumer: input.consumer.clone(),
        frontier: input.frontier.clone(),
        ack_lock: input.ack_lock.clone(),
        ack_notify: input.ack_notify.clone(),
        close: input.close.clone(),
        topic: "test-topic".into(),
        partition: 0,
        segment_start: 1,
        offset: 1,
        transactional_offsets: false,
    };
    let waiter = tokio::spawn(async move { ack.ack().await });
    tokio::task::yield_now().await;
    input.close().await.unwrap();
    let result = waiter.await.unwrap();
    assert!(matches!(result, Err(Error::Connection(message)) if message.contains("not connected")));
}

#[test]
fn test_kafka_disables_auto_offset_store_for_crash_safety() {
    // Phase 0 (add-input-durability): at-least-once crash-safety depends on
    // offsets being stored ONLY inside `KafkaAck::ack()` (which fires after
    // the downstream output confirms the write), never on `recv()`. Verify
    // the consumer config disables rdkafka's automatic offset store.
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: false,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };
    let input = KafkaInput::new(None, config, None).unwrap();
    let client_config = input.build_client_config().unwrap();
    assert_eq!(
        client_config.get("enable.auto.offset.store"),
        Some("false"),
        "auto offset store MUST be disabled so offsets advance only on ack (at-least-once)"
    );
}

/// Regression (spec: 未配置 security 时保持 plaintext): with no
/// `security` block the client config must not carry any security/sasl/ssl
/// property — behaviour is byte-identical to before the field existed.
#[test]
fn test_kafka_input_without_security_sets_no_security_properties() {
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: false,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: None,
    };
    let input = KafkaInput::new(None, config, None).unwrap();
    let client_config = input.build_client_config().unwrap();
    for key in client_config.config_map().keys() {
        assert!(
            !key.starts_with("security.") && !key.starts_with("sasl.") && !key.starts_with("ssl."),
            "unexpected security property without a security block: {key}"
        );
    }
}

/// Spec: 统一安全配置块 + SASL/TLS 装配 — SCRAM over TLS with an inline
/// PEM CA flows from the YAML-shaped config into librdkafka properties.
#[test]
fn test_kafka_input_assembles_sasl_ssl_properties() {
    let ca_pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----";
    let config = KafkaInputConfig {
        transactional_offsets: false,
        brokers: vec!["localhost:9092".to_string()],
        topics: vec!["test-topic".to_string()],
        consumer_group: "test-group".to_string(),
        client_id: None,
        start_from_latest: false,
        fetch_min_bytes: None,
        fetch_max_bytes: None,
        fetch_max_partition_bytes: None,
        fetch_wait_max_ms: None,
        batch_max_rows: None,
        batch_max_bytes: None,
        security: Some(crate::kafka_security::KafkaSecurityConfig {
            protocol: None,
            sasl: Some(crate::kafka_security::SaslConfig {
                mechanism: crate::kafka_security::SaslMechanism::ScramSha256,
                username: Some("alice".to_string()),
                password: Some("secret".to_string()),
            }),
            tls: Some(crate::kafka_security::TlsConfig {
                ca: Some(ca_pem.to_string()),
                cert: None,
                key: None,
                key_password: None,
                insecure_skip_verify: None,
            }),
        }),
    };
    let input = KafkaInput::new(None, config, None).unwrap();
    let client_config = input.build_client_config().unwrap();
    // sasl + tls with no explicit protocol infers sasl_ssl.
    assert_eq!(client_config.get("security.protocol"), Some("sasl_ssl"));
    assert_eq!(client_config.get("sasl.mechanisms"), Some("SCRAM-SHA-256"));
    assert_eq!(client_config.get("sasl.username"), Some("alice"));
    assert_eq!(client_config.get("sasl.password"), Some("secret"));
    assert_eq!(client_config.get("ssl.ca.pem"), Some(ca_pem));
}

/// Spec: 构建期校验与错误语义 — the builder rejects an inconsistent
/// security block before any component is constructed (offline).
#[test]
fn test_kafka_input_builder_rejects_inconsistent_security() {
    let config = serde_json::json!({
        "brokers": ["localhost:9092"],
        "topics": ["t"],
        "consumer_group": "g",
        "start_from_latest": false,
        "security": {"protocol": "sasl_ssl"}
    });
    let err = match KafkaInputBuilder.build(
        None,
        &Some(config),
        None,
        &Resource {
            temporary: HashMap::new(),
            input_names: Default::default(),
        },
    ) {
        Ok(_) => {
            panic!("sasl_ssl without a sasl block must fail at build")
        }
        Err(e) => e,
    };
    assert!(
        err.to_string().contains("security.sasl"),
        "expected the error to name security.sasl, got: {err}"
    );
}

/// Broker-gated integration test (Phase 0, task 1.3): proves a replayable
/// source re-delivers an unacknowledged message after a simulated crash,
/// because `enable.auto.offset.store=false` means the offset only advances
/// inside `KafkaAck::ack()` (which never fires below).
///
/// Skipped unless `ARKFLOW_KAFKA_BROKER` is set. Run with:
/// `cargo test -p arkflow-plugin --lib input::kafka::tests::kafka_redelivers_unacked_after_restart -- --ignored --nocapture`
#[tokio::test]
#[ignore]
async fn kafka_redelivers_unacked_after_restart() {
    use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
    use std::time::Duration;

    let broker = match std::env::var("ARKFLOW_KAFKA_BROKER") {
        Ok(b) => b,
        Err(_) => return, // no broker available — skip
    };
    let topic = std::env::var("ARKFLOW_KAFKA_TOPIC")
        .unwrap_or_else(|_| "arkflow_durability_test".to_string());
    let group = format!("arkflow-dur-test-{}", std::process::id());

    fn cfg(brokers: &str, topics: &str, group: &str) -> KafkaInputConfig {
        KafkaInputConfig {
            transactional_offsets: false,
            brokers: vec![brokers.to_string()],
            topics: vec![topics.to_string()],
            consumer_group: group.to_string(),
            client_id: None,
            start_from_latest: false,
            fetch_min_bytes: None,
            fetch_max_bytes: None,
            fetch_max_partition_bytes: None,
            fetch_wait_max_ms: None,
            batch_max_rows: None,
            batch_max_bytes: None,
            security: None,
        }
    }

    // Produce one message.
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &broker)
        .set("message.timeout.ms", "5000")
        .create()
        .expect("producer create");
    let payload_bytes = b"ping".to_vec();
    producer
        .send(
            FutureRecord::<String, Vec<u8>>::to(&topic).payload(&payload_bytes),
            Duration::from_secs(5),
        )
        .await
        .expect("produce");
    producer.flush(Duration::from_secs(10)).expect("flush");

    // First consumer: read the message, do NOT ack (simulate a crash before
    // the downstream output confirms). The offset is NOT stored.
    let input = KafkaInput::new(None, cfg(&broker, &topic, &group), None).unwrap();
    input.connect().await.unwrap();
    let (_msg, _ack) = input.read().await.expect("first read must succeed");
    drop(input); // crash without acking

    // Reconnect with the same group: the message must be re-delivered.
    let input2 = KafkaInput::new(None, cfg(&broker, &topic, &group), None).unwrap();
    input2.connect().await.unwrap();
    let (_msg2, _ack2) = input2
        .read()
        .await
        .expect("unacked message must be re-delivered after restart (no loss)");
}

// ===== Offline coverage: subscription-mode connect, watermark and
// ack-for-position guards, restore guards, and error classification. =====

fn ack_of(input: &KafkaInput, topic: &str, partition: i32, offset: i64) -> KafkaAck {
    KafkaAck {
        consumer: input.consumer.clone(),
        frontier: input.frontier.clone(),
        ack_lock: input.ack_lock.clone(),
        ack_notify: input.ack_notify.clone(),
        close: input.close.clone(),
        topic: topic.to_string(),
        partition,
        segment_start: offset,
        offset,
        transactional_offsets: false,
    }
}

/// Error classification: cancellation and queue-close variants are
/// reconnectable; production errors and unknown shapes are not.
#[test]
fn retryable_receive_error_classification_is_complete() {
    // Canceled: reconnectable before the code extraction.
    assert!(KafkaInput::retryable_receive_error(&KafkaError::Canceled));
    // ConsumerQueueClose carries a code like the other two variants.
    assert!(KafkaInput::retryable_receive_error(
        &KafkaError::ConsumerQueueClose(RDKafkaErrorCode::AllBrokersDown,)
    ));
    assert!(!KafkaInput::retryable_receive_error(
        &KafkaError::ConsumerQueueClose(RDKafkaErrorCode::Authentication,)
    ));
    // An error shape without an embedded code is never retryable.
    assert!(!KafkaInput::retryable_receive_error(
        &KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull,)
    ));
    // Admin-op errors carry no consumer code either.
    assert!(!KafkaInput::retryable_receive_error(&KafkaError::AdminOp(
        RDKafkaErrorCode::Authentication,
    )));
}

/// Subscription-mode connect is broker-less (librdkafka joins the group
/// in the background); watermark reads flow through the assignment.
#[tokio::test]
async fn connect_subscribe_mode_reads_watermarks_and_closes() {
    let input = input_with(base_config());

    // Before connect: watermark reports the missing consumer.
    let err = input.watermark_partitions().await.unwrap_err();
    assert!(err.to_string().contains("not connected"), "got: {err}");

    input
        .connect()
        .await
        .expect("subscribe-mode connect is offline");
    // The group assignment is still empty (no broker) — the partition
    // list comes back empty rather than erroring.
    let partitions = input.watermark_partitions().await.unwrap();
    assert!(partitions.is_empty());

    // The assignment probe agrees the partition is not ours yet.
    {
        let consumer_guard = input.consumer.read().await;
        let consumer = consumer_guard.as_ref().expect("connected consumer");
        assert!(!KafkaAck::partition_assigned(consumer, "orders", 0));
    }

    // close() unassigns the live consumer without an error.
    input.close().await.unwrap();
    // A read after close reports the missing consumer again.
    match input.read().await {
        Err(e) => assert!(e.to_string().contains("not connected")),
        Ok(_) => panic!("a closed input cannot read"),
    }
}

/// Explicit-partition watermarks map every configured topic to the one
/// assigned partition, without touching the consumer at all.
#[tokio::test]
async fn watermark_partitions_with_an_explicit_assignment_maps_topics() {
    let input = input_with(serde_json::json!({
        "brokers": ["127.0.0.1:9092"],
        "topics": ["orders", "billing"],
        "consumer_group": "g",
        "start_from_latest": false,
    }));
    input.assign_partition(3).unwrap();
    let partitions = input.watermark_partitions().await.unwrap();
    let mut named: Vec<(Option<String>, u32)> = partitions
        .into_iter()
        .map(|p| (p.topic.clone(), p.partition))
        .collect();
    named.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        named,
        vec![
            (Some("billing".to_string()), 3),
            (Some("orders".to_string()), 3),
        ]
    );
}

/// `ack_for_position` guards: zero offsets, foreign topics and foreign
/// partitions decline (None); matching positions hand back an ack; a
/// missing topic or an out-of-i64 offset is a named error.
#[tokio::test]
async fn ack_for_position_guards_and_anchors() {
    let input = input_with(serde_json::json!({
        "brokers": ["127.0.0.1:9092"],
        "topics": ["orders"],
        "consumer_group": "g",
        "start_from_latest": false,
    }));
    // Zero offset: nothing to acknowledge.
    assert!(input
        .ack_for_position(&SourcePosition {
            topic: Some("orders".into()),
            partition: 0,
            offset: 0,
        })
        .await
        .unwrap()
        .is_none());
    // A topic this input is not subscribed to is not ours to ack.
    assert!(input
        .ack_for_position(&SourcePosition {
            topic: Some("other".into()),
            partition: 0,
            offset: 7,
        })
        .await
        .unwrap()
        .is_none());
    // Explicit-partition mode declines other partitions.
    input.assign_partition(1).unwrap();
    assert!(input
        .ack_for_position(&SourcePosition {
            topic: Some("orders".into()),
            partition: 5,
            offset: 7,
        })
        .await
        .unwrap()
        .is_none());
    // Matching topic+partition: an ack comes back anchored at the
    // record offset (checkpoint positions are exclusive).
    assert!(input
        .ack_for_position(&SourcePosition {
            topic: Some("orders".into()),
            partition: 1,
            offset: 9,
        })
        .await
        .unwrap()
        .is_some());
    // A position without a topic is filtered by the configured-topic
    // guard above (which requires Some(topic)); it declines instead of
    // reaching the missing-topic error.
    assert!(input
        .ack_for_position(&SourcePosition {
            topic: None,
            partition: 1,
            offset: 9,
        })
        .await
        .unwrap()
        .is_none());
    // An offset that does not fit i64 cannot become a record offset.
    let err = match input
        .ack_for_position(&SourcePosition {
            topic: Some("orders".into()),
            partition: 1,
            offset: u64::MAX,
        })
        .await
    {
        Err(e) => e,
        Ok(_) => panic!("an out-of-i64 offset cannot yield an ack"),
    };
    assert!(err.to_string().contains("exceeds i64"), "got: {err}");
}

/// restore_positions before connect is a hard error; an empty
/// checkpoint is a no-op in both assignment modes.
#[tokio::test]
async fn restore_positions_requires_connect_and_accepts_empty_checkpoints() {
    let input = input_with(base_config());
    let err = input.restore_positions(&[]).await.unwrap_err();
    assert!(err.to_string().contains("before connect"), "got: {err}");

    // Subscription mode: empty applicable set → no seeks, frontier seeded.
    input.connect().await.unwrap();
    input.restore_positions(&[]).await.unwrap();
    assert!(input.current_positions().await.unwrap().is_empty());
    input.close().await.unwrap();

    // Explicit-partition mode: the complete configured assignment is
    // re-applied even with an empty checkpoint.
    let input = input_with(base_config());
    input.assign_partition(0).unwrap();
    input.connect().await.unwrap();
    input.restore_positions(&[]).await.unwrap();
    input.close().await.unwrap();
}

/// A checkpoint whose watermarks cannot be fetched (broker-less connect)
/// fails the restore — keeping the previous valid checkpoint selected.
#[tokio::test]
async fn restore_positions_surfaces_watermark_failures() {
    let input = input_with(base_config());
    input.connect().await.unwrap();
    let err = input
        .restore_positions(&[SourcePosition {
            topic: Some("orders".into()),
            partition: 0,
            offset: 5,
        }])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("fetch Kafka watermarks"),
        "got: {err}"
    );
    input.close().await.unwrap();
}

/// Partition assignment is rejected for L3 (transactional offsets)
/// inputs; partitioning support is advertised.
#[test]
fn assign_partition_is_rejected_for_transactional_offsets() {
    let mut value = base_config();
    value["transactional_offsets"] = serde_json::json!(true);
    let input = input_with(value);
    let err = input.assign_partition(0).unwrap_err();
    assert!(
        err.to_string().contains("requires subscribe mode"),
        "got: {err}"
    );
    assert!(input.supports_partitioning());

    let plain = input_with(base_config());
    plain.assign_partition(7).unwrap();
    assert!(plain.supports_partitioning());
}

/// Compensation without a live consumer is an explicit retryable error
/// (reaching the broker store requires the frontier to stand at the
/// ack's next offset — the state undo actually compensates).
#[tokio::test]
async fn undo_without_a_consumer_is_retryable() {
    let input = input_with(base_config());
    input.frontier.seed(&[SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 42,
    }]);
    let ack = ack_of(&input, "orders", 0, 41);
    let err = ack.undo().await.unwrap_err();
    assert!(
        err.to_string().contains("compensation is retryable"),
        "got: {err}"
    );
    // An unacknowledged delivery (empty frontier) has nothing to
    // compensate: undo is a no-op success, not a consumer error.
    let input = input_with(base_config());
    let ack = ack_of(&input, "orders", 0, 41);
    ack.undo().await.expect("nothing to compensate");
}

/// Inject a broker-commit failure *after* changing the local-store fixture.
/// The real KafkaAck forward path must reject both the same and later
/// segment. A replacement may reconnect, but only the matching undo may
/// clear the fence. No external Kafka server is needed for this fixture.
#[tokio::test]
async fn failed_compensation_survives_reconnect_and_blocks_forward_acks_until_replay() {
    let input = input_with(base_config());
    input.assign_partition(0).unwrap();
    input.connect().await.unwrap();
    let pos = |offset| SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset,
    };
    input.frontier.anchor_delivery(&pos(0));
    assert_eq!(
        input.frontier.acknowledge(&pos(1)),
        AckAdvance::Advanced { next_offset: 1 }
    );
    input.frontier.anchor_delivery(&pos(1));
    let first = ack_of(&input, "orders", 0, 0);
    let later = ack_of(&input, "orders", 0, 1);

    let local = Arc::new(std::sync::atomic::AtomicI64::new(1));
    let broker = Arc::new(std::sync::atomic::AtomicI64::new(1));
    let error = first
        .undo_with({
            let local = local.clone();
            move |ack, consumer| {
                assert!(consumer.is_some());
                local.store(ack.segment_start, Ordering::SeqCst);
                Err(Error::Process("injected rewind commit failure".into()))
            }
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("injected rewind commit failure"));
    assert_eq!(local.load(Ordering::SeqCst), 0);
    assert_eq!(broker.load(Ordering::SeqCst), 1);
    assert!(input.current_positions().await.is_err());
    for ack in [&first, &later] {
        let error = tokio::time::timeout(Duration::from_secs(3), ack.ack())
            .await
            .expect("pending compensation rejects promptly")
            .unwrap_err();
        assert!(
            error.to_string().contains("pending compensation"),
            "{error}"
        );
    }

    // Replacing the consumer does not drop the pending state.
    let old = input
        .consumer
        .read()
        .await
        .as_ref()
        .unwrap()
        .context()
        .clone();
    input.connect().await.unwrap();
    let replacement = input
        .consumer
        .read()
        .await
        .as_ref()
        .unwrap()
        .context()
        .clone();
    assert!(!Arc::ptr_eq(&old, &replacement));
    assert!(later
        .ack()
        .await
        .unwrap_err()
        .to_string()
        .contains("pending compensation"));
    assert!(later
        .undo()
        .await
        .unwrap_err()
        .to_string()
        .contains("different segment"));

    first
        .undo_with({
            let local = local.clone();
            let broker = broker.clone();
            move |ack, consumer| {
                assert!(Arc::ptr_eq(consumer.unwrap().context(), &replacement));
                local.store(ack.segment_start, Ordering::SeqCst);
                broker.store(ack.segment_start, Ordering::SeqCst);
                Ok(())
            }
        })
        .await
        .expect("retry matching compensation");
    assert!(input.ack_lock.lock().await.is_empty());
    assert_eq!(local.load(Ordering::SeqCst), 0);
    assert_eq!(broker.load(Ordering::SeqCst), 0);
    assert_eq!(input.current_positions().await.unwrap()[0].offset, 0);

    // Once the fence clears, the later delivery is still held at the
    // rewound contiguous frontier until the original record is replayed.
    {
        let guard = input.consumer.read().await;
        assert!(KafkaAck::partition_assigned(
            guard.as_ref().unwrap(),
            "orders",
            0
        ));
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), later.ack())
            .await
            .is_err(),
        "later ack cannot overtake replay"
    );
    assert_eq!(input.current_positions().await.unwrap()[0].offset, 0);
    assert_eq!(
        input.frontier.acknowledge(&pos(1)),
        AckAdvance::Advanced { next_offset: 2 },
        "the later ack really reached the gap, and the replay closed it"
    );
    input.close().await.unwrap();
}

/// On a single-thread runtime a sleeping blocking client must not stop
/// timers, and aborting the awaiting caller must not release either guard
/// before the broker result and frontier rewind have been applied.
#[tokio::test]
async fn cancelled_undo_keeps_guards_until_blocking_compensation_finishes() {
    let input = Arc::new(input_with(base_config()));
    input.assign_partition(0).unwrap();
    input.connect().await.unwrap();
    input.frontier.anchor_delivery(&SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 0,
    });
    input.frontier.acknowledge(&SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 1,
    });
    let ack = ack_of(&input, "orders", 0, 0);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let task = tokio::spawn(async move {
        ack.undo_with(move |_, consumer| {
            assert!(consumer.is_some());
            started_tx.send(()).unwrap();
            release_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("fixture release");
            Ok(())
        })
        .await
    });
    tokio::time::timeout(Duration::from_secs(3), started_rx)
        .await
        .unwrap()
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(
        input.ack_lock.try_lock().is_err(),
        "ack guard belongs to worker"
    );
    assert!(
        input.consumer.try_write().is_err(),
        "consumer guard belongs to worker"
    );

    let mut replacement = tokio::spawn({
        let input = input.clone();
        async move { input.connect().await }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut replacement)
            .await
            .is_err(),
        "connect cannot replace consumer while the detached rewind runs"
    );
    release_tx.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(10), replacement)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(input.current_positions().await.unwrap()[0].offset, 0);
    assert!(input.ack_lock.lock().await.is_empty());
    input.close().await.unwrap();
}

/// Spec "配对输入的 undo 不触 store_offset": with
/// `transactional_offsets` the undo compensates purely in memory — it
/// never touches the consumer (there is none here) and still rewinds
/// the frontier so the record is redelivered. The broker group offset
/// only ever moves inside the paired output's transaction.
#[tokio::test]
async fn undo_with_transactional_offsets_only_rewinds_the_frontier() {
    let mut value = base_config();
    // A unique group keeps the process-global pairing registry clean.
    value["consumer_group"] = serde_json::json!(format!("undo-txn-{}", std::process::id()));
    value["transactional_offsets"] = serde_json::json!(true);
    let input = input_with(value);
    let committer_claim = std::sync::Arc::new(());
    crate::kafka_txn::declare_offset_committer(&input.config.consumer_group, &committer_claim);
    // The acknowledged frontier stands at the ack's next offset.
    input.frontier.seed(&[SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 42,
    }]);
    let ack = KafkaAck {
        consumer: input.consumer.clone(),
        frontier: input.frontier.clone(),
        ack_lock: input.ack_lock.clone(),
        ack_notify: input.ack_notify.clone(),
        close: input.close.clone(),
        topic: "orders".to_string(),
        partition: 0,
        segment_start: 41,
        offset: 41,
        transactional_offsets: true,
    };
    // No consumer is connected: a store_offset path would fail here
    // with the retryable error — the L3 branch must succeed regardless.
    ack.undo()
        .await
        .expect("L3 undo compensates in memory only");
    let positions = input.current_positions().await.unwrap();
    assert_eq!(
        positions.len(),
        1,
        "the frontier still tracks the partition"
    );
    assert_eq!(
        positions[0].offset, 41,
        "the frontier rewound by one record"
    );
}

/// The frontier registered for an L3 input is the input's own instance
/// — the one its acknowledgements advance (the output clamps against
/// exactly this object).
#[test]
fn transactional_offsets_register_the_inputs_own_frontier() {
    let mut value = base_config();
    value["consumer_group"] = serde_json::json!(format!("frontier-reg-{}", std::process::id()));
    value["transactional_offsets"] = serde_json::json!(true);
    let input = input_with(value);
    let committer_claim = std::sync::Arc::new(());
    crate::kafka_txn::declare_offset_committer(&input.config.consumer_group, &committer_claim);
    let registered = crate::kafka_txn::group_frontier(&input.config.consumer_group)
        .expect("transactional input registers its frontier");
    assert!(
        Arc::ptr_eq(&registered, &input.frontier),
        "the registry must carry the frontier instance the acks advance"
    );
}

/// The builder rejects malformed configurations up front.
#[test]
fn builder_rejects_malformed_configs() {
    let missing = match KafkaInputBuilder.build(
        None,
        &None,
        None,
        &Resource {
            temporary: HashMap::new(),
            input_names: Default::default(),
        },
    ) {
        Err(e) => e,
        Ok(_) => panic!("a missing config must be rejected"),
    };
    assert!(
        missing.to_string().to_lowercase().contains("kafka input"),
        "got: {missing}"
    );

    let malformed = match KafkaInputBuilder.build(
        None,
        &Some(serde_json::json!({"unexpected": true})),
        None,
        &Resource {
            temporary: HashMap::new(),
            input_names: Default::default(),
        },
    ) {
        Err(e) => e,
        Ok(_) => panic!("a malformed config must be rejected"),
    };
    assert!(
        malformed.to_string().to_lowercase().contains("kafka input"),
        "got: {malformed}"
    );
}

/// The builder hands back a working input for a valid configuration.
#[test]
fn builder_accepts_a_valid_config() {
    let built = KafkaInputBuilder.build(
        None,
        &Some(base_config()),
        None,
        &Resource {
            temporary: HashMap::new(),
            input_names: Default::default(),
        },
    );
    assert!(built.is_ok(), "a valid config must build");
}

/// A consumer that librdkafka refuses to construct surfaces as a
/// connection error at connect time (empty `group.id` is rejected by
/// the client, offline).
#[tokio::test]
async fn connect_maps_consumer_creation_failures() {
    let input = input_with(serde_json::json!({
        "brokers": ["127.0.0.1:9092"],
        "topics": ["orders"],
        "consumer_group": "",
        "start_from_latest": false,
    }));
    match input.connect().await {
        Err(e) => assert!(
            e.to_string().contains("Unable to create a Kafka consumer"),
            "got: {e}"
        ),
        Ok(()) => panic!("an empty group id must fail consumer creation"),
    }
}

// ===== Batch read machinery (spec: kafka-input-batching) =====

use std::collections::VecDeque;

fn claimed_record(
    topic: &str,
    partition: i32,
    offset: i64,
    payload: &[u8],
    key: Option<&[u8]>,
) -> ClaimedRecord {
    ClaimedRecord {
        payload: payload.to_vec(),
        topic: topic.to_string(),
        partition,
        offset,
        key: key.map(<[u8]>::to_vec),
        timestamp: Some(SystemTime::UNIX_EPOCH),
        ext: vec![
            ("topic".to_string(), topic.to_string()),
            ("header_trace".to_string(), format!("v{offset}")),
        ],
    }
}

/// A cancelled read may already have claimed a leading tombstone. Keep the
/// detached ACK behind its normal lock until the next clean read is ready.
#[tokio::test]
async fn direct_read_does_not_overtake_a_detached_tombstone() {
    let mut config = base_config();
    config["consumer_group"] = serde_json::json!("detached-marker");
    config["transactional_offsets"] = serde_json::json!(true);
    let input = input_with(config);
    // Manual assignment is only for this offline fixture: no bootstrap
    // brokers and no group coordinator, but the production KafkaAck runs.
    let consumer: StreamConsumer = ClientConfig::new()
        .set("group.id", "detached-marker")
        .set("enable.auto.commit", "false")
        .create_with_context(ConsumerEpoch::default())
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition("orders", 0);
    consumer.assign(&assignment).unwrap();
    let owner = direct::Generation::capture(&consumer);
    let context = consumer.context().clone();
    *input.consumer.write().await = Some(consumer);

    let held = input.ack_lock.lock().await;
    input.settle_tombstone(
        TombstoneSite {
            topic: "orders".into(),
            partition: 0,
            offset: 0,
        },
        &context,
    );
    let row = SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 1,
    };
    input.frontier.anchor_delivery(&row);
    let segments = [AckSegment {
        topic: "orders".into(),
        partition: 0,
        first: 1,
        last: 1,
    }];
    let fences = owner.take_tombstones(&segments);
    let ready = tombstones::wait(&fences, &input.close);
    tokio::pin!(ready);
    assert!(futures::poll!(&mut ready).is_pending());
    assert!(!input.frontier.is_next_delivery(&row, 1));
    assert_eq!(input.frontier.next_offset_of(Some("orders"), 0), Some(0));

    drop(held);
    tokio::time::timeout(Duration::from_secs(2), ready)
        .await
        .unwrap()
        .unwrap();
    assert!(input.frontier.is_next_delivery(&row, 1));
    assert_eq!(input.frontier.next_offset_of(Some("orders"), 0), Some(1));
    input.close().await.unwrap();
}

#[test]
fn direct_offsets_reject_reordered_duplicate_foreign_or_invalid_claims() {
    let row = |partition, offset| claimed_record("orders", partition, offset, b"x", None);
    assert!(direct::ordered(
        &[row(0, 1), row(1, 5), row(0, 3)],
        "orders"
    ));
    assert!(!direct::ordered(&[], "orders"));
    for invalid in [
        vec![row(0, 2), row(0, 1)],
        vec![row(0, 2), row(0, 2)],
        vec![row(0, -1)],
        vec![row(-1, 5)],
        vec![row(0, i64::MAX)],
        vec![claimed_record("other", 0, 1, b"x", None)],
    ] {
        assert!(!direct::ordered(&invalid, "orders"));
    }
}

#[test]
fn direct_offsets_disable_consumer_group_autocommit_only_for_transactional_inputs() {
    let mut normal = base_config();
    assert!(input_with(normal.clone())
        .build_client_config()
        .unwrap()
        .get("enable.auto.commit")
        .is_none());
    normal["transactional_offsets"] = serde_json::json!(true);
    normal["consumer_group"] = serde_json::json!("direct-autocommit");
    let config = input_with(normal).build_client_config().unwrap();
    assert_eq!(config.get("enable.auto.commit"), Some("false"));
    assert_eq!(config.get("enable.auto.offset.store"), Some("false"));
}

/// The drain aggregates buffered messages up to the row bound and stops
/// with `Complete`; a single unclaimed queue is a one-record batch.
#[test]
fn drain_aggregates_up_to_the_row_bound() {
    let source = |offsets: &[i64]| {
        let mut pending: VecDeque<Result<Claim, KafkaError>> = offsets
            .iter()
            .map(|o| Ok(Claim::Data(claimed_record("t", 0, *o, b"x", None))))
            .collect();
        move || pending.pop_front()
    };

    let (records, stop) = KafkaInput::drain_records(
        claimed_record("t", 0, 1, b"x", None),
        3,
        u64::MAX,
        source(&[2, 3, 4, 5]),
        |_, _| {},
    )
    .unwrap();
    assert_eq!(
        records.iter().map(|r| r.offset).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(stop, DrainStop::Complete);

    let (records, stop) = KafkaInput::drain_records(
        claimed_record("t", 0, 1, b"x", None),
        1024,
        u64::MAX,
        source(&[]),
        |_, _| {},
    )
    .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(stop, DrainStop::QueueEmpty);
}

/// The byte bound stops the drain even when the row bound would allow
/// more (payloads of 10 bytes, bound 25 → three records accumulate 30).
#[test]
fn drain_stops_at_the_byte_bound() {
    let mut pending: VecDeque<Result<Claim, KafkaError>> = (2..=6)
        .map(|o| Ok(Claim::Data(claimed_record("t", 0, o, &[0u8; 10], None))))
        .collect();
    let (records, stop) = KafkaInput::drain_records(
        claimed_record("t", 0, 1, &[0u8; 10], None),
        1024,
        25,
        move || pending.pop_front(),
        |_, _| {},
    )
    .unwrap();
    assert_eq!(records.len(), 3, "bytes 10+10+10=30 crosses the 25 bound");
    assert_eq!(stop, DrainStop::Complete);
}

/// Tombstones inside the drain are handed to the settlement callback and
/// never join the data batch; a retryable receive error keeps every
/// already-claimed record; a fatal error propagates.
#[test]
fn drain_settles_tombstones_and_classifies_errors() {
    let mut settled = Vec::new();
    let mut pending: VecDeque<Result<Claim, KafkaError>> = VecDeque::from(vec![
        Ok(Claim::Data(claimed_record("t", 0, 2, b"x", None))),
        Ok(Claim::Tombstone(TombstoneSite {
            topic: "t".into(),
            partition: 0,
            offset: 3,
        })),
        Ok(Claim::Data(claimed_record("t", 0, 4, b"x", None))),
        Ok(Claim::Tombstone(TombstoneSite {
            topic: "t".into(),
            partition: 0,
            offset: 5,
        })),
    ]);
    let (records, stop) = KafkaInput::drain_records(
        claimed_record("t", 0, 1, b"x", None),
        1024,
        u64::MAX,
        move || pending.pop_front(),
        |site, earlier| {
            settled.push((
                site.offset,
                earlier.iter().map(|r| r.offset).collect::<Vec<_>>(),
            ));
        },
    )
    .unwrap();
    assert_eq!(
        records.iter().map(|r| r.offset).collect::<Vec<_>>(),
        [1, 2, 4]
    );
    assert_eq!(stop, DrainStop::QueueEmpty);
    assert_eq!(settled, [(3, vec![1, 2]), (5, vec![4])]);

    let mut retryable: VecDeque<Result<Claim, KafkaError>> = VecDeque::from(vec![
        Ok(Claim::Data(claimed_record("t", 0, 2, b"x", None))),
        Err(KafkaError::MessageConsumption(
            RDKafkaErrorCode::AllBrokersDown,
        )),
    ]);
    let (records, stop) = KafkaInput::drain_records(
        claimed_record("t", 0, 1, b"x", None),
        1024,
        u64::MAX,
        move || retryable.pop_front(),
        |_, _| {},
    )
    .unwrap();
    assert_eq!(records.len(), 2, "claimed records survive a reconnect");
    assert_eq!(stop, DrainStop::Reconnect);

    let mut fatal: VecDeque<Result<Claim, KafkaError>> = VecDeque::from(vec![Err(
        KafkaError::MessageConsumption(RDKafkaErrorCode::Authentication),
    )]);
    assert!(KafkaInput::drain_records(
        claimed_record("t", 0, 1, b"x", None),
        1024,
        u64::MAX,
        move || fatal.pop_front(),
        |_, _| {},
    )
    .is_err());
}

/// After a drain saw a retryable disconnect, the reconnect probe gives
/// buffered messages one non-blocking chance first (tombstones settle out
/// of band), surfaces `Err(retryable)` on another receive error, and
/// reports `Ok(None)` — the "queue drained, surface the reconnect" point —
/// once nothing is buffered.
#[test]
fn pending_reconnect_probe_yields_buffered_first_then_none() {
    let mut buffered: VecDeque<Result<Claim, KafkaError>> = VecDeque::from(vec![
        Ok(Claim::Tombstone(TombstoneSite {
            topic: "t".to_string(),
            partition: 0,
            offset: 2,
        })),
        Ok(Claim::Data(claimed_record("t", 0, 3, b"x", None))),
    ]);
    let settled = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let sink = settled.clone();
    let first = KafkaInput::pending_reconnect_first(
        move || buffered.pop_front(),
        move |site| sink.borrow_mut().push(site.offset),
    )
    .unwrap();
    assert_eq!(first.unwrap().offset, 3, "buffered data comes out first");
    assert_eq!(*settled.borrow(), [2], "tombstones settle out of band");

    let mut empty: VecDeque<Result<Claim, KafkaError>> = VecDeque::new();
    assert!(
        KafkaInput::pending_reconnect_first(move || empty.pop_front(), |_| {})
            .unwrap()
            .is_none(),
        "an empty queue is the reconnect surfacing point"
    );

    let mut errored: VecDeque<Result<Claim, KafkaError>> = VecDeque::from(vec![Err(
        KafkaError::MessageConsumption(RDKafkaErrorCode::AllBrokersDown),
    )]);
    assert!(KafkaInput::pending_reconnect_first(move || errored.pop_front(), |_| {}).is_err());
}

/// Segments group per (topic, partition) in first-seen order with
/// min/max offsets, so one partition never splits across two segments.
#[test]
fn segments_group_per_partition_in_first_seen_order() {
    let records = vec![
        claimed_record("t", 0, 5, b"x", None),
        claimed_record("t", 0, 6, b"x", None),
        claimed_record("t", 1, 9, b"x", None),
        claimed_record("u", 0, 100, b"x", None),
        claimed_record("t", 0, 7, b"x", None),
    ];
    let segments = KafkaInput::group_ack_segments(&records);
    let shape: Vec<(&str, i32, i64, i64)> = segments
        .iter()
        .map(|s| (s.topic.as_str(), s.partition, s.first, s.last))
        .collect();
    assert_eq!(shape, [("t", 0, 5, 7), ("t", 1, 9, 9), ("u", 0, 100, 100)]);
}

#[tokio::test]
async fn decode_and_attach_aligns_fast_path_per_row() {
    let input = input_with(base_config());
    let records = vec![
        claimed_record("orders", 0, 10, b"a", Some(b"k1")),
        claimed_record("orders", 0, 11, b"b", None),
        claimed_record("orders", 1, 20, b"c", Some(b"k3")),
    ];
    let batch = input.decode_and_attach(&records).await.unwrap();
    assert_eq!(batch.num_rows(), 3);

    use datafusion::arrow::array::{
        Array as _, BinaryArray, MapArray, StringArray, UInt32Array, UInt64Array,
    };
    let offsets = batch
        .column_by_name("__meta_offset")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(offsets.values(), &[10, 11, 20]);
    let partitions = batch
        .column_by_name("__meta_partition")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    assert_eq!(partitions.values(), &[0, 0, 1]);
    let keys = batch
        .column_by_name("__meta_key")
        .unwrap()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(keys.value(0), b"k1");
    assert!(keys.is_null(1));
    assert_eq!(keys.value(2), b"k3");

    let ext = batch
        .column_by_name("__meta_ext")
        .unwrap()
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap();
    for (row, offset) in [10i64, 11, 20].iter().enumerate() {
        let entries = ext.value(row);
        let keys = entries
            .column_by_name("key")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let values = entries
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let map: Vec<(&str, &str)> = (0..entries.len())
            .map(|i| (keys.value(i), values.value(i)))
            .collect();
        assert_eq!(
            map,
            vec![("topic", "orders"), ("header_trace", &format!("v{offset}"))],
            "row {row}"
        );
    }
}

/// A codec that expands one payload into two rows trips the fast path's
/// row-count check; the fallback re-decodes per payload so every row
/// still carries its own message's offsets.
struct RowDoublingCodec;

#[async_trait]
impl arkflow_core::codec::Encoder for RowDoublingCodec {
    async fn encode(&self, _messages: MessageBatch) -> Result<Vec<Bytes>, Error> {
        Err(Error::Process("test codec does not encode".into()))
    }
}

#[async_trait]
impl arkflow_core::codec::Decoder for RowDoublingCodec {
    async fn decode(&self, payloads: Vec<Bytes>) -> Result<MessageBatch, Error> {
        let doubled: Vec<Bytes> = payloads
            .iter()
            .flat_map(|p| [p.clone(), p.clone()])
            .collect();
        MessageBatch::new_binary(doubled)
    }
}

/// A codec that drops payloads not starting with `b` (skip-mode shape):
/// the batch decode yields fewer rows than payloads, and the per-payload
/// fallback drops exactly the skipped payloads while keeping alignment.
struct OddOnlyCodec;

#[async_trait]
impl arkflow_core::codec::Encoder for OddOnlyCodec {
    async fn encode(&self, _messages: MessageBatch) -> Result<Vec<Bytes>, Error> {
        Err(Error::Process("test codec does not encode".into()))
    }
}

#[async_trait]
impl arkflow_core::codec::Decoder for OddOnlyCodec {
    async fn decode(&self, payloads: Vec<Bytes>) -> Result<MessageBatch, Error> {
        let kept: Vec<Bytes> = payloads
            .iter()
            .filter(|payload| payload.first() == Some(&b'b'))
            .cloned()
            .collect();
        MessageBatch::new_binary(kept)
    }
}

fn input_with_codec(codec: Arc<dyn Codec>) -> KafkaInput {
    KafkaInput::new(None, config_from_json(base_config()), Some(codec)).unwrap()
}

#[tokio::test]
async fn decode_and_attach_fallback_maps_rows_to_their_payload() {
    let input = input_with_codec(Arc::new(RowDoublingCodec));
    let records = vec![
        claimed_record("orders", 0, 10, b"a", None),
        claimed_record("orders", 0, 11, b"b", None),
    ];
    let batch = input.decode_and_attach(&records).await.unwrap();
    assert_eq!(batch.num_rows(), 4);
    let offsets = batch
        .column_by_name("__meta_offset")
        .unwrap()
        .as_any()
        .downcast_ref::<datafusion::arrow::array::UInt64Array>()
        .unwrap();
    assert_eq!(offsets.values(), &[10, 10, 11, 11]);
}

#[tokio::test]
async fn decode_and_attach_fallback_skipped_payload_keeps_alignment() {
    let input = input_with_codec(Arc::new(OddOnlyCodec));
    let records = vec![
        claimed_record("orders", 0, 10, b"a", None),
        claimed_record("orders", 0, 11, b"b", None),
        claimed_record("orders", 0, 12, b"c", None),
    ];
    let batch = input.decode_and_attach(&records).await.unwrap();
    assert_eq!(batch.num_rows(), 1, "only the odd-indexed payload survives");
    let offsets = batch
        .column_by_name("__meta_offset")
        .unwrap()
        .as_any()
        .downcast_ref::<datafusion::arrow::array::UInt64Array>()
        .unwrap();
    assert_eq!(offsets.values(), &[11]);
}

/// Cancellation safety (structural): the drain engine must stay a
/// synchronous function — an `async fn` here could suspend between the
/// first claim and the batch return, and the engine's select! would drop
/// the claimed messages. The read loop must probe with `now_or_never`.
#[test]
fn drain_engine_is_synchronous_and_probes_non_blocking() {
    // Bound the scan at the test module: the assertion literals below
    // would otherwise match their own text embedded by `include_str!`.
    let source = include_str!("../kafka.rs");
    let (head, _) = source
        .split_once("#[cfg(test)]")
        .expect("the test module exists");
    assert!(
        !head.contains("async fn drain_records"),
        "drain_records must stay non-async (cancellation-safety contract)"
    );
    assert!(head.contains("fn drain_records("));
    assert!(
        head.contains("stream.next().now_or_never()"),
        "the drain must probe the consumer's queue non-blockingly"
    );
}

/// L3 undo rewinds the frontier to the segment's FIRST offset — the
/// whole batch is one delivery unit and must be redelivered together.
#[tokio::test]
async fn undo_rewinds_the_whole_segment_frontier() {
    let mut value = base_config();
    value["consumer_group"] = serde_json::json!(format!("segment-undo-{}", std::process::id()));
    value["transactional_offsets"] = serde_json::json!(true);
    let input = input_with(value);
    let committer_claim = std::sync::Arc::new(());
    crate::kafka_txn::declare_offset_committer(&input.config.consumer_group, &committer_claim);
    // The acknowledged frontier stands at the segment's next offset (8).
    input.frontier.seed(&[SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 8,
    }]);
    let ack = KafkaAck {
        consumer: input.consumer.clone(),
        frontier: input.frontier.clone(),
        ack_lock: input.ack_lock.clone(),
        ack_notify: input.ack_notify.clone(),
        close: input.close.clone(),
        topic: "orders".to_string(),
        partition: 0,
        segment_start: 5,
        offset: 7,
        transactional_offsets: true,
    };
    ack.undo().await.expect("L3 undo compensates in memory");
    let positions = input.current_positions().await.unwrap();
    assert_eq!(positions[0].offset, 5, "the whole segment replays");
}

/// Segment ack semantics against the frontier: anchoring at the segment
/// start and acknowledging every offset advances the contiguous frontier
/// exactly as per-message acknowledgements would.
#[test]
fn segment_acknowledgement_advances_like_per_message_acks() {
    let input = input_with(base_config());
    let frontier = &input.frontier;
    frontier.anchor_delivery(&SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 5,
    });
    for next_offset in [6u64, 7, 8] {
        assert_eq!(
            frontier.acknowledge(&SourcePosition {
                topic: Some("orders".into()),
                partition: 0,
                offset: next_offset,
            }),
            AckAdvance::Advanced { next_offset }
        );
    }
    let positions = futures::executor::block_on(input.current_positions()).unwrap();
    assert_eq!(positions[0].offset, 8);
}

/// Batch bounds resolution: defaults, and sub-1 values clamp to 1.
#[test]
fn batch_bounds_default_and_clamp() {
    let plain = input_with(base_config());
    assert_eq!(plain.batch_max_rows, DEFAULT_BATCH_MAX_ROWS as usize);
    assert_eq!(plain.batch_max_bytes, DEFAULT_BATCH_MAX_BYTES);

    let mut value = base_config();
    value["batch_max_rows"] = serde_json::json!(0);
    value["batch_max_bytes"] = serde_json::json!(0);
    let clamped = input_with(value);
    assert_eq!(clamped.batch_max_rows, 1, "0 rows clamps to per-message");
    assert_eq!(clamped.batch_max_bytes, 1);

    let mut value = base_config();
    value["batch_max_rows"] = serde_json::json!(1);
    let single = input_with(value);
    assert_eq!(single.batch_max_rows, 1);
}

/// Ad-hoc release timing (NOT run by CI): batch assembly (one codec call
/// + one metadata rebuild) vs the historical per-message path (7 chained
/// `with_*` rebuilds per message). Run with:
/// `cargo test --release -p arkflow-plugin --lib -- --ignored kafka_batch_assembly_timing --nocapture`
#[tokio::test]
#[ignore]
async fn kafka_batch_assembly_timing() {
    let total = 200_000usize;
    let batch_size = 1_000usize;
    let ingest = SystemTime::now();
    let records: Vec<ClaimedRecord> = (0..total)
        .map(|offset| {
            let mut record =
                claimed_record("bench", 0, offset as i64, b"payload-bytes", Some(b"key"));
            record.timestamp = Some(SystemTime::UNIX_EPOCH);
            record
        })
        .collect();

    let time = |name: &str, f: &mut dyn FnMut() -> usize| {
        let mut best = std::time::Duration::MAX;
        let mut rows = 0;
        for _ in 0..3 {
            let start = std::time::Instant::now();
            rows = f();
            best = best.min(start.elapsed());
        }
        println!(
            "{name}: {} rows in {:?} ({:.0} rows/s)",
            rows,
            best,
            rows as f64 / best.as_secs_f64()
        );
    };

    let input = input_with(base_config());
    let mut batch_path = || {
        let mut rows = 0;
        for chunk in records.chunks(batch_size) {
            let batch =
                futures::executor::block_on(input.decode_and_attach(chunk)).expect("assembly");
            rows += batch.num_rows();
        }
        rows
    };
    time("batch assembly (decode_and_attach)", &mut batch_path);

    let mut oracle_path = || {
        let mut rows = 0;
        for record in &records {
            let batch = MessageBatch::new_binary(vec![record.payload.clone()]).unwrap();
            let batch: datafusion::arrow::record_batch::RecordBatch = batch.into();
            let batch = metadata::with_source(batch, "kafka").unwrap();
            let batch = metadata::with_partition(batch, record.partition as u32).unwrap();
            let batch = metadata::with_offset(batch, record.offset as u64).unwrap();
            let batch = metadata::with_key(batch, &record.key.clone().unwrap()).unwrap();
            let batch = metadata::with_timestamp(batch, record.timestamp.unwrap()).unwrap();
            let batch = metadata::with_ingest_time(batch, ingest).unwrap();
            let mut ext = HashMap::new();
            for (key, value) in &record.ext {
                ext.insert(key.clone(), value.clone());
            }
            metadata::with_ext_metadata(batch, &ext).unwrap();
            rows += 1;
        }
        rows
    };
    time("per-message metadata chain (oracle)", &mut oracle_path);
}

// === Broker offset-store semantics (MockCluster, in-process broker) ===
//
// Regression coverage for the ordinary consumer group's broker-visible
// offset contract: `KafkaAck::ack` must store the exclusive next offset
// VERBATIM (the single-partition `store_offset` API adds +1 inside
// librdkafka and a restart would skip one undelivered record), and
// `KafkaAck::undo` must rewind both the local store and the broker's
// committed group offset back to the segment start. The mock cluster
// supports balanced consumer groups with offset commits, so every test
// asserts the real broker state (and what a restarting consumer would
// redeliver) without Docker.

use rdkafka::consumer::BaseConsumer;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::{BaseProducer, BaseRecord, Producer as _};

fn mock_producer(bootstrap: &str) -> BaseProducer {
    rdkafka::config::ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .unwrap()
}

fn mock_produce(producer: &BaseProducer, topic: &str, partition: i32, count: usize) {
    for i in 0..count {
        producer
            .send(
                BaseRecord::to(topic)
                    .partition(partition)
                    .key(&format!("k{partition}"))
                    .payload(format!("p{partition}-{i}").as_bytes()),
            )
            .expect("mock produce enqueues");
    }
    producer.flush(Duration::from_secs(10)).expect("mock flush");
}

async fn mock_connected(value: serde_json::Value, bootstrap: &str) -> KafkaInput {
    let mut value = value;
    value["brokers"] = serde_json::json!([bootstrap]);
    let input = KafkaInput::new(None, config_from_json(value), None).unwrap();
    input.connect().await.expect("mock connect");
    input
}

async fn mock_read(input: &KafkaInput) -> (MessageBatchRef, Arc<dyn Ack>) {
    tokio::time::timeout(Duration::from_secs(30), input.read())
        .await
        .expect("mock read within 30s")
        .expect("mock read succeeds")
}

/// Broker offset tests need one delivery spanning offsets 0 through 2.
/// A producer flush does not guarantee all three records are buffered in
/// the consumer when read() does its non-blocking drain. Keep the first
/// real claim (including its frontier anchor and generation), and stage
/// any remaining real records in that delivery before running read().
async fn mock_read_three_record_segment(input: &KafkaInput) -> (MessageBatchRef, Arc<dyn Ack>) {
    let delivery = tokio::time::timeout(Duration::from_secs(30), async {
        let mut delivery = input.claim_pending().await.expect("claim initial delivery");
        if delivery.records.len() < 3 {
            let guard = input.consumer.read().await;
            let consumer = guard.as_ref().expect("connected mock consumer");
            while delivery.records.len() < 3 {
                let message = consumer.recv().await.expect("receive remaining record");
                let Claim::Data(record) = KafkaInput::claim_message(&message) else {
                    panic!("expected a data record");
                };
                delivery.records.push(record);
            }
            delivery.segments = KafkaInput::group_ack_segments(&delivery.records);
        }
        assert_eq!(
            delivery
                .records
                .iter()
                .map(|r| (r.topic.as_str(), r.partition, r.offset))
                .collect::<Vec<_>>(),
            [("events", 0, 0), ("events", 0, 1), ("events", 0, 2)],
        );
        delivery
    })
    .await
    .expect("receive the three fixture records within 30s");
    assert!(input
        .pending_decode
        .lock()
        .await
        .replace(delivery)
        .is_none());
    mock_read(input).await
}

fn committed_now(bootstrap: &str, group: &str, topic: &str, partition: i32) -> Option<i64> {
    let consumer: BaseConsumer = rdkafka::config::ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", group)
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(topic, partition);
    let committed = consumer
        .committed_offsets(tpl, Duration::from_secs(5))
        .expect("query committed offsets");
    committed
        .find_partition(topic, partition)
        .expect("queried partition present")
        .offset()
        .to_raw()
        .filter(|offset| *offset >= 0)
}

/// Poll until the group's committed offset for one partition equals
/// `expected`: the input stores acked offsets locally, and the periodic
/// auto-commit (5s cadence) is what publishes them to the broker.
async fn wait_committed(group: &str, bootstrap: &str, topic: &str, partition: i32, expected: i64) {
    let consumer: BaseConsumer = rdkafka::config::ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", group)
        .create()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition(topic, partition);
        let committed = consumer
            .committed_offsets(tpl, Duration::from_secs(5))
            .expect("query committed offsets");
        let current = committed
            .find_partition(topic, partition)
            .expect("queried partition present")
            .offset()
            .to_raw();
        if current == Some(expected) {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "committed offset never reached {expected}, last: {current:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// What a restarting group member would redeliver: fetch the partition's
/// committed offset from the broker (the group's resume position), assign
/// manually, and consume from there. Manual assignment sidesteps group
/// membership — the mock coordinator does not reassign promptly after a
/// destroyed member's leave — while still asserting the broker-driven
/// resume position.
async fn first_redelivered_offset(bootstrap: &str, group: &str, topic: &str) -> i64 {
    let committed = committed_now(bootstrap, group, topic, 0)
        .expect("the broker holds a committed offset for the partition");
    let consumer: BaseConsumer = rdkafka::config::ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", group)
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Offset(committed))
        .expect("valid resume offset");
    consumer.assign(&tpl).expect("manual assignment");
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "no redelivery within 30s"
        );
        match consumer.poll(Duration::from_secs(1)) {
            Some(Ok(message)) => return message.offset(),
            Some(Err(error)) => panic!("resume consume failed: {error}"),
            None => continue,
        }
    }
}

/// The P0 scenario: acknowledging exactly one record (offset 0) must leave
/// the group at 1, and a restarting consumer must redeliver offset 1 — not
/// 2, which is what the double-increment produced.
#[tokio::test]
async fn ack_single_record_stores_exact_next_offset() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    mock_produce(&producer, "orders", 0, 2); // offsets 0, 1
    let input = mock_connected(
        serde_json::json!({
            "brokers": [],
            "topics": ["orders"],
            "consumer_group": "single-ack",
            "batch_max_rows": 1,
        }),
        &bootstrap,
    )
    .await;
    let (batch, ack) = mock_read(&input).await;
    assert_eq!(batch.num_rows(), 1);
    ack.ack().await.expect("ack one record");
    drop(ack);
    drop(batch);
    wait_committed("single-ack", &bootstrap, "orders", 0, 1).await;
    drop(input);
    let offset = first_redelivered_offset(&bootstrap, "single-ack", "orders").await;
    assert_eq!(
        offset, 1,
        "a restart must resume at the next unacked offset"
    );
}

/// One batch covers one segment [0..=2]: the ack stores 3, and the group
/// resumes past the whole segment with no gap.
#[tokio::test]
async fn ack_batch_advances_the_whole_segment() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    mock_produce(&producer, "events", 0, 3); // offsets 0..=2
    let input = mock_connected(
        serde_json::json!({
            "brokers": [],
            "topics": ["events"],
            "consumer_group": "batch-ack",
        }),
        &bootstrap,
    )
    .await;
    let (batch, ack) = mock_read_three_record_segment(&input).await;
    assert_eq!(batch.num_rows(), 3);
    ack.ack().await.expect("ack the segment");
    drop(ack);
    drop(batch);
    wait_committed("batch-ack", &bootstrap, "events", 0, 3).await;
    drop(input);
    mock_produce(&producer, "events", 0, 1); // offset 3
    let offset = first_redelivered_offset(&bootstrap, "batch-ack", "events").await;
    assert_eq!(
        offset, 3,
        "the next produced record is the first redelivered one"
    );
}

/// Compensation rewinds the broker too: after ack + undo the group is back
/// at the segment start, so a restart redelivers the whole segment.
#[tokio::test]
async fn undo_rewinds_broker_offset_to_segment_start() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    mock_produce(&producer, "events", 0, 3);
    let input = mock_connected(
        serde_json::json!({
            "brokers": [],
            "topics": ["events"],
            "consumer_group": "undo-broker",
        }),
        &bootstrap,
    )
    .await;
    let (batch, ack) = mock_read_three_record_segment(&input).await;
    assert_eq!(batch.num_rows(), 3);
    ack.ack().await.expect("ack the segment");
    wait_committed("undo-broker", &bootstrap, "events", 0, 3).await;
    ack.undo().await.expect("compensate the segment");
    drop(ack);
    drop(batch);
    wait_committed("undo-broker", &bootstrap, "events", 0, 0).await;
    drop(input);
    let offset = first_redelivered_offset(&bootstrap, "undo-broker", "events").await;
    assert_eq!(offset, 0, "compensation must redeliver the whole segment");
}

/// A detached tombstone must survive a rewind fence longer than the entire
/// normal retry budget, then settle once the earlier record is replayed.
#[tokio::test]
async fn tombstone_waits_through_failed_compensation_and_settles_after_replay() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    producer
        .send(
            BaseRecord::to("events")
                .partition(0)
                .key("k")
                .payload("data"),
        )
        .unwrap();
    producer
        .send(BaseRecord::<str, str>::to("events").partition(0).key("k"))
        .unwrap();
    producer.flush(Duration::from_secs(10)).unwrap();
    let group = "tombstone-compensation-fence";
    let input = mock_connected(
        serde_json::json!({
            "brokers": [], "topics": ["events"], "consumer_group": group,
            "batch_max_rows": 1,
        }),
        &bootstrap,
    )
    .await;
    let (batch, ack) = mock_read(&input).await;
    assert_eq!(mock_batch_offset(&batch), 0);
    ack.ack().await.unwrap();
    wait_committed(group, &bootstrap, "events", 0, 1).await;
    let first = ack_of(&input, "events", 0, 0);
    assert!(first
        .undo_with(|ack, consumer| {
            store_next_offset(
                consumer.unwrap(),
                &ack.topic,
                ack.partition,
                ack.segment_start,
            )
            .map_err(|error| Error::Process(error.to_string()))?;
            Err(Error::Process("injected broker commit failure".into()))
        })
        .await
        .is_err());

    {
        let guard = input.consumer.read().await;
        let consumer = guard.as_ref().unwrap();
        let message = tokio::time::timeout(Duration::from_secs(30), consumer.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            KafkaInput::claim_message(&message),
            Claim::Tombstone(TombstoneSite { offset: 1, .. })
        ));
    }
    input.frontier.anchor_delivery(&SourcePosition {
        topic: Some("events".into()),
        partition: 0,
        offset: 1,
    });
    let marker = ack_of(&input, "events", 0, 1);
    let mut detached = tokio::spawn(async move { marker.settle_tombstone_with_retry().await });
    // Old retry loop exhausted all four attempts (200 + 400 + 800 ms)
    // before this timeout; the new worker parks while the fence is active.
    assert!(tokio::time::timeout(Duration::from_secs(2), &mut detached)
        .await
        .is_err());
    first.undo().await.unwrap();
    assert_eq!(input.current_positions().await.unwrap()[0].offset, 0);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut detached)
            .await
            .is_err()
    );
    first.ack().await.unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(5), detached)
        .await
        .unwrap()
        .unwrap());
    wait_committed(group, &bootstrap, "events", 0, 2).await;
    input.close().await.unwrap();
}

/// Closing wakes a detached marker parked on a still-pending rewind, rather
/// than waiting for the retry backoff or clearing the compensation fence.
#[tokio::test]
async fn closing_wakes_tombstone_waiting_on_compensation_fence() {
    let input = input_with(base_config());
    input.assign_partition(0).unwrap();
    input.connect().await.unwrap();
    input.frontier.anchor_delivery(&SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 0,
    });
    input.frontier.acknowledge(&SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 1,
    });
    input.frontier.anchor_delivery(&SourcePosition {
        topic: Some("orders".into()),
        partition: 0,
        offset: 1,
    });
    let first = ack_of(&input, "orders", 0, 0);
    assert!(first
        .undo_with(|_, _| Err(Error::Process("fixture failure".into())))
        .await
        .is_err());
    let marker = ack_of(&input, "orders", 0, 1);
    let mut task = tokio::spawn(async move { marker.settle_tombstone_with_retry().await });
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut task)
        .await
        .is_err());
    input.close().await.unwrap();
    assert!(!tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .unwrap()
        .unwrap());
    assert!(
        !input.ack_lock.lock().await.is_empty(),
        "close is not a successful compensation"
    );
}

/// A first batch containing data, a tombstone and data must not let the
/// detached marker acknowledgement establish a higher initial frontier in
/// ordinary offset mode. Fetch the three real mock-broker records first,
/// then feed their claims to the synchronous production drain in order, so
/// the regression does not depend on background fetch/batch timing.
#[tokio::test]
async fn normal_mixed_batch_anchors_data_before_the_tombstone() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    producer
        .send(
            BaseRecord::to("events")
                .partition(0)
                .key("k")
                .payload("first"),
        )
        .unwrap();
    producer
        .send(BaseRecord::<str, str>::to("events").partition(0).key("k"))
        .unwrap();
    producer
        .send(
            BaseRecord::to("events")
                .partition(0)
                .key("k")
                .payload("last"),
        )
        .unwrap();
    producer.flush(Duration::from_secs(10)).unwrap();

    let group = "mixed-normal-ack";
    let input = mock_connected(
        serde_json::json!({"brokers": [], "topics": ["events"], "consumer_group": group}),
        &bootstrap,
    )
    .await;
    let guard = input.consumer.read().await;
    let consumer = guard.as_ref().unwrap();
    let mut claims = VecDeque::new();
    for offset in 0..3 {
        let message = tokio::time::timeout(Duration::from_secs(30), consumer.recv())
            .await
            .expect("mock receive")
            .expect("valid record");
        assert_eq!(message.offset(), offset);
        claims.push_back(KafkaInput::claim_message(&message));
    }
    let Some(Claim::Data(first)) = claims.pop_front() else {
        panic!("expected first data record");
    };
    let held = input.ack_lock.lock().await;
    let mut pinned = HashSet::new();
    let (records, _) = KafkaInput::drain_records(
        first,
        10,
        u64::MAX,
        || claims.pop_front().map(Ok),
        |site, earlier| {
            input.anchor_before_tombstone(earlier, &mut pinned);
            input.settle_tombstone(site, consumer.context());
        },
    )
    .unwrap();
    assert_eq!(records.iter().map(|r| r.offset).collect::<Vec<_>>(), [0, 2]);
    assert_eq!(
        input.frontier.next_offset_of(Some("events"), 0),
        Some(0),
        "a marker must not anchor past an earlier unacknowledged data record",
    );
    let segments = KafkaInput::group_ack_segments(&records);
    assert_eq!(segments.len(), 1);
    input.frontier.anchor_delivery(&SourcePosition {
        topic: Some("events".into()),
        partition: 0,
        offset: 0,
    });
    drop(guard);
    drop(held);
    assert_eq!(committed_now(&bootstrap, group, "events", 0), None);
    input.ack_for_segment(&segments[0]).ack().await.unwrap();
    wait_committed(group, &bootstrap, "events", 0, 3).await;
    input.close().await.unwrap();
}

/// L3: the transactional output is the only group offset writer — neither
/// ack nor undo may leave a committed offset behind.
#[tokio::test]
async fn transactional_offsets_never_touch_the_broker() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    mock_produce(&producer, "events", 0, 3);
    let input = mock_connected(
        serde_json::json!({
            "brokers": [],
            "topics": ["events"],
            "consumer_group": "txn-l3",
            "transactional_offsets": true,
        }),
        &bootstrap,
    )
    .await;
    let (batch, ack) = mock_read_three_record_segment(&input).await;
    assert_eq!(batch.num_rows(), 3);
    ack.ack().await.expect("ack the segment");
    ack.undo().await.expect("compensate the segment");
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        committed_now(&bootstrap, "txn-l3", "events", 0),
        None,
        "the transactional input must never write the group offset itself"
    );
}

/// Multi-partition batches acknowledge through VecAck: each partition's
/// frontier settles its own broker position, regardless of how the claimed
/// records split across the batch.
#[tokio::test]
async fn multi_partition_acks_settle_each_partition() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    mock_produce(&producer, "multi", 0, 2);
    mock_produce(&producer, "multi", 1, 2);
    let input = mock_connected(
        serde_json::json!({
            "brokers": [],
            "topics": ["multi"],
            "consumer_group": "multi-ack",
        }),
        &bootstrap,
    )
    .await;
    // Every read claims at least one message, so four reads consume all
    // four records no matter how they split across partitions.
    let mut consumed = 0;
    while consumed < 4 {
        let (batch, ack) = mock_read(&input).await;
        consumed += batch.num_rows();
        ack.ack().await.expect("ack this batch");
    }
    wait_committed("multi-ack", &bootstrap, "multi", 0, 2).await;
    wait_committed("multi-ack", &bootstrap, "multi", 1, 2).await;
}

/// Every successful read consumes the handoff slot once; verify the
/// actual source offsets, not just the row count, before acknowledging.
fn mock_batch_offset(batch: &MessageBatchRef) -> u64 {
    assert_eq!(batch.num_rows(), 1);
    batch
        .record_batch()
        .column_by_name("__meta_offset")
        .unwrap()
        .as_any()
        .downcast_ref::<datafusion::arrow::array::UInt64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test]
async fn consecutive_reads_do_not_replay_a_successful_delivery() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    mock_produce(&producer, "events", 0, 3);
    let input = mock_connected(
        serde_json::json!({
            "brokers": [],
            "topics": ["events"],
            "consumer_group": "consecutive-reads",
            "batch_max_rows": 1,
        }),
        &bootstrap,
    )
    .await;
    for offset in 0..2 {
        let (batch, ack) = mock_read(&input).await;
        assert_eq!(mock_batch_offset(&batch), offset);
        ack.ack().await.expect("ack the distinct record");
        wait_committed(
            "consecutive-reads",
            &bootstrap,
            "events",
            0,
            (offset + 1) as i64,
        )
        .await;
    }
    input.close().await.expect("close");
    assert_eq!(
        first_redelivered_offset(&bootstrap, "consecutive-reads", "events").await,
        2
    );
}

/// A codec whose first two decode calls suspend until the caller is
/// cancelled. The independent signal proves that cancellation lands
/// *inside* the decoder, not in recv() or after a completed decode.
struct CancelTwiceCodec {
    calls: std::sync::atomic::AtomicUsize,
    entered: tokio::sync::mpsc::UnboundedSender<()>,
}

#[async_trait::async_trait]
impl arkflow_core::codec::Encoder for CancelTwiceCodec {
    async fn encode(&self, batch: MessageBatch) -> Result<Vec<Bytes>, Error> {
        batch
            .to_binary(arkflow_core::DEFAULT_BINARY_VALUE_FIELD)
            .map(|rows| rows.into_iter().map(<[u8]>::to_vec).collect())
    }
}

#[async_trait::async_trait]
impl arkflow_core::codec::Decoder for CancelTwiceCodec {
    async fn decode(&self, payloads: Vec<Bytes>) -> Result<MessageBatch, Error> {
        if self.calls.fetch_add(1, Ordering::SeqCst) < 2 {
            self.entered.send(()).expect("decoder signal");
            std::future::pending::<()>().await;
        }
        MessageBatch::new_binary(payloads)
    }
}

async fn mock_cancel_twice(bootstrap: &str, group: &str, transactional: bool) -> Arc<KafkaInput> {
    let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
    let input = Arc::new(
        KafkaInput::new(
            None,
            config_from_json(serde_json::json!({
                "brokers": [bootstrap],
                "topics": ["events"],
                "consumer_group": group,
                "batch_max_rows": 1,
                "transactional_offsets": transactional,
            })),
            Some(Arc::new(CancelTwiceCodec {
                calls: std::sync::atomic::AtomicUsize::new(0),
                entered: entered_tx,
            }) as Arc<dyn Codec>),
        )
        .unwrap(),
    );
    input.connect().await.expect("mock connect");

    for _ in 0..2 {
        let reader = tokio::spawn({
            let input = input.clone();
            async move { input.read().await }
        });
        tokio::time::timeout(Duration::from_secs(30), entered_rx.recv())
            .await
            .expect("read reached decode, not just recv")
            .expect("decoder signalled");
        reader.abort();
        assert!(
            matches!(reader.await, Err(error) if error.is_cancelled()),
            "the pending decode must actually be cancelled",
        );
    }
    input
}

#[tokio::test]
async fn cancelled_read_parks_records_for_the_next_read() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    mock_produce(&producer, "events", 0, 3);
    let input = mock_cancel_twice(&bootstrap, "parked-flush", false).await;

    assert_eq!(
        committed_now(&bootstrap, "parked-flush", "events", 0),
        None,
        "neither cancelled decode was acknowledged"
    );
    // A checkpoint restore must not silently discard an unacknowledged
    // parked batch or return data obtained on the previous cursor.
    assert!(matches!(
        input.restore_positions(&[]).await,
        Err(Error::Process(_))
    ));
    for offset in 0..2 {
        let (batch, ack) = mock_read(&input).await;
        assert_eq!(mock_batch_offset(&batch), offset);
        ack.ack().await.expect("ack exactly one recovered record");
        wait_committed("parked-flush", &bootstrap, "events", 0, (offset + 1) as i64).await;
    }
    input.close().await.expect("close");
    assert_eq!(
        first_redelivered_offset(&bootstrap, "parked-flush", "events").await,
        2
    );
}

#[tokio::test]
async fn cancelled_transactional_read_keeps_original_direct_proof() {
    let cluster = MockCluster::new(1).expect("mock cluster");
    let bootstrap = cluster.bootstrap_servers();
    let producer = mock_producer(&bootstrap);
    mock_produce(&producer, "events", 0, 2);
    let group = "parked-transaction";
    let input = mock_cancel_twice(&bootstrap, group, true).await;
    let (batch, ack) = mock_read(&input).await;
    assert_eq!(mock_batch_offset(&batch), 0);
    let proof = ack
        .direct_context()
        .and_then(|proof| proof.downcast_ref::<DirectOffsets>())
        .expect("recovered transactional delivery must retain its direct proof");
    assert_eq!(
        proof.offsets(&HashMap::new()).unwrap().positions,
        vec![(0, 1)]
    );

    ack.ack()
        .await
        .expect("ack the recovered transactional record");
    let (next, ack) = mock_read(&input).await;
    assert_eq!(mock_batch_offset(&next), 1);
    ack.ack()
        .await
        .expect("ack the distinct transactional record");
    input.close().await.expect("close");
    assert_eq!(
        committed_now(&bootstrap, group, "events", 0),
        None,
        "only the paired output can commit transactional offsets"
    );
}
