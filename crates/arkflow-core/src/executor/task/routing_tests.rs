use super::*;
use datafusion::arrow::array::StringArray;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;

#[test]
fn partitioned_routing_uses_key_group_ranges_not_physical_modulo() {
    let values = ["alpha", "beta", "gamma", "delta", "alpha", "epsilon"];
    let batch = crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(values.to_vec()))],
        )
        .unwrap(),
    );
    // The physical parallelism is two, but the JobPlan uses sixteen
    // key-groups. This is deliberately not equivalent to hash % 2 for
    // most keys.
    let ranges = vec![
        crate::job::KeyGroupRange { start: 0, end: 7 },
        crate::job::KeyGroupRange { start: 8, end: 15 },
    ];
    let routed = partition_batch_by_key_hash(&batch, "key", 2, &ranges, 16).unwrap();
    let mut seen = 0;
    for (index, group) in routed.into_iter().enumerate() {
        let Some(group) = group else { continue };
        let keys = group
            .record_batch()
            .column_by_name("key")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for key in keys.iter().flatten() {
            let key_group = crate::job::key_group_for_key(key.as_bytes(), 16).unwrap();
            assert!(ranges[index].contains(key_group));
            seen += 1;
        }
    }
    assert_eq!(seen, values.len());

    // Repeated logical keys must be sent to the same owner, which is the
    // invariant required by keyed state.
    for index in 0..2 {
        let Some(group) = partition_batch_by_key_hash(&batch, "key", 2, &ranges, 16)
            .unwrap()
            .into_iter()
            .nth(index)
            .flatten()
        else {
            continue;
        };
        let keys = group
            .record_batch()
            .column_by_name("key")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        if keys.iter().flatten().any(|key| key == "alpha") {
            assert_eq!(
                keys.iter().flatten().filter(|key| *key == "alpha").count(),
                2
            );
        }
    }
}

#[test]
fn partitioned_routing_keeps_nullable_keys_on_one_owner() {
    let batch = crate::MessageBatch::new_arrow(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("key", DataType::Utf8, true)])),
            vec![Arc::new(StringArray::from(vec![
                Some("alpha"),
                None,
                Some("beta"),
            ]))],
        )
        .unwrap(),
    );
    let ranges = vec![
        crate::job::KeyGroupRange { start: 0, end: 7 },
        crate::job::KeyGroupRange { start: 8, end: 15 },
    ];
    let routed = partition_batch_by_key_hash(&batch, "key", 2, &ranges, 16).unwrap();
    let null_group = crate::job::key_group_for_key(b"null:utf8", 16).unwrap();
    let owner = ranges
        .iter()
        .position(|range| range.contains(null_group))
        .unwrap();
    let nulls = routed[owner]
        .as_ref()
        .unwrap()
        .record_batch()
        .column_by_name("key")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(nulls.null_count(), 1);
    assert_eq!(
        routed
            .iter()
            .flatten()
            .map(|batch| batch.len())
            .sum::<usize>(),
        3
    );
}
