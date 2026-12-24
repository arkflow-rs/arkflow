use super::*;

#[tokio::test]
async fn filtered_empty_batch_keeps_the_sql_output_schema() {
    // Exercise both the cached plan and the per-batch planning path.
    for temporary_list in [None, Some(vec![])] {
        let processor = SqlProcessor::new(
            SqlProcessorConfig {
                query: "SELECT id + 1 AS next_id FROM flow WHERE id >= 10".into(),
                table_name: None,
                temporary_list,
            },
            &empty_resource(),
        )
        .unwrap();
        let result = |id| {
            let batch = int_string_batch(vec![id], vec!["sensor"]);
            let processor = &processor;
            async move {
                let ProcessResult::Single(out) = processor.process(batch).await.unwrap() else {
                    panic!("expected a SQL result batch");
                };
                out
            }
        };
        let empty = result(7).await;
        let matching = result(10).await;
        assert_eq!(empty.num_rows(), 0);
        assert_eq!(matching.num_rows(), 1);
        assert_eq!(empty.schema(), matching.schema());
        assert_eq!(empty.schema().field(0).name(), "next_id");
        assert_eq!(empty.schema().field(0).data_type(), &DataType::Int64);
        assert_eq!(
            matching
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            11,
        );
    }
}

#[tokio::test]
async fn filtered_outer_join_empty_batch_keeps_optimized_output_schema() {
    // The null-rejecting filter can narrow the physical output of a LEFT JOIN.
    // The empty result must carry that same schema, including its nullability.
    for temporary_list in [None, Some(vec![])] {
        let processor = SqlProcessor::new(
            SqlProcessorConfig {
                query: "SELECT rhs.id AS matched FROM flow lhs LEFT JOIN flow rhs \
                        ON lhs.id = rhs.id WHERE rhs.id >= 20"
                    .into(),
                table_name: None,
                temporary_list,
            },
            &empty_resource(),
        )
        .unwrap();

        let mut results = Vec::new();
        for (id, expected_rows) in [(2, 0), (23, 1), (4, 0), (32, 1)] {
            let input = int_string_batch(vec![id], vec!["sensor"]);
            let ProcessResult::Single(out) = processor.process(input).await.unwrap() else {
                panic!("expected a SQL result batch");
            };
            assert_eq!(out.num_rows(), expected_rows);
            if expected_rows == 1 {
                assert_eq!(
                    out.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                    id,
                );
            }
            results.push(out);
        }
        let schema = results[1].schema();
        assert_eq!(schema.field(0).name(), "matched");
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert!(!schema.field(0).is_nullable());
        for result in &results {
            assert_eq!(result.schema(), schema);
        }
    }
}
