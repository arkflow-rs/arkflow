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
