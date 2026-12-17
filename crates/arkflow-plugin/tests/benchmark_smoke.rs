//! Run the public benchmark smoke tests in their own process. Plugin unit
//! tests deliberately register unpaired Kafka inputs; the process-wide
//! startup validator must still reject them, including during graph startup.

use arkflow_plugin::benchmark::{json_report, markdown_report, run_suite};

/// CI-safe smoke: tiny workload, single measured run, asserting only
/// completion and positive throughput — never performance values.
#[tokio::test(flavor = "multi_thread")]
async fn tiny_suite_completes_with_positive_throughput() {
    let results = run_suite(2_000, 0, 1).await.expect("suite completes");
    for result in &results {
        assert!(result.operations > 0, "{} missing workload", result.name);
        assert!(result.per_second() > 0.0, "{} zero throughput", result.name);
    }
    for result in &results {
        println!(
            "{}: {:?} ({:.0} {}/s)",
            result.name,
            result.wall,
            result.per_second(),
            result.unit
        );
    }
    let names: Vec<&str> = results.iter().map(|r| r.name).collect();
    let expected = [
        "linear-sql",
        "groupby-sql",
        "filter-project-sql",
        "codec-json",
        "json-decode",
        "state-backend",
        #[cfg(feature = "codecs-protobuf")]
        "avro-decode-w5",
        #[cfg(feature = "codecs-protobuf")]
        "avro-decode-w25",
        #[cfg(feature = "codecs-protobuf")]
        "avro-decode-w100",
        "window-journal-n1",
        "window-journal-n100",
        "window-journal-n1k",
        "sql-hot-cache",
        "json-decode-w200",
    ];
    assert_eq!(names.len(), expected.len());
    for name in expected {
        assert!(names.contains(&name), "missing {name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reports_agree_on_scenarios_and_throughput() {
    let results = run_suite(2_000, 0, 1).await.expect("suite completes");
    let markdown = markdown_report(&results);
    let json = json_report(&results).expect("json");
    for result in &results {
        assert!(
            markdown.contains(result.name) && json.contains(result.name),
            "{} missing from a report",
            result.name
        );
        let per_second = format!("{}", result.per_second() as u64);
        assert!(
            json.contains(&per_second),
            "{} throughput missing from json report",
            result.name
        );
    }
}
