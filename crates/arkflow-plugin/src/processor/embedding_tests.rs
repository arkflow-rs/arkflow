/*
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

use std::cell::RefCell;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use arkflow_core::executor::metrics::ChainMetrics;
use arkflow_core::processor::{Processor, ProcessorBuilder};
use arkflow_core::{MessageBatch, MessageBatchRef, ProcessResult, Resource};
use datafusion::arrow::array::{Array, FixedSizeListArray, Float32Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use serde_json::{json, Value};

use super::*;
use crate::ai_runtime::{Clock, MockClock};

fn test_resource() -> Resource {
    Resource {
        temporary: Default::default(),
        input_names: RefCell::new(Default::default()),
    }
}

fn text_batch(texts: Vec<&str>) -> MessageBatchRef {
    let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, false)]));
    let array = Arc::new(StringArray::from(texts));
    Arc::new(MessageBatch::new_arrow(
        RecordBatch::try_new(schema, vec![array]).unwrap(),
    ))
}

fn vector_column(batch: &MessageBatch, name: &str) -> Vec<Vec<f32>> {
    let idx = batch
        .schema()
        .fields()
        .iter()
        .position(|f| f.name() == name)
        .unwrap();
    let list = batch
        .column(idx)
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .unwrap();
    let dim = list.value_length() as usize;
    let values = list
        .values()
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    (0..list.len())
        .map(|row| (0..dim).map(|d| values.value(row * dim + d)).collect())
        .collect()
}

struct ConcurrentMockEmbeddingApi {
    addr: std::net::SocketAddr,
    requests: Arc<std::sync::Mutex<Vec<String>>>,
    max_in_flight: Arc<AtomicUsize>,
}

impl ConcurrentMockEmbeddingApi {
    fn spawn<F>(handler: F) -> Self
    where
        F: Fn(&str) -> (u16, String) + Send + Sync + 'static,
    {
        let handler = Arc::new(handler);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let max_in_flight = Arc::new(AtomicUsize::new(0));
        let cur_in_flight = Arc::new(AtomicUsize::new(0));
        let req_log = requests.clone();
        let max_tracker = max_in_flight.clone();
        let cur_tracker = cur_in_flight;

        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = match stream {
                    Ok(s) => s,
                    Err(_) => break,
                };
                let handler = handler.clone();
                let req_log = req_log.clone();
                let max_tracker = max_tracker.clone();
                let cur_tracker = cur_tracker.clone();
                std::thread::spawn(move || {
                    let now = cur_tracker.fetch_add(1, Ordering::SeqCst) + 1;
                    max_tracker.fetch_max(now, Ordering::SeqCst);

                    let mut buf = Vec::new();
                    let mut byte = [0u8; 1];
                    loop {
                        use std::io::Read;
                        if stream.read_exact(&mut byte).is_err() {
                            break;
                        }
                        buf.push(byte[0]);
                        if buf.ends_with(b"\r\n\r\n") {
                            break;
                        }
                    }
                    let head = String::from_utf8_lossy(&buf).to_string();
                    let content_length = head
                        .to_ascii_lowercase()
                        .split("content-length:")
                        .nth(1)
                        .and_then(|rest| rest.split("\r\n").next())
                        .and_then(|v| v.trim().parse::<usize>().ok())
                        .unwrap_or(0);
                    let mut body_bytes = vec![0u8; content_length];
                    if content_length > 0 {
                        use std::io::Read;
                        let _ = stream.read_exact(&mut body_bytes);
                    }
                    let body = String::from_utf8_lossy(&body_bytes).to_string();
                    req_log.lock().unwrap().push(body.clone());

                    let (status, resp_body) = handler(&body);
                    // Decrement before writing response so Connection: close
                    // cannot race the next request's increment.
                    cur_tracker.fetch_sub(1, Ordering::SeqCst);
                    let resp = format!(
                        "HTTP/1.1 {status} MOCK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    use std::io::Write;
                    let _ = stream.write_all(resp.as_bytes());
                    let _ = stream.flush();
                });
            }
        });

        Self {
            addr,
            requests,
            max_in_flight,
        }
    }

    fn requests(&self) -> Vec<String> {
        self.requests.lock().unwrap().clone()
    }

    fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(Ordering::SeqCst)
    }
}

fn embedding_resp_with_usage(dim: usize, inputs: &[&str], usage: Option<Value>) -> String {
    // Encode each input text's trailing numeric suffix as the first coordinate
    // so tests can verify row-order preservation under out-of-order latency.
    let data: Vec<Value> = inputs
        .iter()
        .enumerate()
        .map(|(i, text)| {
            let id_num = text
                .strip_prefix("row-")
                .and_then(|s| s.parse::<f32>().ok())
                .unwrap_or(i as f32);
            let mut vec_vals = vec![0.0f32; dim];
            if let Some(first) = vec_vals.first_mut() {
                *first = id_num;
            }
            json!({"index": i, "embedding": vec_vals})
        })
        .collect();
    let mut obj = json!({"data": data});
    if let Some(u) = usage {
        obj["usage"] = u;
    }
    obj.to_string()
}

fn build_embedding(config: Value, clock: Arc<dyn Clock>) -> Result<Arc<dyn Processor>, Error> {
    EmbeddingProcessorBuilder::build_with_clock(&Some(config), clock)
}

#[test]
fn invalid_concurrency_dimensions_and_governance_configs_rejected() {
    let clock = MockClock::auto_advance();
    for bad in [
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "concurrency": 0}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "concurrency": 65}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "dimensions": 0}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "dimensions": -1}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "rate_limit": {"requests_per_minute": 0}}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "rate_limit": {"tokens_per_minute": 0}}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "rate_limit": {"max_wait_ms": 400_000}}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "circuit_breaker": {"failure_threshold": 0}}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "circuit_breaker": {"cooldown_ms": 500}}),
        json!({"api_base": "http://127.0.0.1:1", "model": "m", "field": "text", "circuit_breaker": {"half_open_max_calls": 0}}),
    ] {
        assert!(
            build_embedding(bad.clone(), clock.clone()).is_err(),
            "config must be rejected: {bad}"
        );
    }
}

#[tokio::test]
async fn concurrency_preserves_row_order_and_respects_in_flight_cap() {
    let api = ConcurrentMockEmbeddingApi::spawn(|body| {
        let parsed: Value = serde_json::from_str(body).unwrap();
        let inputs: Vec<&str> = parsed["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        // Stagger latency: row-0/row-1 slowest, row-4 fastest -> tests reordering.
        let delay_ms = if inputs.first() == Some(&"row-0") {
            90
        } else if inputs.first() == Some(&"row-2") {
            50
        } else {
            10
        };
        std::thread::sleep(Duration::from_millis(delay_ms));
        (200, embedding_resp_with_usage(2, &inputs, None))
    });

    let clock = MockClock::auto_advance();
    let processor = build_embedding(
        json!({
            "api_base": format!("http://{}", api.addr),
            "model": "text-embedding-3-small",
            "field": "text",
            "batch_size": 2,
            "concurrency": 2,
            "retry_count": 0
        }),
        clock,
    )
    .unwrap();

    let batch = text_batch(vec!["row-0", "row-1", "row-2", "row-3", "row-4"]);
    let ProcessResult::Single(out) = processor.process(batch).await.unwrap() else {
        panic!("expected Single");
    };
    let vecs = vector_column(&out, "embedding");
    assert_eq!(vecs.len(), 5);
    for (i, v) in vecs.iter().enumerate() {
        assert_eq!(v[0], i as f32, "row {i} vector must match input order");
    }
    assert_eq!(api.requests().len(), 3);
    assert!(
        api.max_in_flight() <= 2,
        "exceeded concurrency=2: {}",
        api.max_in_flight()
    );
    assert!(
        api.max_in_flight() >= 2,
        "expected overlapping requests, max={}",
        api.max_in_flight()
    );
}

#[tokio::test]
async fn default_concurrency_stays_serial_with_max_one_in_flight() {
    let api = ConcurrentMockEmbeddingApi::spawn(|body| {
        let parsed: Value = serde_json::from_str(body).unwrap();
        let inputs: Vec<&str> = parsed["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        std::thread::sleep(Duration::from_millis(15));
        (200, embedding_resp_with_usage(2, &inputs, None))
    });

    let processor = EmbeddingProcessorBuilder
        .build(
            None,
            &Some(json!({
                "api_base": format!("http://{}", api.addr),
                "model": "m",
                "field": "text",
                "batch_size": 1
            })),
            &test_resource(),
        )
        .unwrap();
    let ProcessResult::Single(out) = processor
        .process(text_batch(vec!["row-0", "row-1", "row-2"]))
        .await
        .unwrap()
    else {
        panic!("expected Single");
    };
    assert_eq!(out.num_rows(), 3);
    assert_eq!(api.max_in_flight(), 1);
}

#[tokio::test]
async fn dimensions_included_only_when_configured() {
    let api = ConcurrentMockEmbeddingApi::spawn(|body| {
        let parsed: Value = serde_json::from_str(body).unwrap();
        let dim = parsed["dimensions"].as_u64().unwrap_or(4) as usize;
        let inputs: Vec<&str> = parsed["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        (200, embedding_resp_with_usage(dim, &inputs, None))
    });

    let clock = MockClock::auto_advance();
    let without_dim = build_embedding(
        json!({
            "api_base": format!("http://{}", api.addr),
            "model": "m",
            "field": "text"
        }),
        clock.clone(),
    )
    .unwrap();
    without_dim
        .process(text_batch(vec!["hello"]))
        .await
        .unwrap();

    let with_dim = build_embedding(
        json!({
            "api_base": format!("http://{}", api.addr),
            "model": "m",
            "field": "text",
            "dimensions": 256
        }),
        clock,
    )
    .unwrap();
    let ProcessResult::Single(out) = with_dim.process(text_batch(vec!["hello"])).await.unwrap()
    else {
        panic!("expected Single");
    };
    assert_eq!(vector_column(&out, "embedding")[0].len(), 256);

    let reqs = api.requests();
    assert_eq!(reqs.len(), 2);
    let first: Value = serde_json::from_str(&reqs[0]).unwrap();
    let second: Value = serde_json::from_str(&reqs[1]).unwrap();
    assert!(first.get("dimensions").is_none(), "omitted when unset");
    assert_eq!(second["dimensions"], 256);
}

#[tokio::test]
async fn usage_extraction_estimation_tpm_wait_and_metrics() {
    let call_num = Arc::new(AtomicUsize::new(0));
    let counter = call_num.clone();
    let api = ConcurrentMockEmbeddingApi::spawn(move |body| {
        let parsed: Value = serde_json::from_str(body).unwrap();
        let inputs: Vec<&str> = parsed["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        let n = counter.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            // Provider usage present: total_tokens = 150 > tpm(100) -> balance -50 -> 30s wait at 100/min.
            (
                200,
                embedding_resp_with_usage(
                    2,
                    &inputs,
                    Some(json!({"prompt_tokens": 150, "total_tokens": 150})),
                ),
            )
        } else {
            // Provider usage absent: fallback ceil(chars/4). "abcdefghij" (10 chars) -> 3 tokens.
            (200, embedding_resp_with_usage(2, &inputs, None))
        }
    });

    let clock = MockClock::auto_advance();
    let processor = build_embedding(
        json!({
            "api_base": format!("http://{}", api.addr),
            "model": "m",
            "field": "text",
            "batch_size": 1,
            "retry_count": 0,
            "rate_limit": {
                "tokens_per_minute": 100,
                "max_wait_ms": 60000
            }
        }),
        clock.clone(),
    )
    .unwrap();

    let metrics = Arc::new(ChainMetrics::default());
    processor.set_metrics(metrics.clone());

    // Chunk 1 spends 150 tokens (balance -> -50); chunk 2 waits 30s for refill to >= 0,
    // then estimates 10 chars -> 3 tokens.
    let ProcessResult::Single(_) = processor
        .process(text_batch(vec!["1234567890", "abcdefghij"]))
        .await
        .unwrap()
    else {
        panic!("expected Single");
    };

    let snap = metrics.snapshot();
    assert_eq!(snap.ai_requests_total, 2);
    assert_eq!(snap.ai_errors_total, 0);
    assert_eq!(snap.ai_tokens_in_total, 153);
    assert_eq!(snap.ai_tokens_out_total, 0);
    assert!(
        snap.ai_rate_limit_wait_us_total >= 30_000_000,
        "expected >=30s wait on negative TPM balance, got {}us",
        snap.ai_rate_limit_wait_us_total
    );
    assert!(
        clock.now_duration() >= Duration::from_secs(30),
        "clock must have advanced through TPM wait: {:?}",
        clock.now_duration()
    );
}

#[tokio::test]
async fn circuit_breaker_trips_on_5xx_ignores_4xx_and_fast_fails_without_retry() {
    let mode = Arc::new(AtomicUsize::new(0));
    let mode_ref = mode.clone();
    let api = ConcurrentMockEmbeddingApi::spawn(move |body| {
        let parsed: Value = serde_json::from_str(body).unwrap();
        let inputs: Vec<&str> = parsed["input"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        match mode_ref.load(Ordering::SeqCst) {
            0 => (400, r#"{"error":"bad request"}"#.to_string()),
            1 => (503, r#"{"error":"overloaded"}"#.to_string()),
            _ => (200, embedding_resp_with_usage(2, &inputs, None)),
        }
    });

    let clock = MockClock::auto_advance();
    let processor = build_embedding(
        json!({
            "api_base": format!("http://{}", api.addr),
            "model": "m",
            "field": "text",
            "retry_count": 2,
            "circuit_breaker": {
                "failure_threshold": 2,
                "cooldown_ms": 5000,
                "half_open_max_calls": 1
            }
        }),
        clock.clone(),
    )
    .unwrap();
    let metrics = Arc::new(ChainMetrics::default());
    processor.set_metrics(metrics.clone());

    // Phase 0: three 400 calls never retry (1 HTTP each) and never open circuit.
    mode.store(0, Ordering::SeqCst);
    for _ in 0..3 {
        let err = processor
            .process(text_batch(vec!["a"]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("400"), "{err}");
    }
    assert_eq!(api.requests().len(), 3);
    assert_eq!(metrics.snapshot().ai_circuit_open_total, 0);
    assert_eq!(metrics.snapshot().ai_errors_total, 3);

    // Phase 1: two logical 503 calls (each retries 2 times = 3 HTTP calls -> 6 HTTPs)
    // exhaust retries and open the circuit breaker.
    mode.store(1, Ordering::SeqCst);
    for _ in 0..2 {
        let err = processor
            .process(text_batch(vec!["a"]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("503"), "{err}");
    }
    assert_eq!(api.requests().len(), 9);
    assert_eq!(metrics.snapshot().ai_circuit_open_total, 1);
    assert_eq!(metrics.snapshot().ai_retries_total, 4);

    // While open: fast-fails immediately with ZERO HTTP calls and ZERO retries.
    mode.store(2, Ordering::SeqCst);
    let err = processor
        .process(text_batch(vec!["a"]))
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("circuit breaker is open"), "{err}");
    assert_eq!(api.requests().len(), 9, "open breaker must not send HTTP");
    assert_eq!(metrics.snapshot().ai_circuit_rejected_total, 1);

    // Cooldown expires -> half-open probe succeeds -> circuit closes!
    clock.advance(Duration::from_millis(5_000));
    let ProcessResult::Single(_) = processor.process(text_batch(vec!["a"])).await.unwrap() else {
        panic!("expected Single");
    };
    assert_eq!(api.requests().len(), 10);
    let snap = metrics.snapshot();
    assert_eq!(snap.ai_requests_total, 7);
    assert_eq!(snap.ai_errors_total, 6);
    assert_eq!(snap.ai_tokens_in_total, estimate_tokens(1));
}

fn estimate_tokens(chars: usize) -> u64 {
    chars.div_ceil(4) as u64
}
