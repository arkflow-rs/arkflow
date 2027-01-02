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

mod base_tests {
    use super::super::*;
    use datafusion::arrow::array::{Int64Array, LargeStringArray};
    use std::cell::RefCell;

    pub(crate) fn test_resource() -> Resource {
        Resource {
            temporary: Default::default(),
            input_names: RefCell::new(Default::default()),
        }
    }

    /// Minimal in-process HTTP server: one request per connection, canned
    /// status/body per request, logs every request.
    pub(crate) struct MockApi {
        pub(crate) addr: std::net::SocketAddr,
        requests: Arc<std::sync::Mutex<Vec<(String, String)>>>,
        max_in_flight: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl MockApi {
        pub(crate) fn spawn<F>(handler: F) -> Self
        where
            F: Fn(&str) -> (u16, String) + Send + Sync + 'static,
        {
            let handler = Arc::new(handler);
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
            let max_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let tracker_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let tracker_max = max_in_flight.clone();
            let request_log = requests.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let mut stream = match stream {
                        Ok(stream) => stream,
                        Err(_) => break,
                    };
                    let handler = handler.clone();
                    let request_log = request_log.clone();
                    let tracker_in_flight = tracker_in_flight.clone();
                    let tracker_max = tracker_max.clone();
                    std::thread::spawn(move || {
                        let now_in_flight =
                            tracker_in_flight.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        tracker_max.fetch_max(now_in_flight, std::sync::atomic::Ordering::SeqCst);

                        let mut buffer = Vec::new();
                        let mut byte = [0u8; 1];
                        loop {
                            use std::io::Read;
                            if stream.read_exact(&mut byte).is_err() {
                                break;
                            }
                            buffer.push(byte[0]);
                            if buffer.ends_with(b"\r\n\r\n") {
                                break;
                            }
                        }
                        let head = String::from_utf8_lossy(&buffer).to_string();
                        let content_length = head
                            .to_ascii_lowercase()
                            .split("content-length:")
                            .nth(1)
                            .and_then(|rest| rest.split("\r\n").next())
                            .and_then(|value| value.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        let mut body_bytes = vec![0u8; content_length];
                        if content_length > 0 {
                            use std::io::Read;
                            let _ = stream.read_exact(&mut body_bytes);
                        }
                        let body = String::from_utf8_lossy(&body_bytes).to_string();
                        request_log
                            .lock()
                            .unwrap()
                            .push((head.clone(), body.clone()));

                        let (status, response_body) = handler(&body);
                        // Decrement before the response is written: with
                        // `Connection: close` the client opens its next
                        // request's connection as soon as it sees the bytes,
                        // and that handler's `fetch_add` could otherwise race
                        // this thread's `fetch_sub`, inflating the observed
                        // in-flight count past the real client-side cap.
                        tracker_in_flight.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        let response = format!(
                            "HTTP/1.1 {status} MOCK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
                            response_body.len()
                        );
                        use std::io::Write;
                        let _ = stream.write_all(response.as_bytes());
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

        pub(crate) fn requests(&self) -> Vec<(String, String)> {
            self.requests.lock().unwrap().clone()
        }

        fn max_in_flight(&self) -> usize {
            self.max_in_flight.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    fn completion_body(text: &str) -> String {
        json!({
            "choices": [{"message": {"role": "assistant", "content": text}}]
        })
        .to_string()
    }

    fn build_processor(config: Value) -> Arc<dyn Processor> {
        LlmProcessorBuilder
            .build(None, &Some(config), &test_resource())
            .unwrap()
    }

    pub(crate) fn text_batch(texts: Vec<Option<&str>>) -> MessageBatchRef {
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Utf8, true)]));
        let array = Arc::new(StringArray::from(texts));
        Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![array]).unwrap(),
        ))
    }

    fn base_config(addr: std::net::SocketAddr, extra: Value) -> Value {
        let mut config = serde_json::json!({
            "api_base": format!("http://{addr}"),
            "model": "test-model",
            "field": "text",
            "api_key": "sk-test",
        });
        let obj = config.as_object_mut().unwrap();
        for (key, value) in extra.as_object().unwrap() {
            obj.insert(key.clone(), value.clone());
        }
        config
    }

    #[tokio::test]
    async fn transient_429_is_retried_then_succeeds() {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = calls.clone();
        let mock = MockApi::spawn(move |_body| {
            let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n < 2 {
                (429, r#"{"error":"rate limited"}"#.to_string())
            } else {
                (200, completion_body("ok"))
            }
        });
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let result = processor.process(text_batch(vec![Some("hello")])).await;
        assert!(
            result.is_ok(),
            "429s must be retried to success: {result:?}"
        );
        assert_eq!(mock.requests().len(), 3);
    }

    #[tokio::test]
    async fn deterministic_4xx_is_not_retried() {
        let mock = MockApi::spawn(|_body| (400, r#"{"error":"bad request"}"#.to_string()));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        processor
            .process(text_batch(vec![Some("hello")]))
            .await
            .unwrap_err();
        assert_eq!(
            mock.requests().len(),
            1,
            "4xx rejections must not be retried"
        );
    }

    #[tokio::test]
    async fn completes_rows_in_order_and_keeps_original_column() {
        let mock = MockApi::spawn(|body| {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let text = parsed["messages"][0]["content"]
                .as_str()
                .unwrap()
                .to_string();
            (200, completion_body(&format!("out-{text}")))
        });
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let batch = text_batch(vec![Some("a"), Some("b"), Some("c")]);

        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result")
        };
        assert_eq!(output.num_rows(), 3);
        let text_col = output
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let response_col = output
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(text_col.value(1), "b", "original column must be untouched");
        for row in 0..3 {
            assert_eq!(
                response_col.value(row),
                format!("out-{}", ["a", "b", "c"][row])
            );
        }
        assert_eq!(
            output
                .schema()
                .field_with_name("response")
                .unwrap()
                .data_type(),
            &DataType::Utf8
        );
    }

    #[tokio::test]
    async fn message_construction_three_states() {
        // system_prompt set
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"system_prompt": "be brief"}),
        ));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["messages"][0]["role"], "system");
        assert_eq!(parsed["messages"][0]["content"], "be brief");
        assert_eq!(parsed["messages"][1]["content"], "x");

        // prompt_template substitution
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"prompt_template": "Translate: {{value}}"}),
        ));
        processor
            .process(text_batch(vec![Some("hi")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            parsed["messages"].as_array().unwrap().len(),
            1,
            "no system message when unset"
        );
        assert_eq!(parsed["messages"][0]["content"], "Translate: hi");

        // neither set: raw text is the user message
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        processor
            .process(text_batch(vec![Some("raw")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["messages"][0]["content"], "raw");
    }

    #[tokio::test]
    async fn optional_params_omitted_when_unset_and_sent_when_set() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert!(parsed.get("temperature").is_none());
        assert!(parsed.get("max_tokens").is_none());

        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"temperature": 0.2, "max_tokens": 64}),
        ));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (_, body) = mock.requests().remove(0);
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["temperature"], 0.2);
        assert_eq!(parsed["max_tokens"], 64);
    }

    #[tokio::test]
    async fn bounded_concurrency_preserves_order() {
        // Four 100ms rows at concurrency 2 finish in ~2 waves (~200ms);
        // serial execution would need ~400ms.
        let mock = MockApi::spawn(|body| {
            let parsed: Value = serde_json::from_str(body).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(100));
            let text = parsed["messages"][0]["content"].as_str().unwrap();
            (200, completion_body(&format!("done-{text}")))
        });
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"concurrency": 2}),
        ));
        let batch = text_batch(vec![Some("a"), Some("b"), Some("c"), Some("d")]);

        let start = std::time::Instant::now();
        let result = processor.process(batch).await.unwrap();
        let elapsed = start.elapsed();

        let ProcessResult::Single(output) = result else {
            panic!("expected single result")
        };
        let response_col = output
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for (row, name) in ["a", "b", "c", "d"].iter().enumerate() {
            assert_eq!(
                response_col.value(row),
                format!("done-{name}"),
                "row order must hold"
            );
        }
        assert!(
            elapsed < std::time::Duration::from_millis(320),
            "no overlap: took {elapsed:?}"
        );
        assert_eq!(mock.requests().len(), 4);
    }

    #[tokio::test]
    async fn in_flight_requests_respect_concurrency_cap() {
        let mock = MockApi::spawn(|body| {
            let parsed: Value = serde_json::from_str(body).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(30));
            (
                200,
                completion_body(parsed["messages"][0]["content"].as_str().unwrap()),
            )
        });
        let processor = build_processor(base_config(
            mock.addr,
            serde_json::json!({"concurrency": 2}),
        ));
        let batch = text_batch(vec![
            Some("a"),
            Some("b"),
            Some("c"),
            Some("d"),
            Some("e"),
            Some("f"),
        ]);
        processor.process(batch).await.unwrap();
        let max = mock.max_in_flight();
        assert!(max <= 2, "in-flight requests exceeded the cap: {max}");
        assert!(
            max >= 2,
            "requests did not overlap; expected pipelining, max={max}"
        );
    }

    #[tokio::test]
    async fn api_key_sent_as_bearer() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (head, _) = mock.requests().remove(0);
        assert!(head.contains("authorization: Bearer sk-test"), "{head}");
    }

    #[tokio::test]
    async fn no_api_key_sends_no_auth_header() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(serde_json::json!({
            "api_base": format!("http://{}", mock.addr),
            "model": "m",
            "field": "text",
        }));
        processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let (head, _) = mock.requests().remove(0);
        assert!(
            !head.to_ascii_lowercase().contains("authorization:"),
            "{head}"
        );
    }

    #[tokio::test]
    async fn non_2xx_is_surfaced_with_status_and_body() {
        let mock = MockApi::spawn(|_body| (429, r#"{"error":"rate limited"}"#.to_string()));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let err = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("429"), "{err}");
        assert!(err.contains("rate limited"), "{err}");
    }

    #[tokio::test]
    async fn missing_content_errors() {
        let mock = MockApi::spawn(|_body| {
            (
                200,
                r#"{"choices": [{"message": {"role": "assistant", "content": null}}]}"#.to_string(),
            )
        });
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let err = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("no choice content"), "{err}");

        let mock = MockApi::spawn(|_body| (200, r#"{"choices": []}"#.to_string()));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let err = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("no choice content"), "{err}");
    }

    #[tokio::test]
    async fn null_input_row_errors() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let err = processor
            .process(text_batch(vec![Some("a"), None]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("row 1"), "{err}");
    }

    #[tokio::test]
    async fn non_string_column_errors() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let schema = Arc::new(Schema::new(vec![Field::new("text", DataType::Int64, true)]));
        let array = Arc::new(Int64Array::from(vec![1]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![array]).unwrap(),
        ));
        let err = processor.process(batch).await.unwrap_err().to_string();
        assert!(err.contains("must be Utf8"), "{err}");
    }

    #[tokio::test]
    async fn large_utf8_column_is_supported() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "text",
            DataType::LargeUtf8,
            true,
        )]));
        let array = Arc::new(LargeStringArray::from(vec![Some("hello")]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(schema, vec![array]).unwrap(),
        ));
        processor.process(batch).await.unwrap();
        assert_eq!(mock.requests().len(), 1);
    }

    #[tokio::test]
    async fn empty_batch_short_circuits_without_http() {
        let mock = MockApi::spawn(|_body| (200, completion_body("ok")));
        let processor = build_processor(base_config(mock.addr, serde_json::json!({})));
        let result = processor.process(text_batch(vec![])).await.unwrap();
        assert!(matches!(result, ProcessResult::None));
        assert_eq!(mock.requests().len(), 0);
    }

    #[test]
    fn invalid_configs_rejected() {
        for bad in [
            serde_json::json!({"model": "m", "field": "text"}),
            serde_json::json!({"api_base": "http://localhost", "field": "text"}),
            serde_json::json!({"api_base": "http://localhost", "model": "m"}),
            serde_json::json!({
                "api_base": "http://localhost",
                "model": "m",
                "field": "text",
                "concurrency": 0
            }),
        ] {
            assert!(
                LlmProcessorBuilder
                    .build(None, &Some(bad), &test_resource())
                    .is_err(),
                "config must be rejected"
            );
        }
    }
}

mod streaming_tests {
    use super::base_tests::{test_resource, text_batch, MockApi};

    use super::super::*;
    use serde_json::json;

    fn build(config_extra: Value, addr: std::net::SocketAddr) -> Arc<dyn Processor> {
        let mut config = json!({
            "api_base": format!("http://{addr}/v1"),
            "model": "test-model",
            "field": "text",
            "concurrency": 2
        });
        for (key, value) in config_extra.as_object().expect("object") {
            config[key.as_str()] = value.clone();
        }
        LlmProcessorBuilder
            .build(None, &Some(config), &test_resource())
            .unwrap()
    }

    fn ok_body(text: &str) -> String {
        json!({
            "choices": [{"message": {"role": "assistant", "content": text}}]
        })
        .to_string()
    }

    fn sse_body(frames: &[Value]) -> String {
        let mut body = String::new();
        for frame in frames {
            body.push_str(&format!("data: {}\n\n", frame));
        }
        body.push_str("data: [DONE]\n\n");
        body
    }

    #[tokio::test]
    async fn stream_mode_assembles_content_deltas() {
        let api = MockApi::spawn(|_body| {
            let payload = sse_body(&[
                json!({"choices": [{"delta": {"content": "Hel"}}]}),
                json!({"choices": [{"delta": {"content": "lo "}}]}),
                json!({"choices": [{"delta": {"content": "world"}}]}),
            ]);
            (200, payload)
        });
        let processor = build(json!({"stream": true}), api.addr);
        let result = processor
            .process(text_batch(vec![Some("prompt")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        let column = batch
            .column(batch.num_columns() - 1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(column.value(0), "Hello world");
        // The request must have opted into streaming.
        let (head, body) = &api.requests()[0];
        assert!(body.contains("\"stream\":true"), "{body}");
        assert!(head.contains("POST"), "{head}");
    }

    #[tokio::test]
    async fn tools_passthrough_and_non_stream_tool_calls_land_in_column() {
        let tools = json!([{"type": "function", "function": {"name": "get_weather",
            "parameters": {"type": "object", "properties": {"city": {"type": "string"}}}}}]);
        let api = MockApi::spawn(|_body| {
            let response = json!({
                "choices": [{"message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{"id": "call-1", "type": "function",
                        "function": {"name": "get_weather", "arguments": "{\"city\":\"Paris\"}"}}]
                }}]
            });
            (200, response.to_string())
        });
        let processor = build(
            json!({"tools": tools, "tool_calls_column": "calls"}),
            api.addr,
        );
        let result = processor
            .process(text_batch(vec![Some("weather?")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        assert_eq!(batch.num_columns(), 3, "text + response + calls");
        let calls = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let calls: Value = serde_json::from_str(calls.value(0)).unwrap();
        assert_eq!(calls[0]["function"]["name"], "get_weather");
        assert_eq!(calls[0]["function"]["arguments"], "{\"city\":\"Paris\"}");
        // Tools must reach the request body verbatim.
        let (_, body) = &api.requests()[0];
        assert!(body.contains("\"tools\""), "{body}");
        assert!(body.contains("get_weather"), "{body}");
    }

    #[tokio::test]
    async fn streamed_tool_call_fragments_merge_by_index() {
        let api = MockApi::spawn(|_body| {
            let payload = sse_body(&[
                json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "call-9",
                    "function": {"name": "get_weather", "arguments": "{\"city\":"}}]}}]}),
                json!({"choices": [{"delta": {"tool_calls": [{"index": 0,
                    "function": {"arguments": "\"Oslo\"}"}}]}}]}),
            ]);
            (200, payload)
        });
        let processor = build(
            json!({"stream": true, "tool_calls_column": "calls"}),
            api.addr,
        );
        let result = processor
            .process(text_batch(vec![Some("weather?")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        let calls = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let calls: Value = serde_json::from_str(calls.value(0)).unwrap();
        assert_eq!(calls[0]["id"], "call-9");
        assert_eq!(calls[0]["function"]["name"], "get_weather");
        assert_eq!(calls[0]["function"]["arguments"], "{\"city\":\"Oslo\"}");
    }

    #[tokio::test]
    async fn stream_without_done_marker_still_assembles() {
        let api = MockApi::spawn(|_body| {
            let mut payload = String::new();
            payload.push_str("data: {\"choices\": [{\"delta\": {\"content\": \"abc\"}}]}\n\n");
            // No [DONE] terminator: the end of the body ends the stream.
            (200, payload)
        });
        let processor = build(json!({"stream": true}), api.addr);
        let result = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        let column = batch
            .column(batch.num_columns() - 1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(column.value(0), "abc");
    }

    #[tokio::test]
    async fn tool_calls_column_absent_keeps_schema_unchanged() {
        let api = MockApi::spawn(|_body| {
            let response = json!({
                "choices": [{"message": {"role": "assistant", "content": "hi",
                    "tool_calls": [{"id": "c1", "type": "function",
                        "function": {"name": "f", "arguments": "{}"}}]}}]
            });
            (200, response.to_string())
        });
        let processor = build(json!({}), api.addr);
        let result = processor
            .process(text_batch(vec![Some("x")]))
            .await
            .unwrap();
        let ProcessResult::Single(batch) = result else {
            panic!("expected a single batch");
        };
        assert_eq!(batch.num_columns(), 2, "no calls column without config");
    }

    /// Row-error protocol (structured-dlq): under `on_error: dlq` per-row
    /// failures mark `__arkflow_row_error` instead of short-circuiting —
    /// every row is attempted, good rows keep their results, and failed
    /// rows carry their reason with a null target column.
    #[tokio::test]
    async fn dlq_marks_failing_rows_without_short_circuit() {
        // The adapter injects the policy after build; mirror that here.
        let api = MockApi::spawn(|body| {
            // Rows carrying the sentinel text fail with a 500; everything
            // else completes.
            if body.contains("sentinel") {
                (500, "boom".to_string())
            } else {
                (200, ok_body("hello"))
            }
        });
        let processor = build(json!({"retry_count": 0}), api.addr);
        processor
            .set_error_policy(arkflow_core::processor::ProcessorOnError::Dlq)
            .unwrap();
        let batch = processor
            .process(text_batch(vec![
                Some("a"),
                Some("sentinel"),
                Some("c"),
                Some("sentinel"),
            ]))
            .await
            .unwrap();
        let ProcessResult::Single(output) = batch else {
            panic!("expected a single output batch");
        };
        let record = output.record_batch();
        assert_eq!(record.num_rows(), 4, "every row is attempted and kept");
        let target = record
            .column_by_name("response")
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .unwrap();
        use datafusion::arrow::array::Array;
        // Good rows keep their completion; failed rows have a null result.
        assert_eq!(target.value(0), "hello");
        assert!(target.is_null(1));
        assert_eq!(target.value(2), "hello");
        assert!(target.is_null(3));
        let reasons = record
            .column_by_name(ROW_ERROR_COLUMN)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .expect("__arkflow_row_error marker column");
        assert!(reasons.is_null(0));
        assert!(reasons.value(1).contains("500"));
        assert!(reasons.is_null(2));
        assert!(reasons.value(3).contains("500"));
    }

    /// `on_error: drop` keeps the good rows and discards the failed ones at
    /// the kernel (the processor only marks; the policy lives in the
    /// marker), so the same output shape results.
    #[tokio::test]
    async fn drop_policy_still_marks_for_the_kernel() {
        // The adapter injects the policy after build; mirror that here.
        let api = MockApi::spawn(|body| {
            if body.contains("sentinel") {
                (500, "boom".to_string())
            } else {
                (200, ok_body("hello"))
            }
        });
        let processor = build(json!({"retry_count": 0}), api.addr);
        let input = text_batch(vec![Some("a"), Some("sentinel")]);
        assert!(processor.standalone_row_errors(&input).unwrap());
        let conflict = build(json!({"target_field": ROW_ERROR_COLUMN}), api.addr);
        assert!(conflict.standalone_row_errors(&input).is_err());
        processor
            .set_error_policy(arkflow_core::processor::ProcessorOnError::Drop)
            .unwrap();
        let batch = processor.process(input).await.unwrap();
        let ProcessResult::Single(output) = batch else {
            panic!("expected a single output batch");
        };
        assert_eq!(output.record_batch().num_rows(), 2);
        assert!(output
            .record_batch()
            .column_by_name(ROW_ERROR_COLUMN)
            .is_some());
    }

    /// Under `fail` (or omitted) the batch fails exactly as before.
    #[tokio::test]
    async fn fail_policy_keeps_whole_batch_failure() {
        let api = MockApi::spawn(|_| (500, "boom".to_string()));
        let processor = build(json!({"retry_count": 0}), api.addr);
        let error = processor
            .process(text_batch(vec![Some("a"), Some("b")]))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("500"), "{error}");
    }

    /// `error_column` marks rows and passes them downstream in the same
    /// batch (the kernel renames the marker to `__error`).
    #[tokio::test]
    async fn error_column_marks_rows_for_downstream_annotation() {
        // The adapter injects the policy after build; mirror that here.
        let api = MockApi::spawn(|body| {
            if body.contains("sentinel") {
                (500, "boom".to_string())
            } else {
                (200, ok_body("hello"))
            }
        });
        let processor = build(json!({"retry_count": 0}), api.addr);
        processor
            .set_error_policy(arkflow_core::processor::ProcessorOnError::ErrorColumn)
            .unwrap();
        let batch = processor
            .process(text_batch(vec![Some("a"), Some("sentinel")]))
            .await
            .unwrap();
        let ProcessResult::Single(output) = batch else {
            panic!("expected a single output batch");
        };
        assert_eq!(output.record_batch().num_rows(), 2);
        assert!(output
            .record_batch()
            .column_by_name(ROW_ERROR_COLUMN)
            .is_some());
    }
}

mod enhanced_tests {
    use super::base_tests::test_resource;

    use super::super::*;
    use datafusion::arrow::array::{BooleanArray, Int64Array};
    use serde_json::json;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    fn build_from_json(config: Value) -> Result<Arc<dyn Processor>, Error> {
        LlmProcessorBuilder.build(None, &Some(config), &test_resource())
    }

    fn completion_json(text: &str) -> Value {
        json!({
            "choices": [{"message": {"role": "assistant", "content": text}}]
        })
    }

    struct DynamicResponder<F>(F);

    impl<F> Respond for DynamicResponder<F>
    where
        F: Fn(&Request) -> ResponseTemplate + Send + Sync,
    {
        fn respond(&self, request: &Request) -> ResponseTemplate {
            (self.0)(request)
        }
    }

    #[test]
    fn field_optional_iff_prompt_template_references_columns() {
        // Missing field and missing prompt_template -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
        }))
        .is_err());

        // Missing field with literal-only prompt_template -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "prompt_template": "Static prompt with no column references",
        }))
        .is_err());

        // Empty placeholder {{}} -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "prompt_template": "Hello {{}}",
        }))
        .is_err());

        // Empty field -> error
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "field": "   ",
            "prompt_template": "{{context}}",
        }))
        .is_err());

        // Missing field with column placeholders -> ok
        assert!(build_from_json(json!({
            "api_base": "http://127.0.0.1:8080",
            "model": "m",
            "prompt_template": "Context:\n{{context}}\n\nQuestion: {{question}}",
        }))
        .is_ok());
    }

    #[tokio::test]
    async fn multi_column_template_rendering_handles_non_string_and_nulls() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let prompt = body["messages"][0]["content"].as_str().unwrap();
                ResponseTemplate::new(200).set_body_json(completion_json(&format!("ans:{prompt}")))
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "prompt_template": "Context:{{context}}|Q:{{question}}|Score:{{score}}|Flag:{{flag}}",
            "concurrency": 2,
        }))
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("context", DataType::Utf8, true),
            Field::new("question", DataType::Utf8, true),
            Field::new("score", DataType::Int64, true),
            Field::new("flag", DataType::Boolean, true),
        ]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("ctx1"), None])),
                    Arc::new(StringArray::from(vec![Some("q1"), Some("q2")])),
                    Arc::new(Int64Array::from(vec![Some(42), None])),
                    Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
                ],
            )
            .unwrap(),
        ));

        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };
        let responses = output
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(
            responses.value(0),
            "ans:Context:ctx1|Q:q1|Score:42|Flag:true"
        );
        assert_eq!(responses.value(1), "ans:Context:|Q:q2|Score:|Flag:false");
    }

    #[tokio::test]
    async fn response_format_is_passed_verbatim_in_request_body() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(completion_json("{\"ok\":true}")),
            )
            .mount(&server)
            .await;

        let response_format = json!({
            "type": "json_schema",
            "json_schema": {
                "name": "extraction",
                "strict": true,
                "schema": {
                    "type": "object",
                    "properties": {
                        "ok": {"type": "boolean"}
                    },
                    "required": ["ok"]
                }
            }
        });

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "text",
            "response_format": response_format,
        }))
        .unwrap();

        let batch = super::base_tests::text_batch(vec![Some("extract")]);
        processor.process(batch).await.unwrap();

        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        let body: Value = requests[0].body_json().unwrap();
        assert_eq!(body["response_format"], response_format);
    }

    #[tokio::test]
    async fn backward_compatible_value_placeholder_with_wiremock() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let prompt = body["messages"][0]["content"].as_str().unwrap();
                ResponseTemplate::new(200).set_body_json(completion_json(&format!("done:{prompt}")))
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "text",
            "prompt_template": "Summarize: {{value}}",
        }))
        .unwrap();

        let batch = super::base_tests::text_batch(vec![Some("hello world")]);
        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };
        let resp_col = output
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp_col.value(0), "done:Summarize: hello world");

        let requests = server.received_requests().await.unwrap();
        let body: Value = requests[0].body_json().unwrap();
        assert!(body.get("response_format").is_none());
    }

    #[tokio::test]
    async fn template_combines_value_placeholder_and_named_column() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(DynamicResponder(|req: &Request| {
                let body: Value = req.body_json().unwrap();
                let prompt = body["messages"][0]["content"].as_str().unwrap();
                ResponseTemplate::new(200).set_body_json(completion_json(prompt))
            }))
            .mount(&server)
            .await;

        let processor = build_from_json(json!({
            "api_base": server.uri(),
            "model": "gpt-4o-mini",
            "field": "question",
            "prompt_template": "Role={{role}} Q={{value}}",
        }))
        .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("role", DataType::Utf8, true),
            Field::new("question", DataType::Utf8, true),
        ]));
        let batch = Arc::new(MessageBatch::new_arrow(
            RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(StringArray::from(vec![Some("admin")])),
                    Arc::new(StringArray::from(vec![Some("status?")])),
                ],
            )
            .unwrap(),
        ));

        let result = processor.process(batch).await.unwrap();
        let ProcessResult::Single(output) = result else {
            panic!("expected single result");
        };
        let resp_col = output
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp_col.value(0), "Role=admin Q=status?");
    }
}

mod ai_primitives_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use arkflow_core::executor::metrics::ChainMetrics;
    use arkflow_core::processor::{Processor, ProcessorOnError};
    use arkflow_core::{Error, ProcessResult};
    use datafusion::arrow::array::{Array, StringArray};
    use serde_json::{json, Value};

    use super::super::*;
    use super::base_tests::{text_batch, MockApi};
    use crate::ai_runtime::{Clock, MockClock};

    fn build_llm(config: Value, clock: Arc<dyn Clock>) -> Result<Arc<dyn Processor>, Error> {
        LlmProcessorBuilder::build_with_clock(&Some(config), clock)
    }

    fn ok_completion(text: &str, usage: Option<Value>) -> String {
        let mut obj = json!({
            "choices": [{"message": {"role": "assistant", "content": text}}]
        });
        if let Some(u) = usage {
            obj["usage"] = u;
        }
        obj.to_string()
    }

    fn sse_frames(frames: &[Value]) -> String {
        let mut out = String::new();
        for frame in frames {
            out.push_str(&format!("data: {frame}\n\n"));
        }
        out.push_str("data: [DONE]\n\n");
        out
    }

    fn base_cfg(addr: std::net::SocketAddr, extra: Value) -> Value {
        let mut cfg = json!({
            "api_base": format!("http://{addr}"),
            "model": "gpt-4o-mini",
            "field": "text",
            "retry_count": 0
        });
        for (k, v) in extra.as_object().unwrap() {
            cfg[k.as_str()] = v.clone();
        }
        cfg
    }

    #[test]
    fn structured_output_and_governance_config_validation() {
        let clock = MockClock::auto_advance();
        for bad in [
            // validation_retries > 0 without output_schema
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "validation_retries": 1
            }),
            // validation_retries > 5
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "output_schema": {"type": "object"},
                "validation_retries": 6
            }),
            // non-object output_schema
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "output_schema": "not-an-object"
            }),
            // invalid JSON Schema keyword value
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "output_schema": {"type": "not-a-valid-type"}
            }),
            // invalid rate_limit / circuit_breaker domains
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "rate_limit": {"requests_per_minute": 0}
            }),
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "rate_limit": {"tokens_per_minute": 0}
            }),
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "rate_limit": {"max_wait_ms": 400_000}
            }),
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "circuit_breaker": {"failure_threshold": 0}
            }),
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "circuit_breaker": {"cooldown_ms": 500}
            }),
            json!({
                "api_base": "http://127.0.0.1:1",
                "model": "m",
                "field": "text",
                "circuit_breaker": {"half_open_max_calls": 11}
            }),
        ] {
            let err = build_llm(bad.clone(), clock.clone())
                .err()
                .unwrap_or_else(|| panic!("config must be rejected: {bad}"));
            assert!(
                matches!(err, Error::Config(_)),
                "expected Error::Config, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn structured_output_valid_json_passes_first_try_and_preserves_response_format() {
        let raw = r#"{"category":"billing","urgency":2}"#;
        let api = MockApi::spawn(move |_| (200, ok_completion(raw, None)));
        let response_format = json!({"type": "json_object"});
        let schema = json!({
            "type": "object",
            "properties": {
                "category": {"type": "string"},
                "urgency": {"type": "integer"}
            },
            "required": ["category", "urgency"]
        });

        let clock = MockClock::auto_advance();
        let processor = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "response_format": response_format,
                    "output_schema": schema,
                    "validation_retries": 2
                }),
            ),
            clock,
        )
        .unwrap();
        let metrics = Arc::new(ChainMetrics::default());
        processor.set_metrics(metrics.clone());

        let ProcessResult::Single(out) = processor
            .process(text_batch(vec![Some("charged twice")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        let resp = out
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp.value(0), raw);
        assert_eq!(api.requests().len(), 1);

        let (_, body) = &api.requests()[0];
        let parsed: Value = serde_json::from_str(body).unwrap();
        assert_eq!(parsed["response_format"], response_format);
        assert!(
            parsed.get("output_schema").is_none(),
            "output_schema must not be auto-injected into request body"
        );
        assert_eq!(metrics.snapshot().ai_requests_total, 1);
        assert_eq!(metrics.snapshot().ai_validation_failures_total, 0);
        assert_eq!(metrics.snapshot().ai_errors_total, 0);
    }

    #[tokio::test]
    async fn structured_output_bad_json_and_schema_violation_trigger_correction_and_succeed() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = calls.clone();
        let api = MockApi::spawn(move |_body| {
            match calls_ref.fetch_add(1, Ordering::SeqCst) {
                // Row 0 attempt 1: Markdown fenced JSON -> rejected as bad JSON.
                0 => (
                    200,
                    ok_completion(
                        "```json\n{\"category\":\"billing\"}\n```",
                        Some(
                            json!({"prompt_tokens": 10, "completion_tokens": 8, "total_tokens": 18}),
                        ),
                    ),
                ),
                // Row 0 attempt 2: valid JSON missing required field -> schema violation.
                1 => (
                    200,
                    ok_completion(
                        r#"{"urgency":1}"#,
                        Some(
                            json!({"prompt_tokens": 30, "completion_tokens": 6, "total_tokens": 36}),
                        ),
                    ),
                ),
                // Row 0 attempt 3: valid object matching schema -> succeeds.
                2 => (
                    200,
                    ok_completion(
                        r#"{"category":"billing","urgency":1}"#,
                        Some(
                            json!({"prompt_tokens": 55, "completion_tokens": 9, "total_tokens": 64}),
                        ),
                    ),
                ),
                _ => panic!("unexpected extra call"),
            }
        });

        let clock = MockClock::auto_advance();
        let processor = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "system_prompt": "Extract JSON.",
                    "output_schema": {
                        "type": "object",
                        "properties": {
                            "category": {"type": "string"},
                            "urgency": {"type": "integer"}
                        },
                        "required": ["category", "urgency"]
                    },
                    "validation_retries": 2
                }),
            ),
            clock,
        )
        .unwrap();
        let metrics = Arc::new(ChainMetrics::default());
        processor.set_metrics(metrics.clone());

        let ProcessResult::Single(out) = processor
            .process(text_batch(vec![Some("invoice issue")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        let resp = out
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp.value(0), r#"{"category":"billing","urgency":1}"#);

        let reqs = api.requests();
        assert_eq!(reqs.len(), 3);

        // Attempt 1 messages: [system, user]
        let b1: Value = serde_json::from_str(&reqs[0].1).unwrap();
        assert_eq!(b1["messages"].as_array().unwrap().len(), 2);

        // Attempt 2 messages: [system, user, assistant(bad raw), user(correction)]
        let b2: Value = serde_json::from_str(&reqs[1].1).unwrap();
        let m2 = b2["messages"].as_array().unwrap();
        assert_eq!(m2.len(), 4);
        assert_eq!(m2[2]["role"], "assistant");
        assert_eq!(m2[2]["content"], "```json\n{\"category\":\"billing\"}\n```");
        assert_eq!(m2[3]["role"], "user");
        let corr1 = m2[3]["content"].as_str().unwrap();
        assert!(corr1.contains("invalid JSON"), "{corr1}");
        assert!(corr1.chars().count() <= 650);

        // Attempt 3 messages: [system, user, assistant1, user1, assistant2, user2(with path)]
        let b3: Value = serde_json::from_str(&reqs[2].1).unwrap();
        let m3 = b3["messages"].as_array().unwrap();
        assert_eq!(m3.len(), 6);
        assert_eq!(m3[4]["role"], "assistant");
        assert_eq!(m3[4]["content"], r#"{"urgency":1}"#);
        let corr2 = m3[5]["content"].as_str().unwrap();
        assert!(
            corr2.contains("/category") || corr2.contains("required"),
            "correction prompt must mention missing field/path: {corr2}"
        );
        // Schema itself is not re-embedded into the correction turn.
        assert!(!corr2.contains("\"properties\""), "{corr2}");

        let snap = metrics.snapshot();
        assert_eq!(snap.ai_requests_total, 3);
        assert_eq!(snap.ai_validation_failures_total, 2);
        assert_eq!(snap.ai_errors_total, 0);
        assert_eq!(snap.ai_tokens_in_total, 95);
        assert_eq!(snap.ai_tokens_out_total, 23);
    }

    #[tokio::test]
    async fn structured_output_exhausted_routes_to_dlq_or_fails_batch() {
        let api = MockApi::spawn(|body| {
            let parsed: Value = serde_json::from_str(body).unwrap();
            let first_user = parsed["messages"][0]["content"].as_str().unwrap();
            if first_user == "good-row" {
                (200, ok_completion(r#"{"category":"ok"}"#, None))
            } else {
                (200, ok_completion("still not json", None))
            }
        });

        let clock = MockClock::auto_advance();
        let cfg = base_cfg(
            api.addr,
            json!({
                "concurrency": 1,
                "output_schema": {
                    "type": "object",
                    "properties": {"category": {"type": "string"}},
                    "required": ["category"]
                },
                "validation_retries": 1
            }),
        );

        // Without on_error (fail): whole batch fails with attempt count and last error.
        let fail_proc = build_llm(cfg.clone(), clock.clone()).unwrap();
        let err = fail_proc
            .process(text_batch(vec![Some("good-row"), Some("bad-row")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("2 attempt(s)"), "{err}");
        assert!(err.contains("invalid JSON"), "{err}");

        // With on_error: dlq: bad row marked, good row unaffected.
        let dlq_proc = build_llm(cfg, clock).unwrap();
        dlq_proc.set_error_policy(ProcessorOnError::Dlq).unwrap();
        let metrics = Arc::new(ChainMetrics::default());
        dlq_proc.set_metrics(metrics.clone());

        let ProcessResult::Single(out) = dlq_proc
            .process(text_batch(vec![Some("good-row"), Some("bad-row")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        let resp = out
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let errs = out
            .column_by_name(ROW_ERROR_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp.value(0), r#"{"category":"ok"}"#);
        assert!(errs.is_null(0));
        assert!(resp.is_null(1));
        assert!(errs.value(1).contains("output_schema validation failed"));

        let snap = metrics.snapshot();
        assert_eq!(snap.ai_requests_total, 3); // 1 good + 2 bad attempts
        assert_eq!(snap.ai_validation_failures_total, 2);
        assert_eq!(snap.ai_errors_total, 1);
    }

    #[tokio::test]
    async fn structured_output_zero_validation_retries_fails_immediately() {
        let api = MockApi::spawn(|_| (200, ok_completion("not json", None)));
        let clock = MockClock::auto_advance();
        let processor = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "output_schema": {"type": "object"}
                }),
            ),
            clock,
        )
        .unwrap();
        let err = processor
            .process(text_batch(vec![Some("hello")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("1 attempt(s)"), "{err}");
        assert_eq!(api.requests().len(), 1);
    }

    #[tokio::test]
    async fn structured_output_validates_assembled_stream_and_extracts_sse_usage() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = calls.clone();
        let api = MockApi::spawn(move |_body| {
            if calls_ref.fetch_add(1, Ordering::SeqCst) == 0 {
                let payload = sse_frames(&[
                    json!({"choices": [{"delta": {"content": "{\"category\":"}}]}),
                    json!({"choices": [{"delta": {"content": "123"}}]}),
                ]);
                (200, payload)
            } else {
                let payload = sse_frames(&[
                    json!({"choices": [{"delta": {"content": "{\"category\":"}}]}),
                    json!({"choices": [{"delta": {"content": "\"ops\"}"}}]}),
                    json!({
                        "choices": [],
                        "usage": {"prompt_tokens": 40, "completion_tokens": 7, "total_tokens": 47}
                    }),
                ]);
                (200, payload)
            }
        });

        let clock = MockClock::auto_advance();
        let processor = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "stream": true,
                    "output_schema": {
                        "type": "object",
                        "properties": {"category": {"type": "string"}},
                        "required": ["category"]
                    },
                    "validation_retries": 1
                }),
            ),
            clock,
        )
        .unwrap();
        let metrics = Arc::new(ChainMetrics::default());
        processor.set_metrics(metrics.clone());

        let ProcessResult::Single(out) = processor
            .process(text_batch(vec![Some("alert")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        let resp = out
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp.value(0), r#"{"category":"ops"}"#);
        assert_eq!(api.requests().len(), 2);
        let snap = metrics.snapshot();
        assert_eq!(snap.ai_requests_total, 2);
        assert_eq!(snap.ai_validation_failures_total, 1);
        // Attempt 1 lacked usage -> estimated from prompt(5->2) + completion(15->4) = 6;
        // Attempt 2 carried SSE usage -> in=40, out=7 => total in=42, out=11.
        assert_eq!(snap.ai_tokens_in_total, 42);
        assert_eq!(snap.ai_tokens_out_total, 11);
    }

    #[tokio::test]
    async fn llm_rate_limit_rpm_wait_timeout_tpm_and_dlq_isolation() {
        let api = MockApi::spawn(|_| {
            (
                200,
                ok_completion(
                    "ok",
                    Some(
                        json!({"prompt_tokens": 80, "completion_tokens": 40, "total_tokens": 120}),
                    ),
                ),
            )
        });
        let clock = MockClock::auto_advance();

        // RPM=1, TPM=100, max_wait_ms=20000:
        // Call 1 consumes 1 req token & 120 tokens (balance -> -20 -> needs 12s refill).
        // Call 2 waits 12s for TPM >= 0 and 60s for RPM >= 1 -> total 60s wait, succeeds!
        let processor = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "concurrency": 1,
                    "rate_limit": {
                        "requests_per_minute": 1,
                        "tokens_per_minute": 100,
                        "max_wait_ms": 20000
                    }
                }),
            ),
            clock.clone(),
        )
        .unwrap();
        let metrics = Arc::new(ChainMetrics::default());
        processor.set_metrics(metrics.clone());

        // First call: immediate (burst 1 req, 100 tok), settles 120 tok -> balance -20.
        let ProcessResult::Single(_) = processor
            .process(text_batch(vec![Some("first")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        // Second call with max_wait_ms=20000: TPM needs 12s (ok), RPM needs 60s (>20s) -> timeout!
        // Must NOT trigger retry_count retries even if retry_count > 0.
        let err = processor
            .process(text_batch(vec![Some("second")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("rate limit timeout"), "{err}");
        assert_eq!(
            api.requests().len(),
            1,
            "timeout must not send HTTP or retry"
        );

        let snap = metrics.snapshot();
        assert_eq!(snap.ai_requests_total, 2);
        assert_eq!(snap.ai_retries_total, 0);
        assert_eq!(snap.ai_errors_total, 1);
        assert_eq!(snap.ai_rate_limit_timeouts_total, 1);
        assert_eq!(snap.ai_tokens_in_total, 80);
        assert_eq!(snap.ai_tokens_out_total, 40);
        assert!(snap.ai_latency_us_total > 0);
        assert!(snap.ai_rate_limit_wait_us_total > 0);

        // With generous max_wait_ms=90000 and on_error: dlq, a second row waits and succeeds.
        let ok_proc = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "concurrency": 1,
                    "rate_limit": {
                        "requests_per_minute": 1,
                        "tokens_per_minute": 100,
                        "max_wait_ms": 90000
                    }
                }),
            ),
            clock.clone(),
        )
        .unwrap();
        ok_proc.set_error_policy(ProcessorOnError::Dlq).unwrap();
        let ProcessResult::Single(out) = ok_proc
            .process(text_batch(vec![Some("r1"), Some("r2")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        assert_eq!(out.num_rows(), 2);
        assert!(out.column_by_name(ROW_ERROR_COLUMN).is_none());
        assert!(clock.now_duration() >= Duration::from_secs(60));
    }

    #[tokio::test]
    async fn llm_circuit_breaker_ignores_4xx_trips_on_5xx_and_degrades_to_dlq() {
        let mode = Arc::new(AtomicUsize::new(0));
        let mode_ref = mode.clone();
        let api = MockApi::spawn(move |_body| match mode_ref.load(Ordering::SeqCst) {
            0 => (400, r#"{"error":"bad request"}"#.to_string()),
            1 => (503, r#"{"error":"upstream down"}"#.to_string()),
            _ => (200, ok_completion("recovered", None)),
        });

        let clock = MockClock::auto_advance();
        let processor = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "concurrency": 1,
                    "retry_count": 1,
                    "circuit_breaker": {
                        "failure_threshold": 2,
                        "cooldown_ms": 5000,
                        "half_open_max_calls": 1
                    }
                }),
            ),
            clock.clone(),
        )
        .unwrap();
        processor.set_error_policy(ProcessorOnError::Dlq).unwrap();
        let metrics = Arc::new(ChainMetrics::default());
        processor.set_metrics(metrics.clone());

        // 4xx never retries and never opens circuit breaker.
        mode.store(0, Ordering::SeqCst);
        let ProcessResult::Single(out) = processor
            .process(text_batch(vec![Some("a"), Some("b"), Some("c")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        assert_eq!(out.num_rows(), 3);
        assert_eq!(api.requests().len(), 3);
        assert_eq!(metrics.snapshot().ai_circuit_open_total, 0);

        // 2 consecutive logical 503s (with retry_count=1 => 2 HTTPs each => +4 HTTPs) open circuit.
        mode.store(1, Ordering::SeqCst);
        let ProcessResult::Single(_) = processor
            .process(text_batch(vec![Some("x"), Some("y")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        assert_eq!(api.requests().len(), 7);
        assert_eq!(metrics.snapshot().ai_circuit_open_total, 1);

        // While open: DLQ batch marks both rows with circuit-open error, ZERO HTTP, ZERO retries.
        mode.store(2, Ordering::SeqCst);
        let ProcessResult::Single(out) = processor
            .process(text_batch(vec![Some("z1"), Some("z2")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        let errs = out
            .column_by_name(ROW_ERROR_COLUMN)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert!(errs.value(0).contains("circuit breaker is open"));
        assert!(errs.value(1).contains("circuit breaker is open"));
        assert_eq!(api.requests().len(), 7, "open breaker must send 0 HTTPs");
        assert_eq!(metrics.snapshot().ai_circuit_rejected_total, 2);
        assert_eq!(metrics.snapshot().ai_retries_total, 2);

        // Cooldown elapses -> half-open probe succeeds -> closes circuit!
        clock.advance(Duration::from_millis(5_000));
        let ProcessResult::Single(out) = processor
            .process(text_batch(vec![Some("probe"), Some("after-close")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        assert!(out.column_by_name(ROW_ERROR_COLUMN).is_none());
        assert_eq!(api.requests().len(), 9);
        let snap = metrics.snapshot();
        assert_eq!(snap.ai_requests_total, 9);
        assert_eq!(snap.ai_errors_total, 7);
        assert_eq!(snap.ai_circuit_open_total, 1);
        assert_eq!(snap.ai_circuit_rejected_total, 2);
        assert!(snap.ai_latency_us_total > 0);
    }

    #[tokio::test]
    async fn structured_output_empty_content_triggers_correction_retry_and_recovers() {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_ref = calls.clone();
        let api = MockApi::spawn(move |_body| {
            if calls_ref.fetch_add(1, Ordering::SeqCst) == 0 {
                // Empty completion content: must reach output_schema validation and trigger
                // correction retry rather than aborting with "no choice content".
                (200, ok_completion("", None))
            } else {
                (200, ok_completion(r#"{"category":"ops"}"#, None))
            }
        });

        let clock = MockClock::auto_advance();
        let processor = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "output_schema": {
                        "type": "object",
                        "properties": {"category": {"type": "string"}},
                        "required": ["category"]
                    },
                    "validation_retries": 1
                }),
            ),
            clock,
        )
        .unwrap();
        let metrics = Arc::new(ChainMetrics::default());
        processor.set_metrics(metrics.clone());

        let ProcessResult::Single(out) = processor
            .process(text_batch(vec![Some("classify")]))
            .await
            .unwrap()
        else {
            panic!("expected Single");
        };
        let resp = out
            .column_by_name("response")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(resp.value(0), r#"{"category":"ops"}"#);
        assert_eq!(api.requests().len(), 2);
        let snap = metrics.snapshot();
        assert_eq!(snap.ai_requests_total, 2);
        assert_eq!(snap.ai_validation_failures_total, 1);
        assert_eq!(snap.ai_errors_total, 0);
    }

    #[tokio::test]
    async fn http_200_parse_error_still_settles_usage_tokens_and_metrics() {
        // HTTP 200 with empty choices (`choices: []`) but valid provider `usage`:
        // fails deterministically, yet still settles 150 tokens into the TPM bucket
        // and metrics so repeated bad payloads cannot bypass `tokens_per_minute`.
        let api = MockApi::spawn(|_body| {
            (
                200,
                r#"{"choices":[],"usage":{"prompt_tokens":150,"completion_tokens":0,"total_tokens":150}}"#
                    .to_string(),
            )
        });

        let clock = MockClock::auto_advance();
        let processor = build_llm(
            base_cfg(
                api.addr,
                json!({
                    "rate_limit": {
                        "tokens_per_minute": 100,
                        "max_wait_ms": 0
                    }
                }),
            ),
            clock,
        )
        .unwrap();
        let metrics = Arc::new(ChainMetrics::default());
        processor.set_metrics(metrics.clone());

        // Call 1: fails with "no choice content", settles 150 tokens (balance -> -50).
        let err = processor
            .process(text_batch(vec![Some("12345678")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("no choice content"), "{err}");

        // Call 2: immediately hits rate-limit timeout because balance is negative (-50)
        // and max_wait_ms=0, proving the 150 tokens from call 1 were actually settled!
        let err2 = processor
            .process(text_batch(vec![Some("next")]))
            .await
            .unwrap_err()
            .to_string();
        assert!(err2.contains("token budget exhausted"), "{err2}");
        assert_eq!(api.requests().len(), 1, "second call must not send HTTP");

        let snap = metrics.snapshot();
        assert_eq!(snap.ai_requests_total, 2);
        assert_eq!(snap.ai_errors_total, 2);
        assert_eq!(snap.ai_tokens_in_total, 150);
        assert_eq!(snap.ai_rate_limit_timeouts_total, 1);
    }
}
