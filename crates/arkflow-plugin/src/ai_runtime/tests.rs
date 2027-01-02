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

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use arkflow_core::executor::metrics::ChainMetrics;
use arkflow_core::Error;
use serde_json::json;

use super::circuit_breaker::AiCircuitBreaker;
use super::clock::MockClock;
use super::rate_limit::AiRateLimiter;
use super::usage::{estimate_tokens, RawUsage, SettledUsage};
use super::validation::{build_correction_message, OutputValidator};
use super::{
    validate_circuit_breaker, validate_rate_limit, AiCircuitBreakerConfig, AiRateLimitConfig,
};

#[test]
fn usage_prefers_provider_counts_and_falls_back_to_ceil_div_4() {
    assert_eq!(estimate_tokens(0), 0);
    assert_eq!(estimate_tokens(1), 1);
    assert_eq!(estimate_tokens(4), 1);
    assert_eq!(estimate_tokens(5), 2);
    assert_eq!(estimate_tokens(9), 3);

    // Provider usage present (llm).
    let settled = SettledUsage::from_raw(
        Some(RawUsage {
            prompt_tokens: Some(100),
            completion_tokens: Some(40),
            total_tokens: Some(140),
        }),
        4,
        4,
        true,
    );
    assert_eq!(
        settled,
        SettledUsage {
            tokens_in: 100,
            tokens_out: 40,
            budget_tokens: 140,
        }
    );

    // Provider usage absent (llm): ceil(chars/4) for both legs.
    let est_llm = SettledUsage::from_raw(None, 13, 9, true);
    assert_eq!(
        est_llm,
        SettledUsage {
            tokens_in: 4,
            tokens_out: 3,
            budget_tokens: 7,
        }
    );

    // Provider usage present (embedding, even when only total_tokens is set).
    let emb_total_only = SettledUsage::from_raw(
        Some(RawUsage {
            prompt_tokens: None,
            completion_tokens: None,
            total_tokens: Some(12),
        }),
        100,
        0,
        false,
    );
    assert_eq!(
        emb_total_only,
        SettledUsage {
            tokens_in: 12,
            tokens_out: 0,
            budget_tokens: 12,
        }
    );

    // Provider usage absent (embedding).
    let est_emb = SettledUsage::from_raw(None, 9, 0, false);
    assert_eq!(
        est_emb,
        SettledUsage {
            tokens_in: 3,
            tokens_out: 0,
            budget_tokens: 3,
        }
    );
}

#[tokio::test]
async fn rpm_burst_waits_for_refill_and_enforces_max_wait() {
    let clock = MockClock::manual();
    let limiter = AiRateLimiter::new(Some(60), None, 1500, clock.clone());

    // Initial burst equals capacity (60) with zero wait.
    for _ in 0..60 {
        let waited = limiter.acquire("LLM API").await.unwrap();
        assert_eq!(waited, Duration::ZERO);
    }

    // 61st request must wait ~1s (60 rpm = 1 req/s); dropping the future while
    // waiting must NOT consume a token (cancel safety).
    let cancel_clock = clock.clone();
    tokio::select! {
        _ = limiter.acquire("LLM API") => panic!("must park while bucket is empty"),
        _ = tokio::task::yield_now() => {}
    }
    assert_eq!(limiter.available_request_tokens(), 0.0);
    let _ = cancel_clock;

    // Spawn a waiter, advance clock by 1s, verify it succeeds and records 1s wait.
    let limiter = Arc::new(limiter);
    let waiter_limiter = Arc::clone(&limiter);
    let handle = tokio::spawn(async move { waiter_limiter.acquire("LLM API").await });
    tokio::task::yield_now().await;
    clock.advance(Duration::from_secs(1));
    let waited = handle.await.unwrap().unwrap();
    assert_eq!(waited, Duration::from_secs(1));
    assert!(limiter.available_request_tokens() < 1.0);

    // Now bucket is empty again, and max_wait_ms is 1500ms while 60 rpm needs
    // 1000ms; advance only 500ms (total 1000ms fits) — instead test timeout
    // with a tight max_wait_ms=500ms.
    let tight = AiRateLimiter::new(Some(60), None, 500, clock.clone());
    for _ in 0..60 {
        tight.acquire("LLM API").await.unwrap();
    }
    let err = tight.acquire("LLM API").await.unwrap_err();
    let msg = err.error.to_string();
    assert!(msg.contains("rate limit timeout"), "{msg}");
    assert!(msg.contains("max_wait_ms=500"), "{msg}");
    assert!(msg.contains("requests_per_minute=60"), "{msg}");
}

#[tokio::test]
async fn tpm_negative_balance_waits_until_non_negative() {
    let clock = MockClock::manual();
    // 600 tokens/min = 10 tokens/sec; capacity 600.
    let limiter = Arc::new(AiRateLimiter::new(None, Some(600), 120_000, clock.clone()));

    // Spend 700 tokens -> balance becomes -100 (deficit 100 -> 10s wait at 10 tok/s).
    limiter.settle_tokens(700);
    assert!((limiter.token_balance() - (-100.0)).abs() < 1e-6);

    // Immediate wait with max_wait_ms=5000ms would time out.
    let short = AiRateLimiter::new(None, Some(600), 5_000, clock.clone());
    short.settle_tokens(700);
    let err = short.acquire("LLM API").await.unwrap_err();
    assert!(
        err.error.to_string().contains("token budget exhausted"),
        "{}",
        err.error
    );

    // Sufficient max_wait_ms: parks until +10s, then passes with waited == 10s.
    let waiter_limiter = Arc::clone(&limiter);
    let handle = tokio::spawn(async move { waiter_limiter.acquire("LLM API").await });
    tokio::task::yield_now().await;
    clock.advance(Duration::from_secs(5));
    assert!(!handle.is_finished(), "still negative at +5s (-50 tokens)");
    clock.advance(Duration::from_secs(5));
    let waited = handle.await.unwrap().unwrap();
    assert_eq!(waited, Duration::from_secs(10));
    assert!(limiter.token_balance().abs() < 1e-6);
}

#[tokio::test]
async fn circuit_breaker_lifecycle_threshold_4xx_cooldown_half_open_and_metrics() {
    let clock = MockClock::manual();
    let metrics = ChainMetrics::default();
    let breaker = Arc::new(AiCircuitBreaker::new(
        &AiCircuitBreakerConfig {
            failure_threshold: 2,
            cooldown_ms: 10_000,
            half_open_max_calls: 2,
        },
        clock.clone(),
    ));

    // 4xx / deterministic failures never increment or trip the breaker.
    for _ in 0..5 {
        let permit = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
        permit.record_deterministic_failure();
    }
    assert_eq!(breaker.state_name(), "closed");
    assert_eq!(metrics.ai_circuit_open_total.load(Ordering::Relaxed), 0);

    // 1st transient failure -> still closed.
    let p1 = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    p1.record_transient_failure(Some(&metrics));
    assert_eq!(breaker.state_name(), "closed");
    assert_eq!(metrics.ai_circuit_open_total.load(Ordering::Relaxed), 0);

    // 2nd consecutive transient failure -> opens circuit.
    let p2 = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    p2.record_transient_failure(Some(&metrics));
    assert_eq!(breaker.state_name(), "open");
    assert_eq!(metrics.ai_circuit_open_total.load(Ordering::Relaxed), 1);

    // During cooldown: fast-fails without letting calls through.
    clock.advance(Duration::from_millis(9_999));
    let err = breaker
        .acquire_permit("LLM API", Some(&metrics))
        .err()
        .expect("open breaker must reject");
    assert!(err.to_string().contains("circuit breaker is open"), "{err}");
    assert_eq!(metrics.ai_circuit_rejected_total.load(Ordering::Relaxed), 1);

    // Cooldown elapsed -> half-open allows at most `half_open_max_calls = 2` probes.
    clock.advance(Duration::from_millis(1));
    let probe1 = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    let probe2 = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    assert_eq!(breaker.state_name(), "half_open");
    let err = breaker
        .acquire_permit("LLM API", Some(&metrics))
        .err()
        .expect("3rd concurrent probe must be rejected");
    assert!(err.to_string().contains("half-open"), "{err}");
    assert_eq!(metrics.ai_circuit_rejected_total.load(Ordering::Relaxed), 2);

    // Probe 1 fails transiently -> immediately re-opens and restarts cooldown!
    probe1.record_transient_failure(Some(&metrics));
    assert_eq!(breaker.state_name(), "open");
    assert_eq!(metrics.ai_circuit_open_total.load(Ordering::Relaxed), 2);
    // Completing probe 2 afterwards must not overwrite Open state.
    probe2.record_success();
    assert_eq!(breaker.state_name(), "open");

    // Wait full cooldown again -> both probes succeed -> closes and resets count!
    clock.advance(Duration::from_millis(10_000));
    let probe_a = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    let probe_b = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    probe_a.record_success();
    assert_eq!(breaker.state_name(), "half_open");
    probe_b.record_success();
    assert_eq!(breaker.state_name(), "closed");

    // Failure counter was reset: 1 more transient failure stays closed.
    let p3 = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    p3.record_transient_failure(Some(&metrics));
    assert_eq!(breaker.state_name(), "closed");
}

#[test]
fn validation_rejects_bad_schemas_and_summarizes_up_to_3_errors() {
    // Non-object and illegal meta-schema rejected at compile time.
    assert!(OutputValidator::compile(&json!("not-an-object")).is_err());
    let bad = OutputValidator::compile(&json!({"type": "not_a_real_type"}))
        .err()
        .expect("invalid schema must fail");
    assert!(bad.to_string().contains("output_schema"), "{bad}");

    let validator = OutputValidator::compile(&json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "category": {"type": "string", "enum": ["billing", "ops"]},
            "urgency": {"type": "integer", "minimum": 1, "maximum": 5},
            "tags": {"type": "array", "items": {"type": "string"}}
        },
        "required": ["category", "urgency", "tags"]
    }))
    .unwrap();

    // Valid JSON passes.
    assert!(validator
        .validate_json_text(r#"{"category":"billing","urgency":3,"tags":["a"]}"#)
        .is_ok());

    // Markdown fenced JSON MUST be rejected (strict standard JSON only).
    let fenced = "```json\n{\"category\":\"billing\",\"urgency\":3,\"tags\":[]}\n```";
    let err = validator.validate_json_text(fenced).unwrap_err();
    assert!(err.contains("invalid JSON"), "{err}");

    // Schema violation includes JSON paths and bounds error summary to <= 500 chars.
    let missing_and_bad = r#"{"category":"unknown","urgency":"high","tags":[123,456]}"#;
    let err = validator.validate_json_text(missing_and_bad).unwrap_err();
    assert!(err.contains("/category"), "{err}");
    assert!(err.contains("/urgency"), "{err}");
    assert!(err.contains("/tags/0"), "{err}");
    assert!(
        err.chars().count() <= 500,
        "summary too long: {}",
        err.len()
    );

    // Correction prompt embeds summary without exceeding cap.
    let prompt = build_correction_message(&"x".repeat(800));
    assert!(prompt.contains("Return ONLY valid raw JSON"));
    assert!(prompt.contains(&"x".repeat(500)));
    assert!(!prompt.contains(&"x".repeat(501)));
}

#[test]
fn config_validation_rejects_out_of_domain_values() {
    let ok_rl = AiRateLimitConfig::default();
    assert!(validate_rate_limit("llm processor", &ok_rl).is_ok());

    for bad in [
        AiRateLimitConfig {
            requests_per_minute: Some(0),
            ..Default::default()
        },
        AiRateLimitConfig {
            tokens_per_minute: Some(0),
            ..Default::default()
        },
        AiRateLimitConfig {
            max_wait_ms: 300_001,
            ..Default::default()
        },
    ] {
        let err = validate_rate_limit("llm processor", &bad).unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
    }

    let ok_cb = AiCircuitBreakerConfig::default();
    assert!(validate_circuit_breaker("llm processor", &ok_cb).is_ok());

    for bad in [
        AiCircuitBreakerConfig {
            failure_threshold: 0,
            ..Default::default()
        },
        AiCircuitBreakerConfig {
            failure_threshold: 101,
            ..Default::default()
        },
        AiCircuitBreakerConfig {
            cooldown_ms: 999,
            ..Default::default()
        },
        AiCircuitBreakerConfig {
            cooldown_ms: 3_600_001,
            ..Default::default()
        },
        AiCircuitBreakerConfig {
            half_open_max_calls: 0,
            ..Default::default()
        },
        AiCircuitBreakerConfig {
            half_open_max_calls: 11,
            ..Default::default()
        },
    ] {
        let err = validate_circuit_breaker("llm processor", &bad).unwrap_err();
        assert!(matches!(err, Error::Config(_)), "{err:?}");
    }
}

#[tokio::test]
async fn stale_half_open_probe_completion_and_drop_are_ignored_in_next_round() {
    let clock = MockClock::manual();
    let metrics = ChainMetrics::default();
    let breaker = Arc::new(AiCircuitBreaker::new(
        &AiCircuitBreakerConfig {
            failure_threshold: 1,
            cooldown_ms: 1_000,
            half_open_max_calls: 2,
        },
        clock.clone(),
    ));

    // Trip circuit open.
    let p = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    p.record_transient_failure(Some(&metrics));
    assert_eq!(breaker.state_name(), "open");

    // Round 1 half-open: admit probes A and B.
    clock.advance(Duration::from_millis(1_000));
    let probe_a = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    let probe_b = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    assert_eq!(breaker.state_name(), "half_open");

    // Probe A fails -> circuit reopens (round 1 ends while probe B is still pending).
    probe_a.record_transient_failure(Some(&metrics));
    assert_eq!(breaker.state_name(), "open");
    assert_eq!(metrics.ai_circuit_open_total.load(Ordering::Relaxed), 2);

    // Cooldown elapses -> Round 2 half-open admits probes C and D (saturated at 2).
    clock.advance(Duration::from_millis(1_000));
    let probe_c = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    let probe_d = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    assert!(breaker.acquire_permit("LLM API", Some(&metrics)).is_err());

    // Stale probe B from round 1 succeeds AND another stale drop happens:
    // neither may modify round 2's counters or close the breaker while D is pending.
    probe_b.record_success();
    assert_eq!(
        breaker.state_name(),
        "half_open",
        "stale round-1 probe completion must not affect round 2"
    );

    // C succeeds -> still half_open (waiting on D).
    probe_c.record_success();
    assert_eq!(breaker.state_name(), "half_open");
    // Still rejects 3rd concurrent probe because stale B did not free a slot.
    assert!(breaker.acquire_permit("LLM API", Some(&metrics)).is_err());

    // D succeeds -> all round-2 probes succeeded -> closed!
    probe_d.record_success();
    assert_eq!(breaker.state_name(), "closed");

    // Now test stale probe DROP after a new round opens: must not free a slot in round 3.
    let p2 = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    p2.record_transient_failure(Some(&metrics));
    clock.advance(Duration::from_millis(1_000));
    let r2_a = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    let r2_b = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    r2_a.record_transient_failure(Some(&metrics));
    clock.advance(Duration::from_millis(1_000));
    let _r3_c = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    let _r3_d = breaker.acquire_permit("LLM API", Some(&metrics)).unwrap();
    drop(r2_b);
    assert!(
        breaker.acquire_permit("LLM API", Some(&metrics)).is_err(),
        "dropping stale round-2 probe must not free a round-3 probe slot"
    );
}

#[tokio::test]
async fn rate_limit_rejects_admission_when_wakeup_exceeds_max_wait_ms() {
    // 60 rpm = 1 token/sec, max_wait_ms = 1500ms.
    // Drain initial burst, start waiting (needs 1000ms <= 1500ms),
    // then simulate executor wakeup delay to +2000ms (> 1500ms):
    // acquire MUST time out and MUST NOT consume the refilled token.
    let clock = MockClock::manual();
    let limiter = Arc::new(AiRateLimiter::new(Some(60), None, 1500, clock.clone()));
    for _ in 0..60 {
        limiter.acquire("LLM API").await.unwrap();
    }

    let waiter_limiter = Arc::clone(&limiter);
    let handle = tokio::spawn(async move { waiter_limiter.acquire("LLM API").await });
    tokio::task::yield_now().await;
    // Advance past both the 1000ms refill and the 1500ms deadline in one jump.
    clock.advance(Duration::from_millis(2_000));
    let err = handle
        .await
        .unwrap()
        .expect_err("delayed wakeup past max_wait_ms must time out");
    assert!(
        err.error.to_string().contains("exceeded max_wait_ms=1500"),
        "{err:?}"
    );
    assert_eq!(err.waited, Duration::from_millis(2_000));
    assert!(
        limiter.available_request_tokens() >= 1.0,
        "timed-out wakeup must not deduct the refilled token"
    );

    // Immediate admission with max_wait_ms=0 still succeeds when capacity is available.
    let zero_wait = AiRateLimiter::new(Some(60), Some(600), 0, clock.clone());
    let waited = zero_wait.acquire("LLM API").await.unwrap();
    assert_eq!(waited, Duration::ZERO);

    // Token-budget-only path also rejects delayed wakeup past max_wait_ms.
    let tpm_limiter = Arc::new(AiRateLimiter::new(None, Some(600), 1_500, clock.clone()));
    tpm_limiter.settle_tokens(650); // balance = -50 -> needs 5s (> 1.5s)
    let err = tpm_limiter.acquire("LLM API").await.unwrap_err();
    assert!(err.error.to_string().contains("token budget exhausted"));
}

#[test]
fn extract_raw_usage_reads_json_and_sse_bodies() {
    let json_body =
        r#"{"choices":[],"usage":{"prompt_tokens":150,"completion_tokens":0,"total_tokens":150}}"#;
    let u = super::usage::extract_raw_usage(json_body).expect("json usage");
    assert_eq!(u.prompt_tokens, Some(150));
    assert_eq!(u.total_tokens, Some(150));

    let sse_body = concat!(
        "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
        "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":5,\"total_tokens\":25}}\n\n",
        "data: {\"error\":\"mid-stream failure\"}\n\n"
    );
    let u2 = super::usage::extract_raw_usage(sse_body).expect("sse usage");
    assert_eq!(u2.prompt_tokens, Some(20));
    assert_eq!(u2.completion_tokens, Some(5));
    assert_eq!(u2.total_tokens, Some(25));

    assert!(super::usage::extract_raw_usage("not json").is_none());
}

#[tokio::test]
async fn http_4xx_truncated_body_is_deterministic_and_does_not_trip_breaker() {
    use std::io::{Read, Write};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let hits = Arc::new(AtomicUsize::new(0));
    let hits_ref = hits.clone();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let hits_ref = hits_ref.clone();
            std::thread::spawn(move || {
                let mut stream = stream;
                let mut buf = [0u8; 1024];
                let _ = stream.read(&mut buf);
                hits_ref.fetch_add(1, Ordering::SeqCst);
                // Advertise 100 bytes but close after 5 bytes -> body read error on HTTP 400.
                let _ = stream.write_all(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 100\r\nConnection: close\r\n\r\nshort",
                );
                let _ = stream.flush();
            });
        }
    });

    let clock = MockClock::auto_advance();
    let runtime = super::AiRuntime::build_with_clock(
        "test",
        5_000,
        &format!("http://{addr}"),
        None,
        Some(&AiCircuitBreakerConfig {
            failure_threshold: 1,
            cooldown_ms: 10_000,
            half_open_max_calls: 1,
        }),
        clock,
    )
    .unwrap();
    let retry_config = crate::retry::RetryConfig {
        max_attempts: 3, // retry_count = 2
        ..Default::default()
    };
    let metrics = ChainMetrics::default();

    let err = runtime
        .execute_call(
            "Test API",
            "test op",
            &retry_config,
            Some(&metrics),
            4,
            true,
            |client| {
                client
                    .post(format!("http://{addr}/v1"))
                    .json(&json!({"x": 1}))
            },
            |_body| Ok(((), None)),
            |_| 0,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("response read failed"), "{err}");
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "400 with truncated body must not be retried"
    );
    assert_eq!(
        metrics.ai_circuit_open_total.load(Ordering::Relaxed),
        0,
        "400 with truncated body must not open circuit breaker"
    );
    assert!(
        matches!(
            runtime.circuit_breaker.as_ref().unwrap().state_name(),
            "closed"
        ),
        "breaker must remain closed after 400 truncated body"
    );
}
