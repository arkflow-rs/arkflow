use super::*;

fn watermarks(
    now: std::time::Instant,
    entries: &[(usize, i64, std::time::Duration)],
) -> BTreeMap<usize, (i64, std::time::Instant)> {
    entries
        .iter()
        .map(|(index, value, age)| (*index, (*value, now - *age)))
        .collect()
}

#[test]
fn silent_input_no_longer_freezes_the_frontier() {
    // Input 1 never reported a watermark and has been idle since the
    // chain started: excluded, so the frontier follows input 0 alone.
    let now = std::time::Instant::now();
    let started = now - std::time::Duration::from_secs(600);
    let marks = watermarks(now, &[(0, 1_000, std::time::Duration::from_secs(1))]);
    assert_eq!(
        effective_watermark(
            &marks,
            &BTreeSet::new(),
            2,
            now,
            started,
            WATERMARK_INPUT_IDLE_TIMEOUT
        ),
        Some(1_000)
    );
}

#[test]
fn all_recent_inputs_must_report_before_the_first_frontier() {
    // Input 1 is recently active but has not reported yet: the gate
    // holds (same semantics as before idle exclusion existed).
    let now = std::time::Instant::now();
    let started = now - std::time::Duration::from_secs(1);
    let marks = watermarks(now, &[(0, 1_000, std::time::Duration::ZERO)]);
    assert_eq!(
        effective_watermark(
            &marks,
            &BTreeSet::new(),
            2,
            now,
            started,
            WATERMARK_INPUT_IDLE_TIMEOUT
        ),
        None
    );
}

#[test]
fn idle_input_is_excluded_until_it_reports_again() {
    let now = std::time::Instant::now();
    let started = now - std::time::Duration::from_secs(400);
    // Input 1's last report is older than the idle timeout: the minimum
    // follows the recent inputs only.
    let idle = watermarks(
        now,
        &[
            (0, 5_000, std::time::Duration::from_secs(1)),
            (1, 2_000, std::time::Duration::from_secs(400)),
        ],
    );
    assert_eq!(
        effective_watermark(
            &idle,
            &BTreeSet::new(),
            2,
            now,
            started,
            WATERMARK_INPUT_IDLE_TIMEOUT
        ),
        Some(5_000)
    );
    // Once it reports again it rejoins the minimum; the caller clamps
    // the forwarded value so the downstream frontier stays monotonic.
    let rejoined = watermarks(
        now,
        &[
            (0, 5_000, std::time::Duration::from_secs(1)),
            (1, 2_000, std::time::Duration::from_secs(1)),
        ],
    );
    assert_eq!(
        effective_watermark(
            &rejoined,
            &BTreeSet::new(),
            2,
            now,
            started,
            WATERMARK_INPUT_IDLE_TIMEOUT
        ),
        Some(2_000)
    );
}

#[test]
fn ended_inputs_stay_excluded() {
    let now = std::time::Instant::now();
    let marks = watermarks(now, &[(0, 9_000, std::time::Duration::from_secs(1))]);
    let mut ended = BTreeSet::new();
    ended.insert(1usize);
    assert_eq!(
        effective_watermark(&marks, &ended, 2, now, now, WATERMARK_INPUT_IDLE_TIMEOUT),
        Some(9_000)
    );
}
/// The default 5-minute timeout itself is part of the contract: a silent
/// input gates the aggregate only while it is plausibly merely slow
/// (within the threshold); past it, progress must continue.
#[test]
fn default_timeout_unfreezes_a_silent_input_only_past_the_threshold() {
    let now = std::time::Instant::now();
    let reported = watermarks(now, &[(0, 2_000, std::time::Duration::ZERO)]);

    // Within the default timeout the silent input still gates.
    let recent_start = now - WATERMARK_INPUT_IDLE_TIMEOUT / 2;
    assert_eq!(
        effective_watermark(
            &reported,
            &BTreeSet::new(),
            2,
            now,
            recent_start,
            WATERMARK_INPUT_IDLE_TIMEOUT
        ),
        None,
        "a silent input within the threshold must keep the aggregate gated"
    );

    // Past the default timeout the silent input is excluded.
    let old_start = now - WATERMARK_INPUT_IDLE_TIMEOUT - std::time::Duration::from_secs(1);
    assert_eq!(
        effective_watermark(
            &reported,
            &BTreeSet::new(),
            2,
            now,
            old_start,
            WATERMARK_INPUT_IDLE_TIMEOUT
        ),
        Some(2_000),
        "a silent input past the default timeout must no longer freeze progress"
    );
}

/// The forward clamp is the monotonicity contract of the whole gate
/// change: a re-joining idle input's stale candidate must not move the
/// frontier backwards, and genuine progress must pass through.
#[test]
fn forwarded_watermark_is_clamped_monotonically() {
    assert_eq!(clamp_forwarded_watermark(None, 1_000), 1_000);
    // Stale rejoin: frozen at the previous frontier.
    assert_eq!(clamp_forwarded_watermark(Some(5_000), 1_000), 5_000);
    // Genuine progress passes through.
    assert_eq!(clamp_forwarded_watermark(Some(5_000), 6_000), 6_000);
    // Equal values are stable.
    assert_eq!(clamp_forwarded_watermark(Some(5_000), 5_000), 5_000);
}
