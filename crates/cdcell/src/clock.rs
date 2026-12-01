// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The wall clock (lease expiry, `planned_at`, `__ingested_at`), with a
//! test mode that follows tokio's (pausable) clock.

use tokio::time::Instant;

static TEST_CLOCK: std::sync::OnceLock<(i64, Instant)> = std::sync::OnceLock::new();

/// Tests: derive the wall clock from tokio's clock (start time + elapsed),
/// so paused and advanced time moves lease expiry and capture times too.
/// Production never calls this and reads the system clock.
pub fn use_test_clock() {
    TEST_CLOCK.get_or_init(|| (system_us(), Instant::now()));
}

fn system_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

/// Wall clock, µs since the epoch.
pub fn now_us() -> i64 {
    match TEST_CLOCK.get() {
        Some((start_us, start)) => start_us + start.elapsed().as_micros() as i64,
        None => system_us(),
    }
}

/// Wall clock, ms since the epoch.
pub fn now_ms() -> i64 {
    now_us() / 1000
}
