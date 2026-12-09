//! Clock samples for elapsed-time decisions during an inbound request.

use std::time::{Duration, SystemTime};

use brz_ctx::Context;
use tokio::time::Instant;

/// Source request timestamp supplied by the managed Replay HTTP ingress.
pub const SOURCE_TIMESTAMP_HEADER: &str = "x-traffic-e2e-source-timestamp";

#[cfg(brz_replay_timer)]
#[derive(Clone, Copy)]
struct SourceTime(SystemTime);

/// Attach an RFC 3339 Source timestamp to a validated Replay request context.
/// Ordinary builds preserve the application context.
#[doc(hidden)]
pub fn with_source_timestamp(context: Context, timestamp: &[u8]) -> Context {
    #[cfg(brz_replay_timer)]
    if let Some(timestamp) = std::str::from_utf8(timestamp)
        .ok()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
    {
        return context.with_value(SourceTime(timestamp.into()));
    }
    let _ = timestamp;
    context
}

/// Return the recorded ingress time of the active Replay request.
pub fn source_timestamp() -> Option<SystemTime> {
    #[cfg(brz_replay_timer)]
    return Context::with_current(|ctx| ctx.get::<SourceTime>().map(|time| time.0)).flatten();
    #[cfg(not(brz_replay_timer))]
    None
}

/// A sample of the active request clock, or the local monotonic clock when the
/// request has no Source time. This clock measures age and does not drive waits.
#[derive(Clone, Copy, Debug)]
pub struct ClockInstant(Reading);

#[derive(Clone, Copy, Debug)]
enum Reading {
    Local(Instant),
    #[cfg(brz_replay_timer)]
    Source(SystemTime),
}

impl ClockInstant {
    pub fn now() -> Self {
        #[cfg(brz_replay_timer)]
        if let Some(timestamp) = source_timestamp() {
            return Self(Reading::Source(timestamp));
        }
        Self(Reading::Local(Instant::now()))
    }

    /// Return elapsed time when both samples share a clock and are in order.
    pub fn checked_duration_since(self, earlier: Self) -> Option<Duration> {
        match (self.0, earlier.0) {
            (Reading::Local(now), Reading::Local(earlier)) => now.checked_duration_since(earlier),
            #[cfg(brz_replay_timer)]
            (Reading::Source(now), Reading::Source(earlier)) => now.duration_since(earlier).ok(),
            #[cfg(brz_replay_timer)]
            _ => None,
        }
    }
}

#[cfg(all(test, brz_replay_timer))]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn recorded_requests_measure_source_time_after_a_local_delay() {
        let first = with_source_timestamp(Context::request(), b"2026-12-09T08:28:48.1Z");
        let next = with_source_timestamp(Context::request(), b"2026-12-09T08:29:07.1Z");
        let stored = first.scope(async { ClockInstant::now() }).await;
        tokio::time::advance(Duration::from_secs(63)).await;
        let now = next.scope(async { ClockInstant::now() }).await;
        assert_eq!(
            now.checked_duration_since(stored),
            Some(Duration::from_secs(19))
        );
        assert_eq!(stored.checked_duration_since(now), None);
        assert_eq!(ClockInstant::now().checked_duration_since(stored), None);
    }
}
