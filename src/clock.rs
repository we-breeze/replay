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

/// Wall time for date-based decisions in background jobs. Managed Replay
/// samples the last delivered event. This clock never schedules Tokio waits.
pub async fn process_now() -> std::io::Result<SystemTime> {
    #[cfg(not(brz_replay_timer))]
    return Ok(SystemTime::now());
    #[cfg(brz_replay_timer)]
    {
        let path = std::env::var_os(crate::TIMER_SOCKET_ENV);
        let socket = crate::tokio::time::timer_socket_path(path.as_deref());
        tokio::time::timeout(Duration::from_secs(5), session_time(socket)).await?
    }
}

#[cfg(brz_replay_timer)]
async fn session_time(socket: &std::path::Path) -> std::io::Result<SystemTime> {
    use crate::wire;
    use tokio::{io::BufReader, net::UnixStream};
    #[derive(serde::Serialize)]
    struct Sample {
        version: u16,
        clock: &'static str,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Reading {
        unix_micros: u64,
    }
    let mut stream = UnixStream::connect(socket).await?;
    wire::write_frame(
        &mut stream,
        &Sample {
            version: wire::VERSION,
            clock: "session",
        },
    )
    .await?;
    let reading: Reading = wire::read_frame(&mut BufReader::new(stream)).await?;
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_micros(reading.unix_micros))
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid Replay clock"))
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

    #[tokio::test]
    async fn background_clock_uses_session_time() -> std::io::Result<()> {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("clock.sock");
        let listener = tokio::net::UnixListener::bind(&path)?;
        let server = async {
            let (mut stream, _) = listener.accept().await?;
            let mut line = String::new();
            BufReader::new(&mut stream).read_line(&mut line).await?;
            assert_eq!(line.trim(), r#"{"version":1,"clock":"session"}"#);
            stream.write_all(b"{\"unix_micros\":1234567}\n").await
        };
        let (at, ()) = tokio::try_join!(session_time(&path), server)?;
        assert_eq!(at, SystemTime::UNIX_EPOCH + Duration::from_micros(1234567));
        Ok(())
    }
}
