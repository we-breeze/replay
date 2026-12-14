//! Tokio waits that can be controlled by Replay.

mod deadline;
mod process;
#[cfg(not(brz_replay_timer))]
#[doc(hidden)]
pub use ::tokio::time::timeout as native_timeout;
pub use deadline::{Deadline, DeadlineError};
pub use process::ProcessTimer;
#[cfg(brz_replay_timer)]
#[doc(hidden)]
pub use process::timeout_for_request;
#[cfg(brz_replay_timer)]
pub(crate) use process::with_process_timers;
#[doc(hidden)]
pub use process::{poll_stream, sleep_for_process, sleep_for_request};

use ::tokio::time::Instant;
#[cfg(brz_replay_timer)]
use std::ffi::OsStr;
#[cfg(brz_replay_timer)]
use std::path::Path;
use std::{io, time::Duration};

#[cfg(brz_replay_timer)]
const BUILD_SOCKET: &str = env!("BRZ_REPLAY_TIMER_SOCKET");

/// Identifies one logical wait and the input the Target has processed.
#[derive(Debug, Clone, Copy)]
pub struct TimerKey<'a> {
    pub case_id: &'a str,
    pub site: &'a str,
    pub stream: &'a str,
    /// One-based occurrence of this wait site in the stream.
    pub occurrence: u64,
    /// Last application input ordinal processed by Target. Zero denotes no input.
    pub consumed_through: u64,
}

/// Wait for a duration with the same Replay and cancellation behavior as
/// [`sleep_until`].
pub async fn sleep(key: TimerKey<'_>, duration: Duration) -> io::Result<()> {
    let deadline = Instant::now().checked_add(duration).ok_or_else(|| {
        io::Error::new(io::ErrorKind::InvalidInput, "timer duration is too large")
    })?;
    sleep_until(key, deadline).await
}

/// Wait until the Tokio deadline. Builds with `BRZ_REPLAY_TIMER_SOCKET` set
/// follow that controller's decision. A nonempty setting at runtime overrides
/// the build-time socket path in those builds.
///
/// Create and pin one Future per logical wait if it participates in a
/// `select!` loop. Dropping the Future cancels the wait.
pub async fn sleep_until(key: TimerKey<'_>, deadline: Instant) -> io::Result<()> {
    #[cfg(brz_replay_timer)]
    {
        let override_path = std::env::var_os(crate::TIMER_SOCKET_ENV);
        sleep_until_on(timer_socket_path(override_path.as_deref()), key, deadline).await
    }
    #[cfg(not(brz_replay_timer))]
    {
        let _ = key;
        ::tokio::time::sleep_until(deadline).await;
        Ok(())
    }
}

#[cfg(brz_replay_timer)]
pub(crate) fn timer_socket_path(override_path: Option<&OsStr>) -> &Path {
    Path::new(
        override_path
            .filter(|path| !path.is_empty())
            .unwrap_or(OsStr::new(BUILD_SOCKET)),
    )
}

/// Wait using the given Replay timer socket.
#[cfg(all(brz_replay_timer, unix))]
pub async fn sleep_until_on(socket: &Path, key: TimerKey<'_>, deadline: Instant) -> io::Result<()> {
    use crate::wire::{self, End, Outcome, Registration, VERSION};
    use ::tokio::{io::BufReader, net::UnixStream};

    let mut registration = Registration {
        version: VERSION,
        case_id: key.case_id.into(),
        site: key.site.into(),
        stream: key.stream.into(),
        occurrence: key.occurrence,
        consumed_through: key.consumed_through,
        delay_micros: None,
    };
    registration.validate()?;
    let mut connection = BufReader::new(UnixStream::connect(socket).await?);
    let remaining = deadline.saturating_duration_since(Instant::now());
    registration.delay_micros = Some(
        remaining
            .as_nanos()
            .div_ceil(1_000)
            .try_into()
            .unwrap_or(u64::MAX),
    );
    wire::write_frame(connection.get_mut(), &registration).await?;
    match wire::read_frame(&mut connection).await? {
        Outcome::Wake => wire::write_frame(connection.get_mut(), &End::End).await,
        Outcome::WallClock => {
            drop(connection);
            ::tokio::time::sleep_until(deadline).await;
            Ok(())
        }
        Outcome::Error { message } => Err(io::Error::other(message)),
    }
}

/// Wait using the given Replay timer socket.
#[cfg(all(brz_replay_timer, not(unix)))]
pub async fn sleep_until_on(_: &Path, _: TimerKey<'_>, _: Instant) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "Replay timer sockets require Unix",
    ))
}

#[cfg(test)]
mod tests;
