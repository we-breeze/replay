//! One cancellable deadline shared by a sequence of operations.

#[cfg(brz_replay_timer)]
mod controlled;

use ::tokio::time::Instant;
use std::{fmt, future::Future, io, sync::Arc, time::Duration};

/// A managed Session deadline. Dropping it cancels the registration.
#[derive(Debug)]
pub struct Deadline {
    at: Instant,
    #[cfg(brz_replay_timer)]
    controlled: Option<controlled::Wait>,
}

/// The deadline elapsed or its controller could no longer enforce it.
#[derive(Clone, Debug)]
pub enum DeadlineError {
    Elapsed,
    Control(Arc<io::Error>),
}

impl fmt::Display for DeadlineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Elapsed => f.write_str("deadline elapsed"),
            Self::Control(error) => write!(f, "Replay timer controller failed: {error}"),
        }
    }
}

impl std::error::Error for DeadlineError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Elapsed => None,
            Self::Control(error) => Some(error.as_ref()),
        }
    }
}

impl Deadline {
    /// Start one deadline. In a Replay build a named stream registers at
    /// creation. With no stream or in an ordinary build it uses Tokio time.
    pub fn until(site: &'static str, stream: Option<&str>, at: Instant) -> Self {
        #[cfg(not(brz_replay_timer))]
        let _ = (site, stream);
        Self {
            at,
            #[cfg(brz_replay_timer)]
            controlled: stream.map(|stream| {
                let path = std::env::var_os(crate::TIMER_SOCKET_ENV);
                controlled::Wait::start(super::timer_socket_path(path.as_deref()), site, stream, at)
            }),
        }
    }

    /// Original Tokio instant supplied at construction.
    pub fn instant(&self) -> Instant {
        self.at
    }

    /// Whether the deadline or an earlier independent caller limit has passed.
    /// A lost controller also closes the deadline.
    pub fn expired(&self, limit: Instant) -> bool {
        self.remaining(limit) == Some(Duration::ZERO)
    }

    /// Remaining duration when known. A pending controller owns its clock;
    /// the time remaining is unknown until it wakes or a shorter limit expires.
    pub fn remaining(&self, limit: Instant) -> Option<Duration> {
        #[cfg(brz_replay_timer)]
        if let Some(wait) = &self.controlled {
            return (wait.ended() || (limit < self.at && Instant::now() >= limit))
                .then_some(Duration::ZERO);
        }
        Some(self.at.min(limit).saturating_duration_since(Instant::now()))
    }

    /// Run an operation with this deadline and the caller's independent limit.
    /// Dropping the returned future leaves the shared deadline active.
    pub async fn timeout_at<F: Future>(
        &self,
        limit: Instant,
        operation: F,
    ) -> Result<F::Output, DeadlineError> {
        #[cfg(brz_replay_timer)]
        if let Some(wait) = &self.controlled {
            let operation = async {
                if limit < self.at {
                    wall_timeout(limit, operation).await
                } else {
                    Ok(operation.await)
                }
            };
            return ::tokio::select! {
                biased;
                error = wait.terminal() => Err(error),
                result = operation => result,
            };
        }
        wall_timeout(self.at.min(limit), operation).await
    }

    /// Cancel the managed registration. Subsequent calls use the original
    /// Tokio instant.
    pub fn cancel(&mut self) {
        #[cfg(brz_replay_timer)]
        self.controlled.take();
    }
}

async fn wall_timeout<F: Future>(at: Instant, operation: F) -> Result<F::Output, DeadlineError> {
    ::tokio::time::timeout_at(at, operation)
        .await
        .map_err(|_| DeadlineError::Elapsed)
}

#[cfg(test)]
mod tests;
