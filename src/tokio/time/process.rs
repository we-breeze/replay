//! Replay waits for a process-owned task.

use std::{future::Future, time::Duration};

use ::tokio::time::Instant;

use super::{TimerKey, sleep_until};

/// A timer for one background task at a stable wait site.
///
/// Keep one instance per worker and use a stable stream identifier to
/// distinguish workers that run the same code.
pub struct ProcessTimer {
    site: &'static str,
    stream: String,
    occurrence: u64,
}

impl ProcessTimer {
    pub fn new(site: &'static str, stream: impl ToString) -> Self {
        Self {
            site,
            stream: stream.to_string(),
            occurrence: 0,
        }
    }

    /// Start a cancellable wait. If the Replay controller is unavailable,
    /// wait until the original Tokio deadline.
    pub fn sleep(&mut self, duration: Duration) -> impl Future<Output = ()> + '_ {
        let deadline = Instant::now().checked_add(duration);
        async move {
            let Some(deadline) = deadline else {
                ::tokio::time::sleep(duration).await;
                return;
            };
            self.occurrence += 1;
            let key = TimerKey {
                case_id: "session",
                site: self.site,
                stream: &self.stream,
                occurrence: self.occurrence,
                consumed_through: 0,
            };
            if let Err(error) = sleep_until(key, deadline).await {
                tracing::warn!(
                    %error,
                    site = key.site,
                    stream = key.stream,
                    "Replay process timer will use its Tokio deadline"
                );
                ::tokio::time::sleep_until(deadline).await;
            }
        }
    }
}

/// Mark a Tokio sleep as Replay-controlled for the given process timer.
///
/// The expansion returns a future. Await it or pin it for use in a select loop.
#[macro_export]
macro_rules! process_sleep {
    ($timer:expr, tokio::time::sleep($duration:expr) $(,)?) => {
        ($timer).sleep($duration)
    };
}

#[cfg(all(test, not(brz_replay_timer)))]
mod tests {
    use super::*;

    #[::tokio::test(start_paused = true)]
    async fn marked_waits_keep_the_tokio_interval_and_count_per_worker() {
        let started = Instant::now();
        let mut first = ProcessTimer::new("recovery.poll", 17);
        let mut second = ProcessTimer::new("recovery.poll", 18);
        let interval = Duration::from_secs(1);
        crate::process_sleep!(first, tokio::time::sleep(interval)).await;
        crate::process_sleep!(first, tokio::time::sleep(interval)).await;
        crate::process_sleep!(second, tokio::time::sleep(interval)).await;
        assert_eq!(started.elapsed(), Duration::from_secs(3));
        assert_eq!(first.occurrence, 2);
        assert_eq!(second.occurrence, 1);
    }
}
