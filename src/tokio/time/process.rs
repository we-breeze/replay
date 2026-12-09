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

/// Build the stream used by the process polling macro.
#[doc(hidden)]
pub fn poll_stream<F, Fut, T>(
    site: &'static str,
    stream: impl ToString,
    interval: Duration,
    first_immediate: bool,
    poll: F,
) -> impl futures_util::Stream<Item = T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let timer = ProcessTimer::new(site, stream);
    futures_util::stream::unfold(
        (first_immediate, timer, poll),
        move |(immediate, mut timer, mut poll)| async move {
            if !immediate {
                timer.sleep(interval).await;
            }
            Some((poll().await, (false, timer, poll)))
        },
    )
}

/// Create a process-owned polling stream with one timer per worker.
///
/// Each wait begins after the previous poll finishes. The first poll runs
/// immediately by default. Prefix the arguments with `after_delay,` to
/// wait before the first poll as well.
#[macro_export]
macro_rules! process_poll {
    (after_delay, $site:expr, $stream:expr, tokio::time::sleep($duration:expr), $poll:expr $(,)?) => {
        $crate::tokio::time::poll_stream($site, $stream, $duration, false, $poll)
    };
    ($site:expr, $stream:expr, tokio::time::sleep($duration:expr), $poll:expr $(,)?) => {
        $crate::tokio::time::poll_stream($site, $stream, $duration, true, $poll)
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

    #[::tokio::test(start_paused = true)]
    async fn polling_keeps_the_first_poll_choice_and_waits_after_completion() {
        use futures_util::StreamExt;

        let started = Instant::now();
        let interval = Duration::from_secs(2);
        let polls = crate::process_poll!(
            "recovery.scan",
            17,
            tokio::time::sleep(interval),
            || async {
                ::tokio::time::sleep(Duration::from_secs(1)).await;
                Instant::now()
            }
        );
        ::tokio::pin!(polls);
        assert_eq!(polls.next().await, Some(started + Duration::from_secs(1)));
        assert_eq!(polls.next().await, Some(started + Duration::from_secs(4)));

        let delayed = crate::process_poll!(
            after_delay,
            "recovery.scan",
            18,
            tokio::time::sleep(interval),
            || async { Instant::now() },
        );
        ::tokio::pin!(delayed);
        assert_eq!(delayed.next().await, Some(started + Duration::from_secs(6)));
    }
}
