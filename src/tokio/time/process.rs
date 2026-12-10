//! Replay sleeps scoped to application tasks.

use std::{future::Future, time::Duration};

#[cfg(brz_replay_timer)]
use std::{borrow::Cow, cell::RefCell, collections::HashMap};

use ::tokio::time::Instant;

use super::{TimerKey, sleep_until};

#[cfg(brz_replay_timer)]
::tokio::task_local! {
    static OCCURRENCES: RefCell<HashMap<(&'static str, String), u64>>;
}

#[cfg(brz_replay_timer)]
pub(crate) async fn with_process_timers<F: Future>(future: F) -> F::Output {
    OCCURRENCES.scope(RefCell::default(), future).await
}

#[cfg(brz_replay_timer)]
fn next_occurrence(site: &'static str, stream: &str) -> Option<u64> {
    OCCURRENCES
        .try_with(|occurrences| {
            let mut occurrences = occurrences.borrow_mut();
            let count = occurrences.entry((site, stream.to_owned())).or_default();
            *count += 1;
            *count
        })
        .ok()
}

#[doc(hidden)]
#[cfg(brz_replay_timer)]
pub fn sleep_for_process(
    site: &'static str,
    stream: impl ToString,
    duration: Duration,
) -> impl Future<Output = ()> {
    sleep_in_scope(Some(Cow::Borrowed("session")), site, stream, duration)
}

#[cfg(brz_replay_timer)]
fn sleep_in_scope(
    case_id: Option<Cow<'static, str>>,
    site: &'static str,
    stream: impl ToString,
    duration: Duration,
) -> impl Future<Output = ()> {
    let deadline = Instant::now().checked_add(duration);
    let stream = stream.to_string();
    async move {
        let Some(deadline) = deadline else {
            ::tokio::time::sleep(duration).await;
            return;
        };
        let Some(case_id) = case_id else {
            ::tokio::time::sleep_until(deadline).await;
            return;
        };
        let Some(occurrence) = next_occurrence(site, &stream) else {
            tracing::warn!(site, "Replay sleep is outside an SDK task");
            ::tokio::time::sleep_until(deadline).await;
            return;
        };
        sleep_with_fallback(&case_id, site, &stream, occurrence, deadline).await;
    }
}

#[doc(hidden)]
#[cfg(not(brz_replay_timer))]
pub fn sleep_for_process(
    _site: &'static str,
    _stream: impl ToString,
    duration: Duration,
) -> ::tokio::time::Sleep {
    ::tokio::time::sleep(duration)
}

#[doc(hidden)]
#[cfg(brz_replay_timer)]
pub fn sleep_for_request(
    site: &'static str,
    stream: impl ToString,
    duration: Duration,
) -> impl Future<Output = ()> {
    let case = crate::context::active_case_id()
        .ok()
        .flatten()
        .map(|case| Cow::Owned(case.to_string()));
    sleep_in_scope(case, site, stream, duration)
}

#[doc(hidden)]
#[cfg(not(brz_replay_timer))]
pub fn sleep_for_request(
    _site: &'static str,
    _stream: impl ToString,
    duration: Duration,
) -> ::tokio::time::Sleep {
    ::tokio::time::sleep(duration)
}

async fn sleep_with_fallback(
    case_id: &str,
    site: &str,
    stream: &str,
    occurrence: u64,
    deadline: Instant,
) {
    let key = TimerKey {
        case_id,
        site,
        stream,
        occurrence,
        consumed_through: 0,
    };
    if let Err(error) = sleep_until(key, deadline).await {
        tracing::warn!(%error, site, stream, "Replay timer will use its Tokio deadline");
        ::tokio::time::sleep_until(deadline).await;
    }
}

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
            sleep_with_fallback(
                "session",
                self.site,
                &self.stream,
                self.occurrence,
                deadline,
            )
            .await;
        }
    }
}

/// Mark a Tokio sleep as Replay-controlled. Give the wait a stable site
/// and stream in a task started with `context::spawn` or `context::run`.
/// The SDK counts these waits per task. An explicit process timer can also
/// be supplied to manage the lifetime of the counter yourself.
///
/// The expansion returns a future. Await it or pin it for use in a select loop.
#[macro_export]
macro_rules! process_sleep {
    ($site:expr, $stream:expr, tokio::time::sleep($duration:expr) $(,)?) => {
        $crate::tokio::time::sleep_for_process($site, $stream, $duration)
    };
    ($timer:expr, tokio::time::sleep($duration:expr) $(,)?) => {
        ($timer).sleep($duration)
    };
}

/// Mark a Tokio sleep owned by the active Replay request.
///
/// The SDK uses the request Case and the current task's wait occurrence.
/// Response producers can use this macro when their HTTP server propagates
/// the request context into the producer task.
#[macro_export]
macro_rules! request_sleep {
    ($site:expr, $stream:expr, tokio::time::sleep($duration:expr) $(,)?) => {
        $crate::tokio::time::sleep_for_request($site, $stream, $duration)
    };
}

#[doc(hidden)]
#[cfg(brz_replay_timer)]
pub async fn timeout_for_request<F: Future>(
    site: &'static str,
    stream: impl ToString,
    duration: Duration,
    future: F,
) -> Result<F::Output, super::DeadlineError> {
    ::tokio::select! {
        biased;
        result = future => Ok(result),
        () = sleep_for_request(site, stream, duration) => Err(super::DeadlineError::Elapsed),
    }
}

/// Mark one request-owned Tokio deadline for recorded registration, wake or
/// cancellation. Ordinary builds use Tokio's original timeout future.
#[cfg(brz_replay_timer)]
#[macro_export]
macro_rules! request_timeout {
    ($site:expr, $stream:expr, tokio::time::timeout($duration:expr, $future:expr) $(,)?) => {
        $crate::tokio::time::timeout_for_request($site, $stream, $duration, $future)
    };
}

#[cfg(not(brz_replay_timer))]
#[macro_export]
macro_rules! request_timeout {
    ($site:expr, $stream:expr, tokio::time::timeout($duration:expr, $future:expr) $(,)?) => {
        $crate::tokio::time::native_timeout($duration, $future)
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

#[cfg(all(test, brz_replay_timer))]
#[::tokio::test]
async fn each_sdk_task_has_its_own_process_wait_counts() {
    const SITE: &str = "recovery.scan";
    assert_eq!(next_occurrence(SITE, "a"), None);
    crate::context::run(async {
        assert_eq!(next_occurrence(SITE, "a"), Some(1));
        assert_eq!(next_occurrence(SITE, "a"), Some(2));
        assert_eq!(next_occurrence(SITE, "b"), Some(1));

        let child = crate::context::spawn(async {
            (next_occurrence(SITE, "a"), next_occurrence(SITE, "b"))
        });
        assert_eq!(child.await.unwrap(), (Some(1), Some(1)));
        assert_eq!(next_occurrence(SITE, "a"), Some(3));
    })
    .await;
    assert_eq!(next_occurrence(SITE, "a"), None);
}

#[cfg(all(test, brz_replay_timer))]
#[::tokio::test]
async fn each_ingress_case_has_its_own_timer_occurrence_counter() {
    use brz_ctx::{Context, ContextId};

    for _ in 0..2 {
        let id = ContextId::new_v4().to_string();
        let context = crate::context::for_case(&Context::request(), id.as_bytes()).unwrap();
        crate::context::scope(&context, async {
            assert_eq!(next_occurrence("request", "stream"), Some(1));
            crate::context::scope(&context, async {
                assert_eq!(next_occurrence("request", "stream"), Some(2));
            })
            .await;
        })
        .await;
    }
    assert_eq!(next_occurrence("request", "stream"), None);
}
