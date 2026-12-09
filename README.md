# brz-replay

Use a Replay-controlled wait at a timer site whose behavior depends on
ordering with external input or dependency requests. Add the SDK to the
Target's Cargo dependencies.

```toml
[dependencies]
brz-replay = "0.1"
```

Build the ordinary binary with `cargo build --release` and leave
`BRZ_REPLAY_TIMER_SOCKET` unset in the build environment. Its waits use
the original Tokio deadline directly.

Use the managed socket path when building for Replay.

```sh
BRZ_REPLAY_TIMER_SOCKET=/traffic-e2e/replay/timer.sock cargo build --release
```

`BRZ_REPLAY_TIMER_SOCKET` selects the build mode. An empty value fails the
build. A Replay binary uses its compiled-in path unless a nonempty runtime
setting overrides it. The engine can release a registered wait or direct it to
use its original Tokio deadline.

For process-owned polling, keep one timer per worker. Use a stable site and
worker identifier across executions. The macro marks the wait controlled by
Replay, and the SDK manages its occurrence number and Tokio fallback.

```rust
use brz_replay::process_sleep;
use brz_replay::tokio::time::ProcessTimer;
use std::time::Duration;

async fn wait_for_recovery_poll(timer: &mut ProcessTimer) {
    process_sleep!(timer, tokio::time::sleep(Duration::from_secs(1))).await;
}
```

Create the timer once with `ProcessTimer::new("recovery.poll", worker_id)`.
Keep one pinned future per wait when using `tokio::select!`.

Use `process_poll!` to keep the timer and the first-poll state in the SDK:

```rust
let scans = brz_replay::process_poll!(
    "recovery.poll",
    worker_id,
    tokio::time::sleep(interval),
    || inbox.outstanding(),
);
```

The first scan runs immediately. Use `after_delay,` as the first macro
argument when the worker should wait before its first scan.

```rust
use brz_replay::tokio::time::{TimerKey, sleep_until};
use std::time::Duration;
use tokio::time::Instant;

async fn wait_for_flush(
    case_id: &str,
    stream: &str,
    batch: u64,
    consumed_through: u64,
    first_buffered_at: Instant,
) -> std::io::Result<()> {
    let key = TimerKey {
        case_id,
        site: "stream.flush",
        stream,
        occurrence: batch,
        consumed_through,
    };
    sleep_until(key, first_buffered_at + Duration::from_secs(1)).await
}
```

Register the wait after handling the input identified by `consumed_through`.
Count application events after parsing and handling them. Use occurrence
numbers starting at one for each site and stream. When polling a wait in a
`tokio::select!` loop, keep the pinned Future for the whole logical wait.
Dropping it cancels the wait.
A controller may keep a wait pending so the application's competing
branch can cancel it. Use `sleep(key, duration)` when the caller has a
duration and `sleep_until(key, deadline)` when it has an existing deadline.
Registration includes the remaining time until the original Tokio deadline,
rounded up to microseconds. A fast Session controller can use that delay to
wake the task on the recording's clock when there is no explicit timer plan.

The release affects this Future. The application still executes its original
code after it returns. In a Replay build, a socket or controller failure
returns an I/O error.

A managed Session deadline can guard several operations in sequence or at
the same time. Give the SDK a stable timer site, a logical stream and the
original absolute Tokio deadline. The SDK counts occurrences per site and
stream. Keep one handle for the lifetime of the operation being protected.

```rust
use brz_replay::tokio::time::{Deadline, DeadlineError};
use std::future::Future;
use tokio::time::Instant;

async fn run_with_lease<T>(
    resource_key: &str,
    lease_expires: Instant,
    caller_limit: Instant,
    operation: impl Future<Output = T>,
) -> Result<T, DeadlineError> {
    let lease = Deadline::until("lease.expiry", Some(resource_key), lease_expires);
    lease.timeout_at(caller_limit, operation).await
}
```

An earlier caller limit keeps its own Tokio clock. Dropping an individual
operation leaves the shared deadline active. Dropping the handle cancels the
registration. Calling `cancel()` also releases it and restores the original
Tokio deadline. The `remaining(limit)` method returns `None` while a logical
deadline is pending and its remaining Source time is unknown. Passing
`None` for the stream uses Tokio even in a Replay build.

## Request and task context

Use `context::for_case` at the managed HTTP ingress and `context::run` to start
the application. The same build environment variable enables observability.
Ordinary builds run the original futures and produce no dependency metadata.
`context::scope` carries that explicit `brz_ctx::Context` through the request
future. Use `context::spawn` for child work that belongs to the request.
A Redis adapter writes `Operation::redis_prefix` and its command together on
the same wire and waits for the command's normal reply.
