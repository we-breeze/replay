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

Mark a process-owned sleep in a task started with `context::spawn` or
`context::run`. Keep the site and stream identifiers stable across executions.
The SDK counts occurrences in that task and falls back to the original Tokio
deadline if the timer controller is unavailable.

```rust
brz_replay::process_sleep!("recovery.poll", worker_id, tokio::time::sleep(interval)).await;
```

Keep one pinned future per wait when using `tokio::select!`. An explicit
`ProcessTimer` can manage the counter lifetime outside an SDK task.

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

Use `request_timeout!` to mark the existing deadline of a Case-owned operation.
Set the same stable site and stream on the Source timer event. Normal builds
retain the original Tokio timeout and its error type.

```rust
let response = brz_replay::request_timeout!(
    "executor.archive",
    "request",
    tokio::time::timeout(duration, send_archive()),
)
.await??;
```

## Request and task context

Use `context::for_case` at the managed HTTP ingress and `context::run` to start
the application. The same build environment variable enables observability.
Ordinary builds run the original futures and produce no dependency metadata.
`context::scope` carries that explicit `brz_ctx::Context` through the request
future. Use `context::spawn` for child work that belongs to the request.
A Redis adapter writes `Operation::redis_prefix` and its command together on
the same wire and waits for the command's normal reply.

For a long-lived process task, supply its full Source path once around the
worker loop. Replay waits for registration before polling the worker, and
ordinary builds just await it. This starts a fresh process context even when
called from a request. Keep request-owned work in the request context.

```rust
brz_replay::context::named("search.recovery/channel:42", worker()).await?;
```

## Replaying scheduled jobs

Enable the `scheduler` feature for an application using `brz-schedule`.
Create one `scheduler::ReplayJobs::from_environment()` for the registry and
the worker. When `provider()` returns a provider, use it for schedule
registration, submission and worker claims. Skip the local scheduler tick.
Use `replay.scope(&ctx.job_id, async { ... }).await` around the handler to
associate outbound operations and nested submissions with that delivery.
Use a process context for startup submissions. Keep business locks and
database calls on their normal providers.

The managed engine supplies the socket at runtime. Ordinary builds and
environments without the socket return no replay provider. In replay, claims
wait for recorded starts, including already queued work. The adapter checks
completion against the recorded outcome. It does not emulate broker storage,
lease timing or the queue's deduplication algorithm.

### Explicit generated inputs

Within a registered task or Case scope, use `generated::now("jobs.cutoff").await?`
for an observed UTC instant or `generated::text("lease.owner", native_token).await?`
for an observed non-secret identifier. Other types are `uuid_v4`, `uuid_v7`
(canonical strings) and `integer` (i64). Use a stable site per semantic input.
Repeated samples are consumed in order within their owner and site. Name parallel
workers separately. Compute derived outputs in application code. Never record
credentials or keys. A replay build propagates errors without calling the generator.
