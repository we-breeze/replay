//! Associate dependency calls with a recorded request or process task.

use std::{future::Future, io};

use brz_ctx::Context;
#[cfg(brz_replay_timer)]
use brz_ctx::ContextId;

#[cfg(all(brz_replay_timer, unix))]
mod registration;

#[cfg(all(brz_replay_timer, unix, feature = "scheduler"))]
pub(crate) use registration::register;

pub const CASE_ID_HEADER: &str = "x-traffic-e2e-case-id";

#[cfg(brz_replay_timer)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scope {
    Case(ContextId),
    Process,
}

#[cfg(brz_replay_timer)]
pub(crate) fn active_case_id() -> io::Result<Option<ContextId>> {
    match Context::with_current(|context| context.get::<Scope>().copied()).flatten() {
        Some(Scope::Case(case)) => Ok(Some(case)),
        Some(Scope::Process) => Ok(None),
        None => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "missing Replay scope",
        )),
    }
}

/// Attach the case supplied by the managed Replay HTTP ingress.
#[cfg(brz_replay_timer)]
pub fn for_case(context: &Context, case: &[u8]) -> io::Result<Context> {
    let case = ContextId::try_parse_ascii(case)
        .ok()
        .filter(|case| !case.is_nil())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid Replay case ID"))?;
    Ok(context.with_value(Scope::Case(case)))
}

/// Ordinary builds preserve the inbound application context.
#[cfg(not(brz_replay_timer))]
pub fn for_case(context: &Context, _case: &[u8]) -> io::Result<Context> {
    Ok(context.clone())
}

/// Mark a process task such as application startup.
pub fn process() -> Context {
    #[cfg(brz_replay_timer)]
    return Context::process().with_value(Scope::Process);
    #[cfg(not(brz_replay_timer))]
    Context::default()
}

/// Start the main application future in the process Replay scope.
pub async fn run<T>(future: impl Future<Output = T>) -> T {
    #[cfg(brz_replay_timer)]
    return crate::tokio::time::with_process_timers(scope(&process(), future)).await;
    #[cfg(not(brz_replay_timer))]
    future.await
}

/// Run an independent process task under its full recorded path.
///
/// Replay registers a fresh process task before polling the future. A failed
/// registration returns an error without starting the task. Use [`spawn`] for
/// children that inherit a request. Ordinary builds just await the future.
pub async fn named<T>(path: &str, future: impl Future<Output = T>) -> io::Result<T> {
    #[cfg(all(brz_replay_timer, unix))]
    return registration::named_on(registration::socket().as_path(), path, future).await;
    #[cfg(all(brz_replay_timer, not(unix)))]
    {
        let _ = (path, future);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Replay task registration requires Unix sockets",
        ))
    }
    #[cfg(not(brz_replay_timer))]
    {
        let _ = path;
        Ok(future.await)
    }
}

/// Share an explicit context with library calls made while polling the future.
pub async fn scope<T>(_context: &Context, future: impl Future<Output = T>) -> T {
    #[cfg(brz_replay_timer)]
    {
        let is_request = matches!(_context.get::<Scope>(), Some(Scope::Case(_)));
        let inherits_task =
            Context::with_current(|current| current.task_id() == _context.task_id())
                .unwrap_or(false);
        if is_request && !inherits_task {
            return crate::tokio::time::with_process_timers(_context.scope(future)).await;
        }
        return _context.scope(future).await;
    }
    #[cfg(not(brz_replay_timer))]
    future.await
}

/// Capture a distinct child context for use with a task supervisor such as `JoinSet`.
#[cfg(brz_replay_timer)]
pub fn child<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    let context = Context::with_current(Context::child_task);
    async move {
        match context {
            Some(context) => crate::tokio::time::with_process_timers(context.scope(future)).await,
            None => future.await,
        }
    }
}

/// Return the original future in an ordinary build.
#[cfg(not(brz_replay_timer))]
pub fn child<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    future
}

/// Start a distinct task under the active context when present.
pub fn spawn<T>(future: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T>
where
    T: Send + 'static,
{
    tokio::spawn(child(future))
}

/// Unnamed children retain a distinct local task ID while their I/O belongs
/// to the closest registered worker in the same scope.
#[cfg(brz_replay_timer)]
struct RegisteredOwner(Scope, ContextId);

/// Metadata allocated once for an actual dependency command.
#[cfg(brz_replay_timer)]
pub struct Operation {
    scope: Scope,
    task_id: ContextId,
    operation_id: ContextId,
}

#[cfg(brz_replay_timer)]
impl Operation {
    pub fn new(context: &Context) -> Option<Self> {
        let scope = *context.get::<Scope>()?;
        let task_id = match context.get::<RegisteredOwner>() {
            Some(owner) if owner.0 == scope => owner.1,
            _ => context.task_id()?,
        };
        Some(Self {
            scope,
            task_id,
            operation_id: ContextId::new_v4(),
        })
    }

    pub(crate) fn owner_id(&self) -> String {
        self.task_id.to_string()
    }

    pub fn current() -> Option<Self> {
        Context::with_current(Self::new).flatten()
    }

    /// HTTP metadata containing the engine's scope, task ID and operation ID.
    pub fn http_metadata(&self) -> String {
        let Self {
            scope,
            task_id,
            operation_id,
        } = self;
        match scope {
            Scope::Case(case) => format!("{case} {task_id} {operation_id}"),
            Scope::Process => format!("- {task_id} {operation_id}"),
        }
    }

    /// RESP2 prefix for the next Redis command on the same connection.
    pub fn redis_prefix(&self) -> Vec<u8> {
        let case = match self.scope {
            Scope::Case(case) => case.to_string(),
            Scope::Process => "-".into(),
        };
        let mut frame = b"*4\r\n$11\r\nREPLAY.META\r\n".to_vec();
        for value in [
            case,
            self.task_id.to_string(),
            self.operation_id.to_string(),
        ] {
            frame.extend_from_slice(format!("${}\r\n", value.len()).as_bytes());
            frame.extend_from_slice(value.as_bytes());
            frame.extend_from_slice(b"\r\n");
        }
        frame
    }
}

#[cfg(not(brz_replay_timer))]
pub struct Operation(std::convert::Infallible);

#[cfg(not(brz_replay_timer))]
impl Operation {
    pub fn new(_context: &Context) -> Option<Self> {
        None
    }

    pub fn current() -> Option<Self> {
        None
    }

    pub fn http_metadata(&self) -> String {
        match self.0 {}
    }

    pub fn redis_prefix(&self) -> Vec<u8> {
        match self.0 {}
    }
}

#[cfg(all(test, not(brz_replay_timer)))]
#[tokio::test]
async fn ordinary_build_runs_tasks_without_a_replay_operation() {
    let context = for_case(&Context::request(), b"ignored").unwrap();
    assert!(Operation::new(&context).is_none());
    assert!(
        named("worker", async { Operation::current().is_none() })
            .await
            .unwrap()
    );
    run(async {
        assert!(
            spawn(async { Operation::current().is_none() })
                .await
                .unwrap()
        );
    })
    .await;
}

#[cfg(all(test, brz_replay_timer))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn child_operations_share_case_but_have_distinct_task_and_operation_ids() {
        let case = ContextId::new_v4();
        let context = for_case(&Context::request(), case.to_string().as_bytes()).unwrap();
        scope(&context, async {
            let parent = Operation::current().unwrap();
            let next_operation = Operation::current().unwrap();
            let child = spawn(async { Operation::current().unwrap() })
                .await
                .unwrap();
            assert_eq!(child.scope, Scope::Case(case));
            assert_ne!(child.task_id, parent.task_id);
            assert_eq!(next_operation.task_id, parent.task_id);
            assert_ne!(next_operation.operation_id, parent.operation_id);
        })
        .await;
        assert!(Operation::current().is_none());
    }

    #[tokio::test]
    async fn supervised_task_captures_context_before_it_is_spawned() {
        let case = ContextId::new_v4();
        let context = for_case(&Context::request(), case.to_string().as_bytes()).unwrap();
        let mut jobs = tokio::task::JoinSet::new();
        scope(&context, async {
            jobs.spawn(child(async { Operation::current().unwrap() }));
        })
        .await;
        let operation = jobs.join_next().await.unwrap().unwrap();
        assert_eq!(operation.scope, Scope::Case(case));
        assert_ne!(Some(operation.task_id), context.task_id());
        assert!(Operation::current().is_none());
    }

    #[test]
    fn startup_metadata_uses_the_redis_process_scope() {
        let context = process();
        let operation = Operation::new(&context).unwrap();
        let expected = format!(
            "*4\r\n$11\r\nREPLAY.META\r\n$1\r\n-\r\n$36\r\n{}\r\n$36\r\n{}\r\n",
            operation.task_id, operation.operation_id
        );
        assert_eq!(operation.redis_prefix(), expected.as_bytes());
        assert!(Operation::new(&Context::default()).is_none());
    }
}
