//! Associate dependency calls with a recorded request or process task.

use std::{future::Future, io};

use brz_ctx::{Context, ContextId};

pub const CASE_ID_HEADER: &str = "x-traffic-e2e-case-id";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Scope {
    Case(ContextId),
    Process,
}

tokio::task_local! {
    static ACTIVE: Context;
}

/// Attach the case supplied by the managed Replay HTTP ingress.
pub fn for_case(context: &Context, case: &[u8]) -> io::Result<Context> {
    let case = ContextId::try_parse_ascii(case)
        .ok()
        .filter(|case| !case.is_nil())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid Replay case ID"))?;
    Ok(context.with_value(Scope::Case(case)))
}

/// Mark a process task such as application startup.
pub fn process() -> Context {
    Context::process().with_value(Scope::Process)
}

/// Share an explicit context with library calls made while polling the future.
pub async fn scope<T>(context: &Context, future: impl Future<Output = T>) -> T {
    ACTIVE.scope(context.clone(), future).await
}

/// Capture a distinct child context for use with a task supervisor such as `JoinSet`.
pub fn child<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    let context = ACTIVE.try_with(Context::child_task).ok();
    async move {
        match context {
            Some(context) => ACTIVE.scope(context, future).await,
            None => future.await,
        }
    }
}

/// Start a distinct task under the active context when present.
pub fn spawn<T>(future: impl Future<Output = T> + Send + 'static) -> tokio::task::JoinHandle<T>
where
    T: Send + 'static,
{
    tokio::spawn(child(future))
}

/// Metadata allocated once for an actual dependency command.
pub struct Operation {
    scope: Scope,
    task_id: ContextId,
    operation_id: ContextId,
}

impl Operation {
    pub fn new(context: &Context) -> Option<Self> {
        Some(Self {
            scope: *context.get::<Scope>()?,
            task_id: context.task_id()?,
            operation_id: ContextId::new_v4(),
        })
    }

    pub fn current() -> Option<Self> {
        ACTIVE.try_with(Self::new).ok().flatten()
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

#[cfg(test)]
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
