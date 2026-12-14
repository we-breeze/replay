//! Bind process workers and scheduler deliveries using the same task protocol.
use super::{Scope, process};
use crate::{
    tokio::time::{timer_socket_path, with_process_timers},
    wire,
};
use brz_ctx::Context;
use serde::{Deserialize, Serialize};
use std::{
    future::Future,
    io,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{io::BufReader, net::UnixStream, time::timeout};

#[derive(Serialize)]
struct Registration<'a> {
    version: u16,
    task: Task<'a>,
}

#[derive(Serialize)]
struct Task<'a> {
    scope: TaskScope,
    task_id: String,
    path: &'a str,
}

#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum TaskScope {
    Case { case_id: String },
    Process,
}

#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum Reply {
    Registered,
    Error { message: String },
}

pub(super) fn socket() -> PathBuf {
    timer_socket_path(std::env::var_os(crate::TIMER_SOCKET_ENV).as_deref()).to_owned()
}

pub(super) async fn named_on<T>(
    socket: &Path,
    path: &str,
    future: impl Future<Output = T>,
) -> io::Result<T> {
    let context = process();
    let context = register_on(socket, &context, path).await?;
    Ok(with_process_timers(context.scope(future)).await)
}

#[cfg(feature = "scheduler")]
pub(crate) async fn register(context: &Context, path: &str) -> io::Result<Context> {
    register_on(&socket(), context, path).await
}

async fn register_on(socket: &Path, context: &Context, path: &str) -> io::Result<Context> {
    let current = context
        .get::<Scope>()
        .copied()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing Replay scope"))?;
    let scope = match current {
        Scope::Case(case) => TaskScope::Case {
            case_id: case.to_string(),
        },
        Scope::Process => TaskScope::Process,
    };
    let task_id = context
        .task_id()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing Replay task ID"))?;
    let frame = Registration {
        version: wire::VERSION,
        task: Task {
            scope,
            task_id: task_id.to_string(),
            path,
        },
    };
    timeout(Duration::from_secs(5), async {
        let mut stream = UnixStream::connect(socket).await?;
        wire::write_frame(&mut stream, &frame).await?;
        match wire::read_frame(&mut BufReader::new(stream)).await? {
            Reply::Registered => Ok(context.with_value(super::RegisteredOwner(current, task_id))),
            Reply::Error { message } => Err(io::Error::other(message)),
        }
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::{self, Operation};
    use serde_json::{Value, json};
    use tokio::net::UnixListener;

    async fn accept(listener: UnixListener, reply: Value) -> Value {
        let (mut stream, _) = listener.accept().await.unwrap();
        let frame: Value = wire::read_frame(&mut BufReader::new(&mut stream))
            .await
            .unwrap();
        wire::write_frame(&mut stream, &reply).await.unwrap();
        frame
    }

    #[tokio::test]
    async fn named_worker_is_independent_of_ambient_case_and_restores_it() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("task.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let case = context::for_case(&Context::request(), b"12345678-1234-1234-1234-123456789abc")
            .unwrap();
        case.scope(async {
            let (worker, frame) = tokio::join!(
                named_on(&socket, "worker/channel:42", async {
                    tokio::task::yield_now().await;
                    Operation::current().unwrap()
                }),
                accept(listener,json!({"outcome":"registered"}))
            );
            let worker = worker.unwrap();
            assert_eq!(worker.scope, Scope::Process);
            assert_ne!(Some(worker.task_id), case.task_id());
            assert_eq!(frame,json!({"version":1,"task":{"scope":{"kind":"process"},"task_id":worker.task_id.to_string(),"path":"worker/channel:42"}}));
            assert_eq!(Some(Operation::current().unwrap().task_id),case.task_id());
        }).await;
    }

    #[tokio::test]
    async fn nested_work_uses_registered_owner_without_leaking_to_another_case() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("task.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (result, _) = tokio::join!(
            named_on(&socket, "service", async {
                let parent = Operation::current().unwrap();
                context::spawn(context::child(async move {
                    let local = Context::with_current(Clone::clone).unwrap();
                    let child = Operation::current().unwrap();
                    assert_ne!(local.task_id(), Some(parent.task_id));
                    assert_eq!(child.task_id, parent.task_id);
                    assert_ne!(child.operation_id, parent.operation_id);
                    let other =
                        context::for_case(&local, b"12345678-1234-1234-1234-123456789abc").unwrap();
                    assert_eq!(
                        Some(Operation::new(&other).unwrap().task_id),
                        local.task_id()
                    );
                }))
                .await
                .unwrap();
            }),
            accept(listener, json!({"outcome":"registered"}))
        );
        result.unwrap();
    }

    #[tokio::test]
    async fn rejection_does_not_start_work() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("task.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (result, _) = tokio::join!(
            named_on(&socket, "worker", async { panic!("must not run") }),
            accept(listener, json!({"outcome":"error","message":"conflict"}))
        );
        assert_eq!(result.unwrap_err().to_string(), "conflict");
    }

    #[tokio::test]
    async fn delivery_retains_case() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("task.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let id = "12345678-1234-1234-1234-123456789abc";
        let context = context::for_case(&process(), id.as_bytes()).unwrap();
        let (result, frame) = tokio::join!(
            register_on(&socket, &context, "scheduler/token"),
            accept(listener, json!({"outcome":"registered"}))
        );
        result.unwrap();
        assert_eq!(frame["task"]["scope"], json!({"kind":"case","case_id":id}));
    }
}
