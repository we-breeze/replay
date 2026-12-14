use crate::{context, wire};
use async_trait::async_trait;
use brz_ctx::Context;
use brz_schedule::{
    Claim, Completion, Error, Job, JobProvider, JobRecord, JobStatus, Result, Schedule,
    ScheduleRecord, SubmitResult, Timestamp, Trigger,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{collections::HashMap, path::PathBuf, sync::Mutex};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};

const LIMIT: u64 = 1024 * 1024;
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Reply {
    Ok,
    Job {
        id: String,
        name: String,
        payload: Value,
        attempt: u32,
        case_id: Option<String>,
        token: String,
    },
    Stop,
}
fn failure(e: impl std::fmt::Display) -> Error {
    Error::Worker(format!("scheduler replay: {e}"))
}

struct Parent(String);

struct Entry {
    // Only Target-submitted IDs can be queried later through the application.
    submitted: bool,
    record: JobRecord,
    context: Option<Context>,
}
pub(super) struct ReplayJobProvider {
    path: PathBuf,
    jobs: Mutex<HashMap<String, Entry>>,
}
impl ReplayJobProvider {
    pub(super) fn new(path: PathBuf) -> Self {
        Self {
            path,
            jobs: Mutex::default(),
        }
    }
    pub(super) fn context(&self, id: &str) -> Result<Context> {
        self.jobs
            .lock()
            .unwrap()
            .get(id)
            .and_then(|item| item.context.clone())
            .ok_or(Error::OwnershipLost)
    }
    async fn exchange(&self, request: Value) -> Result<Reply> {
        let mut stream = UnixStream::connect(&self.path).await.map_err(failure)?;
        let mut frame = serde_json::to_vec(&request)?;
        if frame.len() >= LIMIT as usize {
            return Err(failure("request too large"));
        }
        frame.push(b'\n');
        stream.write_all(&frame).await.map_err(failure)?;
        frame.clear();
        BufReader::new(stream)
            .take(LIMIT)
            .read_until(b'\n', &mut frame)
            .await
            .map_err(failure)?;
        if frame.pop() != Some(b'\n') {
            return Err(failure("incomplete reply"));
        }
        Ok(serde_json::from_slice(&frame)?)
    }
    async fn ack(&self, request: Value) -> Result<()> {
        match self.exchange(request).await? {
            Reply::Ok => Ok(()),
            _ => Err(failure("expected acknowledgement")),
        }
    }
}

// Bind before handing a job to the Worker. A redelivery is a new task.
async fn bind(case: Option<&str>, token: &str) -> Result<Context> {
    let (ctx, scope) = match case {
        Some(id) => (
            context::for_case(&context::process(), id.as_bytes()).map_err(failure)?,
            json!({"kind":"case","case_id":id}),
        ),
        None => (context::process(), json!({"kind":"process"})),
    };
    let path = std::env::var_os(crate::TIMER_SOCKET_ENV)
        .unwrap_or_else(|| env!("BRZ_REPLAY_TIMER_SOCKET").into());
    let mut stream = UnixStream::connect(path).await.map_err(failure)?;
    let task_id = ctx.task_id().ok_or(Error::OwnershipLost)?.to_string();
    wire::write_frame(&mut stream,&json!({"version":1,"task":{"scope":scope,"path":format!("scheduler/{token}"),"task_id":task_id}})).await.map_err(failure)?;
    let reply: Value = wire::read_frame(&mut BufReader::new(stream))
        .await
        .map_err(failure)?;
    if reply["outcome"] != "registered" {
        return Err(failure("task binding rejected"));
    }
    Ok(ctx.with_value(Parent(token.to_owned())))
}

#[async_trait]
impl JobProvider for ReplayJobProvider {
    async fn register_schedule(&self, s: Schedule) -> Result<()> {
        let trigger = match s.trigger {
            Trigger::FixedRate { interval_ms }
            | Trigger::FixedDelay {
                delay_ms: interval_ms,
            } => json!({"kind":"interval","interval_ms":interval_ms}),
            Trigger::Cron {
                expression,
                timezone,
                ..
            } => json!({"kind":"cron","expression":expression,"timezone":timezone}),
            Trigger::Once => return Err(failure("unsupported once trigger")),
        };
        self.ack(
            json!({"kind":"register","name":s.job.kind,"trigger":trigger,"payload":s.job.payload}),
        )
        .await
    }
    async fn submit(&self, job: Job) -> Result<SubmitResult> {
        job.validate()?;
        let case_id = context::active_case_id()
            .map_err(failure)?
            .map(|id| id.to_string());
        let parent =
            Context::with_current(|ctx| ctx.get::<Parent>().map(|p| p.0.clone())).flatten();
        let delay_ms = job.run_at_ms.saturating_sub(brz_schedule::now_ms()).max(0);
        self.ack(json!({"kind":"submit","id":job.id,"name":job.kind,"payload":job.payload,"case_id":case_id,"parent":parent,"delay_ms":delay_ms})).await?;
        self.jobs
            .lock()
            .unwrap()
            .entry(job.id.clone())
            .and_modify(|entry| entry.submitted = true)
            .or_insert_with(|| Entry {
                submitted: true,
                record: JobRecord::queued(job),
                context: None,
            });
        Ok(SubmitResult::Inserted)
    }
    async fn get(&self, id: &str) -> Result<Option<JobRecord>> {
        Ok(self.jobs.lock().unwrap().get(id).map(|v| v.record.clone()))
    }
    async fn claim(
        &self,
        _owner: &str,
        kinds: &[String],
        limit: usize,
        _lease_ms: u64,
    ) -> Result<Vec<Claim>> {
        if limit == 0 {
            return Ok(vec![]);
        }
        match self.exchange(json!({"kind":"claim","kinds":kinds})).await? {
            Reply::Stop => Ok(vec![]),
            Reply::Ok => Err(failure("expected a job")),
            Reply::Job {
                id,
                name,
                payload,
                attempt,
                case_id,
                token,
            } => {
                if !kinds.contains(&name) {
                    return Err(Error::UnknownHandler(name));
                }
                let ctx = bind(case_id.as_deref(), &token).await?;
                let mut jobs = self.jobs.lock().unwrap();
                let submitted = jobs.get(&id).is_some_and(|e| e.submitted);
                let mut record = if let Some(entry) = jobs.get(&id) {
                    let mut record = entry.record.clone();
                    record.job.payload = payload;
                    record
                } else {
                    JobRecord::queued(Job::new(&id, name, payload)?)
                };
                record.status = JobStatus::Running;
                record.deliveries = attempt.saturating_add(1);
                record.failures = attempt;
                record.owner_token = Some(token.clone());
                jobs.insert(
                    id,
                    Entry {
                        submitted,
                        record: record.clone(),
                        context: Some(ctx),
                    },
                );
                Ok(vec![Claim {
                    record,
                    owner_token: token,
                }])
            }
        }
    }
    async fn renew(&self, id: &str, token: &str, _lease_ms: u64) -> Result<bool> {
        Ok(self
            .jobs
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|v| v.record.owner_token.as_deref() == Some(token)))
    }
    async fn finish(&self, id: &str, token: &str, completion: Completion) -> Result<bool> {
        if !self.renew(id, token, 0).await? {
            return Ok(false);
        }
        let (status, state, result) = match completion {
            Completion::Success(v) => ("success", JobStatus::Succeeded, v),
            Completion::Cancelled => ("cancelled", JobStatus::Cancelled, Value::Null),
            Completion::Failure {
                retry_at_ms: None, ..
            } => ("failure", JobStatus::Failed, Value::Null),
            Completion::Failure { .. } | Completion::ContinueAt { .. } => {
                ("retry", JobStatus::Queued, Value::Null)
            }
        };
        self.ack(json!({"kind":"finish","token":token,"status":status,"result":result}))
            .await?;
        let mut jobs = self.jobs.lock().unwrap();
        let item = jobs.get_mut(id).ok_or(Error::OwnershipLost)?;
        if item.record.owner_token.as_deref() != Some(token) {
            return Err(Error::OwnershipLost);
        }
        if !item.submitted {
            jobs.remove(id);
            return Ok(true);
        }
        item.record.status = state;
        item.record.result = Some(result);
        item.record.owner_token = None;
        item.context = None;
        Ok(true)
    }

    async fn due_schedules(&self, _: Option<&[String]>, _: usize) -> Result<Vec<ScheduleRecord>> {
        Ok(vec![])
    }
    async fn advance_schedule(
        &self,
        _: &str,
        _: u64,
        _: Option<Job>,
        _: Option<Timestamp>,
    ) -> Result<bool> {
        Err(failure("engine owns schedule advancement"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn submit_preserves_current_case_and_waits_for_ack() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("jobs.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let provider = ReplayJobProvider::new(path);
        let case = brz_ctx::ContextId::new_v4().to_string();
        let ctx = context::for_case(&context::process(), case.as_bytes()).unwrap();
        let submit = async {
            let job = Job::new("target", "mail", json!({"message":42})).unwrap();
            context::scope(&ctx, provider.submit(job)).await.unwrap()
        };
        let engine = async {
            let (mut peer, _) = listener.accept().await.unwrap();
            let mut frame = String::new();
            BufReader::new(&mut peer)
                .read_line(&mut frame)
                .await
                .unwrap();
            let body: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(body["case_id"], case);
            assert_eq!(body["payload"], json!({"message":42}));
            assert_eq!(body["name"], "mail");
            assert!(provider.get("target").await.unwrap().is_none());
            peer.write_all(b"{\"kind\":\"ok\"}\n").await.unwrap();
        };
        let (result, ()) = tokio::join!(submit, engine);
        assert_eq!(result, SubmitResult::Inserted);
        assert_eq!(
            provider.get("target").await.unwrap().unwrap().status,
            JobStatus::Queued
        );
        assert!(
            !provider
                .finish("target", "invalid", Completion::Cancelled)
                .await
                .unwrap()
        );
    }
}
