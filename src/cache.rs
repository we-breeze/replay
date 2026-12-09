//! Replay decisions for in-process cache operations. Cached values remain in Target.

use std::{future::Future, io, pin::Pin};

use brz_ds::{CacheController, CacheOperation};

use serde::{Deserialize, Serialize};

#[cfg(brz_replay_timer)]
use sha2::{Digest, Sha256};
#[cfg(brz_replay_timer)]
use std::path::PathBuf;
#[cfg(brz_replay_timer)]
use tokio::{io::BufReader, net::UnixStream};

/// Operation the Target is about to perform.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CacheRequest {
    Lookup {},
    Write { ttl_ms: u64 },
    Invalidate {},
}

/// Operation recorded at Source, without cached values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CacheDecision {
    Hit {},
    Miss { joined_inflight: bool },
    Write { ttl_ms: u64 },
    Invalidate {},
}

/// The LocalCache service installed for the active managed Replay.
pub struct CacheReplay {
    #[cfg(brz_replay_timer)]
    socket: PathBuf,
    #[cfg(not(brz_replay_timer))]
    disabled: std::convert::Infallible,
}

impl CacheReplay {
    /// Connect local cache instrumentation only when the engine enabled it.
    pub fn from_environment() -> io::Result<Option<Self>> {
        #[cfg(brz_replay_timer)]
        if let Some(socket) = std::env::var_os("BRZ_REPLAY_CACHE_SOCKET") {
            if socket.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "empty Replay cache socket",
                ));
            }
            return Ok(Some(Self {
                socket: socket.into(),
            }));
        }
        Ok(None)
    }

    /// Install Source decisions on a `brz_ds::LocalCache` at Target startup.
    pub fn controller<K: Serialize + Sync>(
        self,
        name: &'static str,
    ) -> Box<dyn CacheController<K>> {
        Box::new(Controller { replay: self, name })
    }

    /// Wait for the matching Source operation in this cache and key's order.
    /// Serialize the same canonical key representation on Source and Target.
    pub async fn begin<K: Serialize + ?Sized>(
        &self,
        name: &str,
        key: &K,
        operation: CacheRequest,
    ) -> io::Result<CachePermit> {
        #[cfg(brz_replay_timer)]
        {
            let case_id = crate::context::active_case_id()?.map(|id| id.to_string());
            let key = serde_json::to_vec(key).map_err(io::Error::other)?;
            let mut stream = BufReader::new(UnixStream::connect(&self.socket).await?);
            crate::wire::write_frame(
                stream.get_mut(),
                &Request {
                    case_id,
                    name,
                    key_sha256: format!("{:x}", Sha256::digest(key)),
                    operation,
                },
            )
            .await?;
            match crate::wire::read_frame(&mut stream).await? {
                Reply::Granted { operation } => Ok(CachePermit { operation, stream }),
                Reply::Rejected { reason } => Err(io::Error::other(reason)),
            }
        }
        #[cfg(not(brz_replay_timer))]
        {
            let _ = (name, key, operation);
            match self.disabled {}
        }
    }
}

/// Complete an admitted operation after applying it to the Target cache.
pub struct CachePermit {
    #[cfg(brz_replay_timer)]
    operation: CacheDecision,
    #[cfg(brz_replay_timer)]
    stream: BufReader<UnixStream>,
    #[cfg(not(brz_replay_timer))]
    disabled: std::convert::Infallible,
}

impl CachePermit {
    pub fn decision(&self) -> CacheDecision {
        #[cfg(brz_replay_timer)]
        return self.operation;
        #[cfg(not(brz_replay_timer))]
        match self.disabled {}
    }

    /// Permit the engine to admit the next operation, or report a divergence.
    pub async fn acknowledge(self, applied: bool) -> io::Result<()> {
        #[cfg(brz_replay_timer)]
        {
            let mut stream = self.stream;
            crate::wire::write_frame(stream.get_mut(), &Receipt { applied }).await
        }
        #[cfg(not(brz_replay_timer))]
        {
            let _ = applied;
            match self.disabled {}
        }
    }
}

struct Controller {
    replay: CacheReplay,
    name: &'static str,
}

impl<K: Serialize + Sync> CacheController<K> for Controller {
    fn begin<'a>(
        &'a self,
        key: &'a K,
        operation: CacheOperation,
    ) -> Pin<Box<dyn Future<Output = io::Result<Box<dyn brz_ds::CachePermit>>> + Send + 'a>> {
        Box::pin(async move {
            let operation = match operation {
                CacheOperation::Lookup => CacheRequest::Lookup {},
                CacheOperation::Write(ttl) => CacheRequest::Write {
                    ttl_ms: ttl.as_millis().try_into().map_err(io::Error::other)?,
                },
                CacheOperation::Invalidate => CacheRequest::Invalidate {},
            };
            let permit = self.replay.begin(self.name, key, operation).await?;
            Ok(Box::new(permit) as Box<dyn brz_ds::CachePermit>)
        })
    }
}

impl brz_ds::CachePermit for CachePermit {
    fn decision(&self) -> brz_ds::CacheDecision {
        match CachePermit::decision(self) {
            CacheDecision::Hit {} => brz_ds::CacheDecision::Hit,
            CacheDecision::Miss { joined_inflight } => {
                brz_ds::CacheDecision::Miss { joined_inflight }
            }
            CacheDecision::Write { .. } | CacheDecision::Invalidate {} => {
                brz_ds::CacheDecision::Apply
            }
        }
    }

    fn complete(
        self: Box<Self>,
        applied: bool,
    ) -> Pin<Box<dyn Future<Output = io::Result<()>> + Send>> {
        Box::pin(self.acknowledge(applied))
    }
}

#[cfg(brz_replay_timer)]
#[derive(Serialize)]
struct Request<'a> {
    case_id: Option<String>,
    name: &'a str,
    key_sha256: String,
    operation: CacheRequest,
}

#[cfg(brz_replay_timer)]
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Reply {
    Granted { operation: CacheDecision },
    Rejected { reason: String },
}

#[cfg(brz_replay_timer)]
#[derive(Serialize)]
struct Receipt {
    applied: bool,
}

#[cfg(all(test, brz_replay_timer))]
mod tests {
    use super::*;
    use brz_ctx::{Context, ContextId};
    use serde_json::{Value, json};
    use tokio::net::UnixListener;

    #[tokio::test]
    async fn sends_case_and_key_and_acknowledges_a_recorded_hit() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let socket = dir.path().join("cache.sock");
        let listener = UnixListener::bind(&socket)?;
        let id = ContextId::new_v4().to_string();
        let context = crate::context::for_case(&Context::request(), id.as_bytes())?;
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await?;
            let mut stream = BufReader::new(stream);
            let request: Value = crate::wire::read_frame(&mut stream).await?;
            assert_eq!(
                request,
                json!({
                    "case_id": id,
                    "name": "test.pages",
                    "key_sha256": format!("{:x}", Sha256::digest(br#"["12",7]"#)),
                    "operation": { "kind": "lookup" },
                })
            );
            crate::wire::write_frame(
                stream.get_mut(),
                &json!({"kind":"granted","operation":{"kind":"hit"}}),
            )
            .await?;
            let receipt: Value = crate::wire::read_frame(&mut stream).await?;
            assert_eq!(receipt, json!({"applied":true}));
            Ok::<_, io::Error>(())
        });

        let replay = CacheReplay { socket };
        context
            .scope(async {
                let permit = replay
                    .begin("test.pages", &("12", 7), CacheRequest::Lookup {})
                    .await?;
                assert_eq!(permit.decision(), CacheDecision::Hit {});
                permit.acknowledge(true).await
            })
            .await?;
        server.await.unwrap()
    }
}
