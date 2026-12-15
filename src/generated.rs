//! Explicit samples of non-secret input. A Replay error never runs the fallback.
use std::io;

/// UTC wall clock, with the microsecond precision of the recorded Source.
/// Compute dates, cutoffs and validity windows in the application.
pub async fn now(site: &str) -> io::Result<chrono::DateTime<chrono::Utc>> {
    #[cfg(not(brz_replay_timer))]
    {
        let _ = site;
        Ok(std::time::SystemTime::now().into())
    }
    #[cfg(brz_replay_timer)]
    {
        let micros = transport::read::<i64>(site, "unix_micros").await?;
        chrono::DateTime::from_timestamp_micros(micros)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid generated time"))
    }
}

macro_rules! sample {
    ($name:ident, $ty:ty) => {
        #[doc = concat!("Consume a recorded ",stringify!($name)," or run the native generator in ordinary builds.")]
        pub async fn $name(site: &str, generate: impl FnOnce() -> $ty) -> io::Result<$ty> {
            #[cfg(not(brz_replay_timer))]
            {
                let _ = site;
                Ok(generate())
            }
            #[cfg(brz_replay_timer)]
            {
                let _ = generate;
                transport::read(site, stringify!($name)).await
            }
        }
    };
}
sample!(text, String);
sample!(integer, i64);
sample!(uuid_v4, String);
sample!(uuid_v7, String);

#[cfg(brz_replay_timer)]
mod transport {
    use super::*;
    use serde::{Deserialize, Serialize, de::DeserializeOwned};
    #[derive(Serialize)]
    struct Request<'a> {
        version: u16,
        generated_value: &'a str,
        scope: Scope,
        task_id: String,
        format: &'a str,
    }

    #[derive(Serialize)]
    #[serde(tag = "kind", rename_all = "snake_case")]
    enum Scope {
        Process,
        Case { case_id: String },
    }

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Response<T> {
        Input { format: String, value: T },
        Error { message: String },
    }

    #[cfg(unix)]
    pub(super) async fn read<T: DeserializeOwned>(site: &str, format: &str) -> io::Result<T> {
        use crate::{context, tokio::time::timer_socket_path, wire};
        use tokio::{io::BufReader, net::UnixStream, time::timeout};
        let task_id = context::Operation::current()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("missing BrzCtx for generated input {site}"),
                )
            })?
            .owner_id();
        let scope = match context::active_case_id()? {
            Some(case) => Scope::Case {
                case_id: case.to_string(),
            },
            None => Scope::Process,
        };
        let request = Request {
            version: wire::VERSION,
            generated_value: site,
            scope,
            task_id,
            format,
        };
        let socket = std::env::var_os(crate::TIMER_SOCKET_ENV);
        timeout(std::time::Duration::from_secs(5), async {
            let mut stream = UnixStream::connect(timer_socket_path(socket.as_deref())).await?;
            wire::write_frame(&mut stream, &request).await?;
            match wire::read_frame::<Response<T>>(&mut BufReader::new(stream)).await? {
                Response::Input {
                    format: actual,
                    value,
                } if actual == format => Ok(value),
                Response::Input { .. } => Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "unexpected generated input format",
                )),
                Response::Error { message } => Err(io::Error::other(message)),
            }
        })
        .await?
    }

    #[cfg(not(unix))]
    pub(super) async fn read<T: DeserializeOwned>(_: &str, _: &str) -> io::Result<T> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "generated input Replay requires Unix sockets",
        ))
    }
}

#[cfg(all(test, not(brz_replay_timer)))]
#[tokio::test]
async fn native_calls_the_generator_once() {
    let mut calls = 0;
    assert_eq!(
        integer("example", || {
            calls += 1;
            42
        })
        .await
        .unwrap(),
        42
    );
    assert_eq!(calls, 1);
}

#[cfg(all(test, brz_replay_timer, unix))]
#[tokio::test]
async fn replay_cannot_fall_back_when_context_is_missing() {
    assert!(
        text("example", || panic!("must not generate"))
            .await
            .is_err()
    );
}
