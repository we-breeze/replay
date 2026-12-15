//! Explicit samples of non-secret input. Replay checks the candidate and returns the recorded input.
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
        let micros = transport::read::<i64>(site, "unix_micros", || None).await?;
        chrono::DateTime::from_timestamp_micros(micros)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid generated time"))
    }
}

/// Wrap a synchronous chrono clock read at the point of use.
/// Native builds evaluate the expression once. Replay converts the recorded
/// instant to the same timezone without reading the host clock.
#[macro_export]
macro_rules! now {
    ($site:expr, $read:expr $(,)?) => {
        $crate::generated::clock_at($site, || $read)
    };
}

#[doc(hidden)]
pub async fn clock_at<T: From<chrono::DateTime<chrono::Utc>>>(
    site: &str,
    read: impl FnOnce() -> T,
) -> io::Result<T> {
    #[cfg(not(brz_replay_timer))]
    {
        let _ = site;
        Ok(read())
    }
    #[cfg(brz_replay_timer)]
    {
        let _ = read;
        now(site).await.map(T::from)
    }
}

// A clock read provides an instant. Comparing two machines' readings cannot
// validate a generator, so Replay never calls the live clock here.
macro_rules! clock {
    ($name:ident, $ty:ty) => {
        pub async fn $name(site: &str, read: impl FnOnce() -> $ty) -> io::Result<$ty> {
            #[cfg(not(brz_replay_timer))]
            {
                let _ = site;
                Ok(read())
            }
            #[cfg(brz_replay_timer)]
            {
                let _ = read;
                transport::read(site, stringify!($name), || None).await
            }
        }
    };
}
clock!(unix_seconds, i64);
clock!(unix_millis, i64);
clock!(unix_micros, i64);
clock!(rfc3339, String);

/// Fractional seconds from e.g. Python time.time(). Parse the original
/// decimal representation once, without quantizing it to microseconds.
pub async fn unix_seconds_f64(site: &str, read: impl FnOnce() -> f64) -> io::Result<f64> {
    #[cfg(not(brz_replay_timer))]
    {
        let _ = site;
        Ok(read())
    }
    #[cfg(brz_replay_timer)]
    {
        let _ = read;
        let value = transport::read::<String>(site, "unix_seconds_f64", || None).await?;
        value
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid fractional seconds"))
    }
}

macro_rules! sample {
    ($name:ident, $ty:ty) => {
        #[doc = concat!("Generate one ",stringify!($name)," candidate. Replay checks its format, then returns the Source value. Use a side-effect-free generator.")]
        pub async fn $name(site: &str, generate: impl FnOnce() -> $ty) -> io::Result<$ty> {
            #[cfg(not(brz_replay_timer))]
            {
                let _ = site;
                Ok(generate())
            }
            #[cfg(brz_replay_timer)]
            {
                transport::read(site, stringify!($name), || Some(generate().to_string())).await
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
        #[serde(skip_serializing_if = "Option::is_none")]
        candidate: Option<String>,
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
    pub(super) async fn read<T: DeserializeOwned>(
        site: &str,
        format: &str,
        candidate: impl FnOnce() -> Option<String>,
    ) -> io::Result<T> {
        use crate::{context, tokio::time::timer_socket_path, wire};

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
            candidate: candidate(),
        };
        let socket = std::env::var_os(crate::TIMER_SOCKET_ENV);
        exchange(timer_socket_path(socket.as_deref()), request).await
    }

    #[cfg(unix)]
    async fn exchange<T: DeserializeOwned>(
        socket: &std::path::Path,
        request: Request<'_>,
    ) -> io::Result<T> {
        use crate::wire;
        use tokio::{io::BufReader, net::UnixStream, time::timeout};
        let format = request.format;
        timeout(std::time::Duration::from_secs(5), async {
            let mut stream = UnixStream::connect(socket).await?;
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

    #[cfg(all(test, unix))]
    #[tokio::test]
    async fn exchanges_a_candidate_for_the_recorded_value() -> io::Result<()> {
        use crate::wire;
        use tokio::{io::BufReader, net::UnixListener};
        let dir = tempfile::tempdir()?;
        let socket = dir.path().join("generated.sock");
        let server = UnixListener::bind(&socket)?;
        let serve = async {
            let (mut stream, _) = server.accept().await?;
            let request: serde_json::Value =
                wire::read_frame(&mut BufReader::new(&mut stream)).await?;
            assert_eq!(request["candidate"], "abc");
            wire::write_frame(
                &mut stream,
                &serde_json::json!({"format":"text","value":"def"}),
            )
            .await
        };
        let request = Request {
            version: 1,
            generated_value: "task.id",
            scope: Scope::Process,
            task_id: "00000000-0000-4000-8000-000000000001".into(),
            format: "text",
            candidate: Some("abc".into()),
        };
        let ((), actual) = tokio::try_join!(serve, exchange::<String>(&socket, request))?;
        assert_eq!(actual, "def");
        Ok(())
    }

    #[cfg(not(unix))]
    pub(super) async fn read<T: DeserializeOwned>(
        _: &str,
        _: &str,
        _: impl FnOnce() -> Option<String>,
    ) -> io::Result<T> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "generated input Replay requires Unix sockets",
        ))
    }
}

#[cfg(all(test, not(brz_replay_timer)))]
#[tokio::test]
async fn native_calls_the_generator_once() {
    let mut reads = 0;
    let instant = chrono::DateTime::<chrono::Utc>::UNIX_EPOCH;
    assert_eq!(
        crate::now!("clock", {
            reads += 1;
            instant
        })
        .await
        .unwrap(),
        instant
    );
    assert_eq!(reads, 1);
    assert_eq!(unix_seconds("s", || 123).await.unwrap(), 123);
    assert_eq!(unix_millis("ms", || 123456).await.unwrap(), 123456);
    assert_eq!(unix_micros("us", || 123456789).await.unwrap(), 123456789);
    assert_eq!(unix_seconds_f64("sec", || 123.5).await.unwrap(), 123.5);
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
    let mut reads = 0;
    assert!(
        crate::now!("clock", {
            reads += 1;
            chrono::DateTime::<chrono::Utc>::UNIX_EPOCH
        })
        .await
        .is_err()
    );
    assert_eq!(reads, 0);
    assert!(
        unix_seconds_f64("example", || panic!("must not read clock"))
            .await
            .is_err()
    );
    assert!(
        text("example", || panic!("must not generate"))
            .await
            .is_err()
    );
}
