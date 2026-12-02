use super::DeadlineError;
use crate::tokio::time::{TimerKey, sleep_until_on};
use ::tokio::{sync::watch, task::JoinHandle, time::Instant};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    io,
    path::Path,
    sync::{Arc, LazyLock, Mutex},
};

#[derive(Debug)]
pub(super) struct Wait {
    state: watch::Receiver<Option<DeadlineError>>,
    registration: JoinHandle<()>,
}

impl Drop for Wait {
    fn drop(&mut self) {
        self.registration.abort();
    }
}

impl Wait {
    pub(super) fn start(socket: &Path, site: &'static str, stream: &str, at: Instant) -> Self {
        let socket = socket.to_owned();
        let stream = stream_name(stream);
        let occurrence = next_occurrence(site, stream.clone());
        let (notify, state) = watch::channel(None);
        let registration = ::tokio::spawn(async move {
            let key = TimerKey {
                case_id: "session",
                site,
                stream: &stream,
                occurrence,
                consumed_through: 0,
            };
            let terminal = match sleep_until_on(&socket, key, at).await {
                Ok(()) => DeadlineError::Elapsed,
                Err(error) => DeadlineError::Control(Arc::new(error)),
            };
            notify.send_replace(Some(terminal));
        });
        Self {
            state,
            registration,
        }
    }

    pub(super) fn ended(&self) -> bool {
        self.state.borrow().is_some() || self.state.has_changed().is_err()
    }

    pub(super) async fn terminal(&self) -> DeadlineError {
        let mut state = self.state.clone();
        match state.wait_for(Option::is_some).await {
            Ok(state) => state
                .as_ref()
                .expect("wait_for observed completion")
                .clone(),
            Err(_) => DeadlineError::Control(Arc::new(io::Error::other(
                "Replay timer registration task ended without a result",
            ))),
        }
    }
}

fn stream_name(stream: &str) -> Arc<str> {
    if !stream.is_empty() && stream.len() <= 256 && !stream.chars().any(char::is_control) {
        stream.into()
    } else {
        format!("sha256:{:x}", Sha256::digest(stream.as_bytes())).into()
    }
}

fn next_occurrence(site: &'static str, stream: Arc<str>) -> u64 {
    type Counts = HashMap<(&'static str, Arc<str>), u64>;
    static COUNTS: LazyLock<Mutex<Counts>> = LazyLock::new(Mutex::default);
    let mut counts = COUNTS.lock().expect("session timer counter poisoned");
    let count = counts.entry((site, stream)).or_default();
    *count += 1;
    *count
}
