//! Replay adapter for a real brz-schedule registry. Regular builds use their own provider.
use brz_schedule::{JobProvider, Result};
use std::{future::Future, sync::Arc};

#[cfg(all(brz_replay_timer, unix))]
mod provider;

/// Share one provider between the worker, scheduler and scoped handler wrappers.
#[derive(Default, Clone)]
pub struct ReplayJobs {
    #[cfg(all(brz_replay_timer, unix))]
    inner: Option<Arc<provider::ReplayJobProvider>>,
}

impl ReplayJobs {
    pub fn from_environment() -> Self {
        Self {
            #[cfg(all(brz_replay_timer, unix))]
            inner: std::env::var_os("BRZ_REPLAY_SCHEDULER_SOCKET")
                .map(|path| Arc::new(provider::ReplayJobProvider::new(path.into()))),
        }
    }

    pub fn provider(&self) -> Option<Arc<dyn JobProvider>> {
        #[cfg(all(brz_replay_timer, unix))]
        return self.inner.clone().map(|p| p as Arc<dyn JobProvider>);
        #[cfg(not(all(brz_replay_timer, unix)))]
        None
    }

    pub async fn scope<T>(&self, _job_id: &str, run: impl Future<Output = Result<T>>) -> Result<T> {
        #[cfg(all(brz_replay_timer, unix))]
        if let Some(provider) = &self.inner {
            let context = provider.context(_job_id)?;
            return crate::context::scope(&context, run).await;
        }
        run.await
    }
}
