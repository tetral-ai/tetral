use std::future::Future;

use tokio::sync::watch;

use crate::defect::CatchDefect;
use crate::scope::{Scope, TaskFailure};
use crate::stop::{StopSignal, Stopped, race};

pub struct SharedWork<T> {
    result: watch::Receiver<Option<Result<T, TaskFailure>>>,
}

impl<T> Clone for SharedWork<T> {
    fn clone(&self) -> SharedWork<T> {
        SharedWork {
            result: self.result.clone(),
        }
    }
}

impl<T: Clone + Send + Sync + 'static> SharedWork<T> {
    pub fn start<F>(scope: &Scope, work: F) -> SharedWork<T>
    where
        F: Future<Output = T> + Send + 'static,
    {
        let (publish, result) = watch::channel(None);
        drop(scope.spawn(async move {
            let outcome = CatchDefect::new(work).await.map_err(TaskFailure::Defect);
            publish.send_replace(Some(outcome));
        }));
        SharedWork { result }
    }

    pub async fn wait(&self, signal: &StopSignal) -> Result<Result<T, TaskFailure>, Stopped> {
        let mut result = self.result.clone();
        race(signal, async move {
            match result.wait_for(Option::is_some).await {
                Ok(published) => published.clone().unwrap_or(Err(TaskFailure::Aborted)),
                Err(_) => Err(TaskFailure::Aborted),
            }
        })
        .await
    }
}
