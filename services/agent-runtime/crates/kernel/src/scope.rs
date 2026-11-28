use std::future::Future;
use std::sync::Arc;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::task::task_tracker::TaskTrackerToken;

use crate::clock::{Instant, within};
use crate::defect::{CatchDefect, Defect, write_task_defect};
use crate::stop::StopSignal;

struct Level {
    signal: StopSignal,
    abort: CancellationToken,
    trackers: Vec<TaskTracker>,
}

pub struct Scope {
    level: Arc<Level>,
}

#[derive(Clone)]
pub struct Spawner {
    level: Arc<Level>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TaskFailure {
    Defect(Defect),
    Aborted,
}

pub struct Task<T> {
    handle: JoinHandle<Option<Result<T, Defect>>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttemptEnd<T> {
    Answered(T),
    DeadlinePassed,
    Panicked(Defect),
    Cancelled,
}

pub struct DurableAttempt<T> {
    handle: JoinHandle<AttemptEnd<T>>,
}

impl Level {
    fn running_tasks(&self) -> usize {
        self.trackers[0].len()
    }

    fn tokens(&self) -> Vec<TaskTrackerToken> {
        self.trackers.iter().map(TaskTracker::token).collect()
    }

    fn child(&self) -> Level {
        let mut trackers = vec![TaskTracker::new()];
        trackers.extend(self.trackers.iter().cloned());
        Level {
            signal: self.signal.child(),
            abort: self.abort.child_token(),
            trackers,
        }
    }

    fn spawn<F>(&self, future: F) -> Task<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let tokens = self.tokens();
        let abort = self.abort.clone();
        let handle = tokio::spawn(async move {
            let _tokens = tokens;
            tokio::select! {
                biased;
                () = abort.cancelled() => None,
                outcome = CatchDefect::new(future) => Some(outcome),
            }
        });
        Task { handle }
    }

    fn spawn_durable<F>(
        &self,
        component: &'static str,
        deadline: Instant,
        future: F,
    ) -> DurableAttempt<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let tokens = self.tokens();
        let handle = tokio::spawn(async move {
            let _tokens = tokens;
            let end = CatchDefect::new(async move {
                match within(deadline, future).await {
                    Ok(answer) => AttemptEnd::Answered(answer),
                    Err(_) => AttemptEnd::DeadlinePassed,
                }
            })
            .await
            .unwrap_or_else(AttemptEnd::Panicked);
            if let AttemptEnd::Panicked(defect) = &end {
                write_task_defect(component, defect);
            }
            end
        });
        DurableAttempt { handle }
    }
}

impl Scope {
    pub fn root() -> Scope {
        Scope {
            level: Arc::new(Level {
                signal: StopSignal::new(),
                abort: CancellationToken::new(),
                trackers: vec![TaskTracker::new()],
            }),
        }
    }

    pub fn child(&self) -> Scope {
        Scope {
            level: Arc::new(self.level.child()),
        }
    }

    pub fn signal(&self) -> StopSignal {
        self.level.signal.clone()
    }

    pub fn running_tasks(&self) -> usize {
        self.level.running_tasks()
    }

    pub fn spawner(&self) -> Spawner {
        Spawner {
            level: Arc::clone(&self.level),
        }
    }

    pub fn spawn<F>(&self, future: F) -> Task<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.level.spawn(future)
    }

    pub fn spawn_durable<F>(
        &self,
        component: &'static str,
        deadline: Instant,
        future: F,
    ) -> DurableAttempt<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.level.spawn_durable(component, deadline, future)
    }

    pub async fn close(self) {
        self.level.signal.stop();
        let own = &self.level.trackers[0];
        own.close();
        own.wait().await;
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        self.level.abort.cancel();
    }
}

impl Spawner {
    pub fn signal(&self) -> StopSignal {
        self.level.signal.clone()
    }

    pub fn running_tasks(&self) -> usize {
        self.level.running_tasks()
    }

    pub fn child(&self) -> Scope {
        Scope {
            level: Arc::new(self.level.child()),
        }
    }

    pub fn spawn<F>(&self, future: F) -> Task<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.level.spawn(future)
    }

    pub fn spawn_durable<F>(
        &self,
        component: &'static str,
        deadline: Instant,
        future: F,
    ) -> DurableAttempt<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.level.spawn_durable(component, deadline, future)
    }
}

impl<T> Task<T> {
    pub async fn join(self) -> Result<T, TaskFailure> {
        match self.handle.await {
            Ok(Some(Ok(output))) => Ok(output),
            Ok(Some(Err(defect))) => Err(TaskFailure::Defect(defect)),
            Ok(None) | Err(_) => Err(TaskFailure::Aborted),
        }
    }
}

impl<T> DurableAttempt<T> {
    pub async fn end(self) -> AttemptEnd<T> {
        match self.handle.await {
            Ok(end) => end,
            Err(error) if error.is_panic() => AttemptEnd::Panicked(Defect { location: None }),
            Err(_) => AttemptEnd::Cancelled,
        }
    }
}
