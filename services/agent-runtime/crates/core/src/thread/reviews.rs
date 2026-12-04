use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, QueueReceiver, QueueSender, Scope, Spawner, StopSignal, bounded_queue,
};

use crate::ids::ReviewToken;
use crate::ports::ReviewerPort;
use crate::ports::reviewer_port::{Review, ReviewInput};

pub(super) struct Verdict {
    token: ReviewToken,
    pub(super) review: Review,
}

pub(super) struct Reviews {
    owner: Spawner,
    tasks: Scope,
    verdicts: QueueReceiver<Verdict>,
    reporter: QueueSender<Verdict>,
    awaited: Option<ReviewToken>,
}

impl Reviews {
    pub(super) fn of(owner: &Spawner) -> Reviews {
        let (reporter, verdicts) = bounded_queue(DEFAULT_QUEUE_BOUND);
        Reviews {
            owner: owner.clone(),
            tasks: owner.child(),
            verdicts,
            reporter,
            awaited: None,
        }
    }

    pub(super) fn begin<R: ReviewerPort>(&mut self, reviewer: &R, input: ReviewInput) {
        let token = input.review_token;
        let reviewing = reviewer.review(input);
        let reporter = self.reporter.clone();
        let signal = self.tasks.signal();
        drop(self.tasks.spawn(async move {
            let review = reviewing.await;
            drop(
                reporter
                    .send(Verdict { token, review }, &signal, None)
                    .await,
            );
        }));
        self.awaited = Some(token);
    }

    pub(super) fn cancel(&mut self) {
        self.tasks = self.owner.child();
        self.awaited = None;
    }

    pub(super) async fn next(&mut self, signal: &StopSignal) -> Option<Verdict> {
        self.verdicts.receive(signal).await.ok().flatten()
    }

    pub(super) fn awaits(&self, verdict: &Verdict) -> bool {
        self.awaited == Some(verdict.token)
    }
}
