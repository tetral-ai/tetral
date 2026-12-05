use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Mark, QueueReceiver, QueueSender, Spawner, StopSignal, bounded_queue,
};

use crate::ids::ReviewToken;
use crate::ports::ReviewerPort;
use crate::ports::reviewer_port::{Recorded, ReviewInput, Staged};

const WORDS_OF_A_REVIEW: usize = 1;

pub(super) struct Verdict {
    token: ReviewToken,
    pub(super) staged: Staged,
    pub(super) recorded: QueueSender<Recorded>,
}

pub(super) struct Reviews {
    owner: Spawner,
    verdicts: QueueReceiver<Verdict>,
    reporter: QueueSender<Verdict>,
    awaited: Option<(ReviewToken, Mark)>,
}

impl Reviews {
    pub(super) fn of(owner: &Spawner) -> Reviews {
        let (reporter, verdicts) = bounded_queue(DEFAULT_QUEUE_BOUND);
        Reviews {
            owner: owner.clone(),
            verdicts,
            reporter,
            awaited: None,
        }
    }

    pub(super) fn begin<R: ReviewerPort>(
        &mut self,
        reviewer: &R,
        input: ReviewInput,
        cleaned: Mark,
    ) {
        let token = input.review_token;
        let cancel = Mark::default();
        let reviewing = reviewer.review(&self.owner, input, cancel.clone());
        let reviewer = reviewer.clone();
        let owner = self.owner.clone();
        let reporter = self.reporter.clone();
        drop(self.owner.spawn(async move {
            let signal = owner.signal();
            let (staged, held) = reviewing.await;
            let (recorded, mut said) = bounded_queue(WORDS_OF_A_REVIEW);
            let verdict = Verdict {
                token,
                staged,
                recorded,
            };
            drop(reporter.send(verdict, &signal, None).await);
            let said = async move {
                let word = said.receive(&signal).await;
                word.ok().flatten().unwrap_or(Recorded::Nothing)
            };
            reviewer.clean(&owner, held, said).await;
            cleaned.set();
        }));
        self.awaited = Some((token, cancel));
    }

    pub(super) fn cancel(&mut self) {
        if let Some((_, cancel)) = self.awaited.take() {
            cancel.set();
        }
    }

    pub(super) async fn next(&mut self, signal: &StopSignal) -> Option<Verdict> {
        self.verdicts.receive(signal).await.ok().flatten()
    }

    pub(super) fn awaits(&self, verdict: &Verdict) -> bool {
        self.awaited
            .as_ref()
            .is_some_and(|(token, _)| *token == verdict.token)
    }
}

impl Drop for Reviews {
    fn drop(&mut self) {
        self.cancel();
    }
}
