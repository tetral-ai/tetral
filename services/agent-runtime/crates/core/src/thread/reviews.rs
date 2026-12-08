use std::future::Future;
use std::sync::Arc;

use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Mark, QueueReceiver, QueueSender, Spawner, StopSignal, bounded_queue, race,
};

use crate::ids::ReviewToken;
use crate::ports::ReviewerPort;
use crate::ports::reviewer_port::{Recorded, ReviewInput, Staged};
use crate::review::conversation::Conversation;

const WORDS_OF_A_REVIEW: usize = 1;

pub(super) struct Verdict {
    token: ReviewToken,
    pub(super) staged: Staged,
    pub(super) recorded: QueueSender<Recorded>,
}

#[derive(Default)]
pub(super) struct Cleanups(Vec<Mark>);

impl Cleanups {
    pub(super) fn begin(&mut self) -> Mark {
        self.0.retain(|ended| !ended.is_set());
        let ended = Mark::default();
        self.0.push(ended.clone());
        ended
    }

    pub(super) fn owed(&self) -> bool {
        self.0.iter().any(|ended| !ended.is_set())
    }

    pub(super) fn ended(&self, signal: &StopSignal) -> impl Future<Output = ()> + use<> {
        let begun = self.0.clone();
        let signal = signal.clone();
        async move {
            for ended in begun {
                if race(&signal, ended.wait()).await.is_err() {
                    return;
                }
            }
        }
    }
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
        handing: QueueSender<Arc<Conversation>>,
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
            let compacted = reviewer.clean(&owner, held, said).await;
            if let Some(conversation) = compacted {
                drop(handing.send(conversation, &owner.signal(), None).await);
            }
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
