use std::future::Future;
use std::sync::Arc;

use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::grpc_code::GrpcCode;
use tetral_runtime_core::ids::{EventId, ReviewId, ReviewToken, SessionThreadId};
use tetral_runtime_core::ports::review_port::ReviewRecord;
use tetral_runtime_core::ports::reviewer_port::{
    Recorded, ReviewInput, ReviewerPort, Staged, StagedReview,
};
use tetral_runtime_core::ports::turn_port::{WriteAnswer, WriteResult};
use tetral_runtime_core::review::answer::{
    Decision, Outcome, ReviewFailure, RiskLevel, UserAuthorization, denial_text,
};
use tetral_runtime_core::review::conversation::{Conversation, Leaves};
use tetral_runtime_core::scope::ThreadScope;
use tetral_runtime_kernel::{Mark, Spawner, race};
use tokio::sync::{mpsc, oneshot};

pub type Verdict = Result<Decision, ReviewFailure>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Records {
    AnsweredAtOnce,
    Held,
}

#[derive(Clone)]
pub struct FakeReviewerPort {
    reviews: mpsc::UnboundedSender<HeldReview>,
    records: mpsc::UnboundedSender<HeldRecord>,
    cleanups: mpsc::UnboundedSender<Cleaned>,
    held: Records,
}

pub struct FakeReviewer {
    reviews: mpsc::UnboundedReceiver<HeldReview>,
    records: mpsc::UnboundedReceiver<HeldRecord>,
    cleanups: mpsc::UnboundedReceiver<Cleaned>,
}

pub struct HeldReview {
    pub input: ReviewInput,
    answer: oneshot::Sender<Staged>,
    cancel: Mark,
}

pub struct HeldRecord {
    pub reviewer: ThreadScope,
    pub record: ReviewRecord,
    answer: Option<oneshot::Sender<WriteResult<EventId>>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cleaned {
    pub review: ReviewToken,
    pub recorded: Recorded,
}

pub const REVIEWER_THREAD: &str = "sthr_fake_reviewer";

fn reviewer(held: Records) -> (FakeReviewerPort, FakeReviewer) {
    let (reviews, held_reviews) = mpsc::unbounded_channel();
    let (records, held_records) = mpsc::unbounded_channel();
    let (cleanups, cleaned) = mpsc::unbounded_channel();
    (
        FakeReviewerPort {
            reviews,
            records,
            cleanups,
            held,
        },
        FakeReviewer {
            reviews: held_reviews,
            records: held_records,
            cleanups: cleaned,
        },
    )
}

pub fn fake_reviewer() -> (FakeReviewerPort, FakeReviewer) {
    reviewer(Records::AnsweredAtOnce)
}

pub fn fake_reviewer_holding_records() -> (FakeReviewerPort, FakeReviewer) {
    reviewer(Records::Held)
}

pub fn allowed() -> Verdict {
    Ok(Decision {
        outcome: Outcome::Allow,
        risk_level: RiskLevel::Low,
        user_authorization: UserAuthorization::Unknown,
        rationale: "Auto-review returned a low-risk allow decision.".into(),
    })
}

pub fn deny(rationale: &str) -> Verdict {
    Ok(Decision {
        outcome: Outcome::Deny,
        risk_level: RiskLevel::High,
        user_authorization: UserAuthorization::Unknown,
        rationale: rationale.into(),
    })
}

pub fn denial_message(tool: &str, rationale: &str) -> String {
    denial_text(tool, rationale)
}

pub fn staged(
    input: &ReviewInput,
    verdict: Verdict,
    completes: Option<Arc<Conversation>>,
    leaves: Leaves,
) -> Staged {
    Staged::Decided(StagedReview {
        reviewer: SessionThreadId(REVIEWER_THREAD.to_owned()),
        review: review_id(input),
        verdict,
        completes,
        leaves,
    })
}

pub fn review_id(input: &ReviewInput) -> ReviewId {
    ReviewId(format!("review_{}", input.review_token.0))
}

pub fn record_event(review: &ReviewId) -> EventId {
    EventId(format!("evt_record_of_{}", review.0))
}

impl FakeReviewer {
    pub async fn next(&mut self) -> HeldReview {
        self.reviews
            .recv()
            .await
            .expect("the fake reviewer's reviews stay open while the test holds it")
    }

    pub fn try_next(&mut self) -> Option<HeldReview> {
        self.reviews.try_recv().ok()
    }

    pub async fn next_record(&mut self) -> HeldRecord {
        self.records
            .recv()
            .await
            .expect("the fake reviewer's records stay open while the test holds it")
    }

    pub fn try_next_record(&mut self) -> Option<HeldRecord> {
        self.records.try_recv().ok()
    }

    pub async fn next_cleaned(&mut self) -> Cleaned {
        self.cleanups
            .recv()
            .await
            .expect("the fake reviewer's cleanups stay open while the test holds it")
    }

    pub fn try_next_cleaned(&mut self) -> Option<Cleaned> {
        self.cleanups.try_recv().ok()
    }
}

impl HeldReview {
    pub fn answer(self, verdict: Verdict) {
        let staged = staged(&self.input, verdict, None, Leaves::Nothing);
        self.stage(staged);
    }

    pub fn stage(self, staged: Staged) {
        let _ = self.answer.send(staged);
    }

    pub async fn dropped(&mut self) {
        self.cancel.wait().await;
    }

    pub fn is_dropped(&self) -> bool {
        self.cancel.is_set()
    }
}

impl HeldRecord {
    pub fn answer(mut self, answer: WriteResult<EventId>) {
        if let Some(sender) = self.answer.take() {
            let _ = sender.send(answer);
        }
    }

    pub fn commit(self) {
        let event = record_event(&self.record.review);
        self.answer(Ok(WriteAnswer::Committed(event)));
    }
}

impl ReviewerPort for FakeReviewerPort {
    type Held = ReviewToken;

    fn review(
        &self,
        owner: &Spawner,
        input: ReviewInput,
        cancel: Mark,
    ) -> impl Future<Output = (Staged, ReviewToken)> + Send + 'static {
        let reviews = self.reviews.clone();
        let signal = owner.signal();
        async move {
            let token = input.review_token;
            let gone = RuntimeFailure::AgentControllerCall(GrpcCode::Unavailable);
            let (answer, answered) = oneshot::channel();
            let held = HeldReview {
                input,
                answer,
                cancel: cancel.clone(),
            };
            if reviews.send(held).is_err() {
                return (Staged::Unwritable(gone), token);
            }
            let staged = tokio::select! {
                biased;
                () = cancel.wait() => Staged::Cut,
                answered = race(&signal, answered) => match answered {
                    Ok(Ok(staged)) => staged,
                    Ok(Err(_)) => Staged::Unwritable(gone),
                    Err(_) => Staged::Cut,
                },
            };
            (staged, token)
        }
    }

    async fn record(
        &self,
        _owner: &Spawner,
        reviewer: &ThreadScope,
        record: ReviewRecord,
    ) -> WriteResult<EventId> {
        let event = record_event(&record.review);
        let (answer, answered) = oneshot::channel();
        let answer = match self.held {
            Records::Held => Some(answer),
            Records::AnsweredAtOnce => {
                let _ = answer.send(Ok(WriteAnswer::Committed(event.clone())));
                None
            }
        };
        let held = HeldRecord {
            reviewer: reviewer.clone(),
            record,
            answer,
        };
        if self.records.send(held).is_err() {
            return Ok(WriteAnswer::Committed(event));
        }
        answered.await.unwrap_or(Ok(WriteAnswer::Committed(event)))
    }

    fn clean<W>(
        &self,
        _owner: &Spawner,
        review: ReviewToken,
        recorded: W,
    ) -> impl Future<Output = Option<Arc<Conversation>>> + Send + 'static
    where
        W: Future<Output = Recorded> + Send + 'static,
    {
        let cleanups = self.cleanups.clone();
        async move {
            let recorded = recorded.await;
            let _ = cleanups.send(Cleaned { review, recorded });
            None
        }
    }
}
