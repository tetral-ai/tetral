use std::future::Future;

use tetral_runtime_core::ports::reviewer_port::{
    ReasonCode, Review, ReviewInput, ReviewerPort, TurnBreaker,
};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone)]
pub struct FakeReviewerPort {
    reviews: mpsc::UnboundedSender<HeldReview>,
}

pub struct FakeReviewer {
    reviews: mpsc::UnboundedReceiver<HeldReview>,
}

pub struct HeldReview {
    pub input: ReviewInput,
    answer: oneshot::Sender<Review>,
}

pub fn fake_reviewer() -> (FakeReviewerPort, FakeReviewer) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (
        FakeReviewerPort { reviews: sender },
        FakeReviewer { reviews: receiver },
    )
}

pub fn denial(reason_code: ReasonCode, message: &str) -> Review {
    Review::Deny {
        reason_code,
        message: message.into(),
        breaker: TurnBreaker::Closed,
    }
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
}

impl HeldReview {
    pub fn answer(self, review: Review) {
        let _ = self.answer.send(review);
    }

    pub async fn dropped(&mut self) {
        self.answer.closed().await;
    }

    pub fn is_dropped(&self) -> bool {
        self.answer.is_closed()
    }
}

impl ReviewerPort for FakeReviewerPort {
    fn review(&self, input: ReviewInput) -> impl Future<Output = Review> + Send + 'static {
        let reviews = self.reviews.clone();
        async move {
            let unavailable = || denial(ReasonCode::Indeterminate, "the fake reviewer is gone");
            let (answer, answered) = oneshot::channel();
            if reviews.send(HeldReview { input, answer }).is_err() {
                return unavailable();
            }
            answered.await.unwrap_or_else(|_| unavailable())
        }
    }
}
