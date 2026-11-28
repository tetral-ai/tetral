use tetral_runtime_core::answers::TokenReviewAnswer;
use tetral_runtime_core::failures::RuntimeFailure;
use tetral_runtime_core::ids::BearerToken;
use tetral_runtime_core::ports::TokenPort;

pub const FAKE_OUTBOUND_TOKEN: &str = "fake-outbound-token";

#[derive(Clone)]
pub struct FixedTokens {
    review: Result<TokenReviewAnswer, RuntimeFailure>,
}

impl FixedTokens {
    pub fn answering(review: Result<TokenReviewAnswer, RuntimeFailure>) -> FixedTokens {
        FixedTokens { review }
    }

    pub fn outbound_only() -> FixedTokens {
        FixedTokens {
            review: Ok(TokenReviewAnswer::NotAuthenticated),
        }
    }
}

impl TokenPort for FixedTokens {
    async fn outbound_token(&self) -> Result<BearerToken, RuntimeFailure> {
        Ok(BearerToken(FAKE_OUTBOUND_TOKEN.to_owned()))
    }

    async fn review_material(&self) -> Result<(), RuntimeFailure> {
        Ok(())
    }

    async fn review(&self, _token: BearerToken) -> Result<TokenReviewAnswer, RuntimeFailure> {
        self.review.clone()
    }
}
