use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default)]
pub struct Mark {
    token: CancellationToken,
}

impl Mark {
    pub fn set(&self) {
        self.token.cancel();
    }

    pub fn is_set(&self) -> bool {
        self.token.is_cancelled()
    }

    pub async fn wait(&self) {
        self.token.cancelled().await;
    }
}
