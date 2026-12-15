use std::future::Future;

use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct StopSignal {
    token: CancellationToken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the scope stopped")]
pub struct Stopped;

impl StopSignal {
    pub(crate) fn new() -> StopSignal {
        StopSignal {
            token: CancellationToken::new(),
        }
    }

    pub(crate) fn child(&self) -> StopSignal {
        StopSignal {
            token: self.token.child_token(),
        }
    }

    pub(crate) fn stop(&self) {
        self.token.cancel();
    }

    pub fn is_stopped(&self) -> bool {
        self.token.is_cancelled()
    }

    pub(crate) async fn stopped(&self) {
        self.token.cancelled().await;
    }
}

pub async fn race<F: Future>(signal: &StopSignal, future: F) -> Result<F::Output, Stopped> {
    tokio::select! {
        biased;
        () = signal.stopped() => Err(Stopped),
        output = future => Ok(output),
    }
}
