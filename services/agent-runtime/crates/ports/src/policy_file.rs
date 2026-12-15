use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tetral_observability::{Cause, FieldValue, write_failure};
use tetral_runtime_core::ports::ReviewPolicyPort;
use tetral_runtime_core::ports::policy_port::ReviewPolicy;
use tetral_runtime_kernel::{
    DEFAULT_QUEUE_BOUND, Instant, QueueReceiver, QueueSender, Spawner, StopSignal, Stopped,
    bounded_queue, now, race,
};
use tokio::io::AsyncReadExt;

pub const LARGEST_POLICY_BYTES: u64 = 65_536;
const WARNING_INTERVAL: Duration = Duration::from_secs(60);
const COMPONENT: &str = "agent-runtime";
const FALLBACK: &str = "reviewer.prompt_file_fallback";

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
enum Unusable {
    #[error("the review policy file is missing")]
    Missing,
    #[error("the review policy file is not readable")]
    Unreadable,
    #[error("the review policy file is not valid UTF-8")]
    NotUtf8,
    #[error("the review policy file is empty or holds only white space")]
    Empty,
    #[error("the review policy file is larger than 65536 bytes")]
    TooLarge,
}

impl Unusable {
    fn code(self) -> &'static str {
        match self {
            Unusable::Missing => "missing",
            Unusable::Unreadable => "unreadable",
            Unusable::NotUtf8 => "not_utf8",
            Unusable::Empty => "empty",
            Unusable::TooLarge => "too_large",
        }
    }
}

struct Asked(QueueSender<ReviewPolicy>);

#[derive(Clone)]
pub struct PolicyFile {
    keeper: Option<QueueSender<Asked>>,
}

impl PolicyFile {
    pub fn built_in() -> PolicyFile {
        PolicyFile { keeper: None }
    }

    pub fn kept_in(owner: &Spawner, path: Option<PathBuf>) -> PolicyFile {
        let Some(path) = path else {
            return PolicyFile::built_in();
        };
        let (keeper, asked) = bounded_queue(DEFAULT_QUEUE_BOUND);
        drop(owner.spawn(keep(path, asked, owner.signal())));
        PolicyFile {
            keeper: Some(keeper),
        }
    }
}

impl ReviewPolicyPort for PolicyFile {
    async fn read(&self, signal: &StopSignal) -> Result<ReviewPolicy, Stopped> {
        match &self.keeper {
            None => Ok(ReviewPolicy::BuiltIn),
            Some(keeper) => keeper.ask(Asked, signal).await.map_err(|_| Stopped),
        }
    }
}

async fn keep(path: PathBuf, mut asked: QueueReceiver<Asked>, signal: StopSignal) {
    let mut warned: Option<Instant> = None;
    while let Ok(Some(Asked(reply))) = asked.receive(&signal).await {
        let Ok(read) = race(&signal, text_of(&path)).await else {
            return;
        };
        let policy = match read {
            Ok(text) => ReviewPolicy::OfTheOperator(text),
            Err(cause) => {
                let at = now();
                if warned.is_none_or(|earlier| at.duration_since(earlier) >= WARNING_INTERVAL) {
                    warned = Some(at);
                    record_fallback(cause);
                }
                ReviewPolicy::BuiltIn
            }
        };
        drop(reply.send(policy, &signal, None).await);
    }
}

async fn text_of(path: &Path) -> Result<Arc<str>, Unusable> {
    let file = match tokio::fs::File::open(path).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(Unusable::Missing);
        }
        Err(_) => return Err(Unusable::Unreadable),
    };
    let mut bytes = Vec::new();
    file.take(LARGEST_POLICY_BYTES + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| Unusable::Unreadable)?;
    if bytes.len() as u64 > LARGEST_POLICY_BYTES {
        return Err(Unusable::TooLarge);
    }
    let text = String::from_utf8(bytes).map_err(|_| Unusable::NotUtf8)?;
    if text.trim().is_empty() {
        return Err(Unusable::Empty);
    }
    Ok(text.into())
}

fn record_fallback(cause: Unusable) {
    write_failure(
        FALLBACK,
        cause.code(),
        Cause::of(&cause),
        &[
            ("component", FieldValue::Text(COMPONENT.to_owned())),
            (
                "message",
                FieldValue::Text(
                    "the built-in review policy stands in for the operator's file".to_owned(),
                ),
            ),
        ],
    );
}
