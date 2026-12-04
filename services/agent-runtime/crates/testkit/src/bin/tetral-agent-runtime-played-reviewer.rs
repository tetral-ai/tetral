use std::collections::BTreeMap;
use std::process::ExitCode;

use serde_json::{Value, json};
use tetral_runtime_core::context::{ContextEntry, ContextPart, EntryKind, ToolOutput};
use tetral_runtime_core::ports::reviewer_port::{ReasonCode, Review, ReviewInput};
use tetral_runtime_server::connected::run_connected;
use tetral_runtime_testkit::fake_reviewer::{FakeReviewer, HeldReview, denial, fake_reviewer};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};

const REVIEWER_ADDRESS: &str = "TETRAL_TEST_REVIEWER_ADDR";

fn main() -> ExitCode {
    let Ok(address) = std::env::var(REVIEWER_ADDRESS) else {
        return ExitCode::from(2);
    };
    run_connected(move || {
        let (port, reviews) = fake_reviewer();
        drop(tokio::spawn(played(address, reviews)));
        port
    })
}

fn part(part: &ContextPart) -> Value {
    match part {
        ContextPart::Text(text) => json!({"text": text.as_ref()}),
        ContextPart::Reasoning { text, .. } => json!({"reasoning": text.as_ref()}),
        ContextPart::Media { attachment, .. } => json!({"media": attachment.0}),
        ContextPart::ToolCall { call, tool, input } => {
            json!({"call": call.0, "tool": tool.as_ref(), "input": input.as_ref()})
        }
        ContextPart::ToolResult {
            call,
            output,
            is_error,
        } => {
            let text = match output {
                ToolOutput::Text(text) => Value::from(text.as_ref()),
                ToolOutput::Parts(_) => Value::Null,
            };
            json!({"result": call.0, "output": text, "is_error": is_error})
        }
    }
}

fn entry(entry: &ContextEntry) -> Value {
    let role = match entry.kind {
        EntryKind::User => "user",
        EntryKind::Assistant => "assistant",
        EntryKind::Notification => "notification",
        EntryKind::Compaction => "compaction",
    };
    json!({"role": role, "parts": entry.parts.iter().map(part).collect::<Vec<_>>()})
}

fn asked(review: u64, input: &ReviewInput) -> Value {
    json!({
        "review": review,
        "session": input.scope.session.0,
        "thread": input.scope.thread.0,
        "request": input.request.0,
        "call": input.call.0,
        "tool": input.tool.as_ref(),
        "input": input.input.as_ref(),
        "computer": input.computer.0,
        "history": input.history.iter().map(|held| entry(held)).collect::<Vec<_>>(),
    })
}

fn verdict(line: &Value) -> Option<(u64, Review)> {
    let review = line["review"].as_u64()?;
    let verdict = match line["verdict"].as_str()? {
        "allow" => Review::Allow,
        "deny" => {
            let reason = match line["reason_code"].as_str()? {
                "high_risk" => ReasonCode::HighRisk,
                "indeterminate" => ReasonCode::Indeterminate,
                _ => return None,
            };
            denial(reason, line["message"].as_str()?)
        }
        _ => return None,
    };
    Some((review, verdict))
}

async fn held_until_answered_or_ended(
    review: u64,
    mut held: HeldReview,
    answer: oneshot::Receiver<Review>,
    ended: mpsc::UnboundedSender<u64>,
) {
    tokio::select! {
        answer = answer => {
            if let Ok(answer) = answer {
                held.answer(answer);
            }
        }
        () = held.dropped() => {
            let _ = ended.send(review);
        }
    }
}

async fn played(address: String, mut reviews: FakeReviewer) {
    let stream = match TcpStream::connect(&address).await {
        Ok(stream) => stream,
        Err(error) => panic!("the test that plays the reviewer is not reached: {error}"),
    };
    let (read, mut write) = stream.into_split();
    let mut lines = BufReader::new(read).lines();
    let (ended, mut ends) = mpsc::unbounded_channel();
    let mut waiting: BTreeMap<u64, oneshot::Sender<Review>> = BTreeMap::new();
    let mut count = 0_u64;
    loop {
        let told = tokio::select! {
            held = reviews.next() => {
                count += 1;
                let told = asked(count, &held.input);
                let (answer, answered) = oneshot::channel();
                waiting.insert(count, answer);
                drop(tokio::spawn(held_until_answered_or_ended(count, held, answered, ended.clone())));
                told
            }
            Some(review) = ends.recv() => {
                waiting.remove(&review);
                json!({"review": review, "ended": true})
            }
            line = lines.next_line() => {
                let Ok(Some(line)) = line else { return };
                let answer = serde_json::from_str::<Value>(&line).ok().as_ref().and_then(verdict);
                let Some((review, answer)) = answer else {
                    panic!("the test that plays the reviewer sent a line that is no verdict");
                };
                if let Some(waits) = waiting.remove(&review) {
                    let _ = waits.send(answer);
                }
                continue;
            }
        };
        let mut line = told.to_string();
        line.push('\n');
        if write.write_all(line.as_bytes()).await.is_err() {
            return;
        }
    }
}
