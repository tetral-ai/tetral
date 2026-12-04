use crate::context::{ContextEntry, ContextPart, EntryKind};
use crate::ids::TaskName;
use crate::tools::sub_agents::failed_run;

const TO_THE_MAIN_THREAD: &str = "main";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunEnding {
    Answered,
    Failed,
}

fn mail(sender: &TaskName, payload: &str) -> String {
    format!(
        "Message Type: FINAL_ANSWER\nTask name: {TO_THE_MAIN_THREAD}\nSender: {}\nPayload:\n{payload}",
        sender.0
    )
}

pub fn completion_mail<'a>(
    sender: &TaskName,
    ending: RunEnding,
    history: impl DoubleEndedIterator<Item = &'a ContextEntry>,
) -> String {
    match ending {
        RunEnding::Failed => mail(sender, &failed_run(sender)),
        RunEnding::Answered => {
            let mut history = history;
            let answer: String = history
                .rfind(|entry| entry.kind == EntryKind::Assistant)
                .map(|entry| {
                    entry
                        .parts
                        .iter()
                        .filter_map(|part| match part {
                            ContextPart::Text(text) => Some(&**text),
                            _ => None,
                        })
                        .collect()
                })
                .unwrap_or_default();
            mail(sender, &answer)
        }
    }
}

pub fn tells_a_failed_run(mail_text: &str, sender: &TaskName) -> bool {
    mail_text == mail(sender, &failed_run(sender))
}

#[cfg(test)]
mod tests;
