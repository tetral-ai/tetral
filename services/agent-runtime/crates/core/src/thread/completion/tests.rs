use super::*;
use crate::context::UserSource;
use crate::ids::ContextSequence;

fn entry(sequence: i64, kind: EntryKind, parts: Vec<ContextPart>) -> ContextEntry {
    ContextEntry {
        sequence: ContextSequence(sequence),
        kind,
        source: (kind == EntryKind::User).then_some(UserSource::AgentMessage),
        input: None,
        notice: None,
        request: None,
        parts,
    }
}

#[test]
fn a_childs_completion_mail_carries_its_last_answer_or_only_that_its_run_failed() {
    let sender = TaskName("digger".to_owned());
    let history = [
        entry(1, EntryKind::User, vec![ContextPart::Text("Dig.".into())]),
        entry(
            2,
            EntryKind::Assistant,
            vec![ContextPart::Text("An earlier answer.".into())],
        ),
        entry(
            3,
            EntryKind::User,
            vec![ContextPart::Text("Deeper.".into())],
        ),
        entry(
            4,
            EntryKind::Assistant,
            vec![
                ContextPart::Reasoning {
                    text: "thinking".into(),
                    provider_metadata: None,
                },
                ContextPart::Text("Found ".into()),
                ContextPart::Text("water.".into()),
            ],
        ),
    ];
    let answered = completion_mail(&sender, RunEnding::Answered, history.iter());
    let failed = completion_mail(&sender, RunEnding::Failed, history.iter());
    let silent = completion_mail(&sender, RunEnding::Answered, history[..1].iter());
    assert_eq!(
        (
            answered.as_str(),
            failed.as_str(),
            silent.as_str(),
            tells_a_failed_run(&failed, &sender),
            tells_a_failed_run(&answered, &sender),
            tells_a_failed_run(&failed, &TaskName("other".to_owned())),
        ),
        (
            "Message Type: FINAL_ANSWER\nTask name: main\nSender: digger\nPayload:\nFound water.",
            "Message Type: FINAL_ANSWER\nTask name: main\nSender: digger\nPayload:\nSub-agent digger failed: its model request failed, and its task is not done.",
            "Message Type: FINAL_ANSWER\nTask name: main\nSender: digger\nPayload:\n",
            true,
            false,
            false,
        )
    );
}
