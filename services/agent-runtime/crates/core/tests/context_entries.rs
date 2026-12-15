use tetral_runtime_core::context::{ContextEntry, EntryKind, UserSource};
use tetral_runtime_core::ids::ContextSequence;

#[test]
fn only_a_user_entry_from_the_user_speaks_with_the_developers_authority() {
    let kinds = [
        EntryKind::User,
        EntryKind::Assistant,
        EntryKind::Notification,
        EntryKind::Compaction,
    ];
    let sources = [
        None,
        Some(UserSource::User),
        Some(UserSource::AgentMessage),
        Some(UserSource::ToolConfirmation),
        Some(UserSource::ApprovalReview),
    ];
    let mut with_authority = Vec::new();
    for kind in kinds {
        for source in sources {
            let entry = ContextEntry {
                sequence: ContextSequence(1),
                kind,
                source,
                input: None,
                notice: None,
                request: None,
                parts: Vec::new(),
            };
            if entry.has_developer_authority() {
                with_authority.push((kind, source));
            }
        }
    }

    assert_eq!(with_authority, [(EntryKind::User, Some(UserSource::User))]);
}
