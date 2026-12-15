use std::path::PathBuf;

use protocol::connection::LostChange;
use protocol::id::Id;
use state::paths::StateRoot;

pub const FILE: &str = "lost-changes.json";

const READ_MAX_BYTES: usize = 64 << 20;

pub(crate) struct KeptLostChanges {
    path: PathBuf,
    entries: Vec<LostChange>,
}

impl KeptLostChanges {
    pub(crate) fn load(root: &StateRoot) -> KeptLostChanges {
        let path = root.join(FILE);
        let entries = match state::files::read_bounded(&path, READ_MAX_BYTES) {
            Ok(None) => Vec::new(),
            Ok(Some(bytes)) => serde_json::from_slice(&bytes).unwrap_or_else(|error| {
                let place = match error.classify() {
                    serde_json::error::Category::Data => {
                        "the file's JSON is not an array of lost-change entries".to_owned()
                    }
                    _ => format!(
                        "the file is not JSON: line {}, column {}",
                        error.line(),
                        error.column()
                    ),
                };
                unreadable(0, &place);
                Vec::new()
            }),
            Err(failure) => {
                unreadable(
                    failure.source.raw_os_error().unwrap_or(0),
                    &failure.to_string(),
                );
                Vec::new()
            }
        };
        KeptLostChanges { path, entries }
    }

    pub(crate) fn entries(&self) -> &[LostChange] {
        &self.entries
    }

    pub(crate) fn keep(&mut self, entries: Vec<LostChange>) -> bool {
        for entry in entries {
            if !self.entries.iter().any(|kept| same_loss(kept, &entry)) {
                self.entries.push(entry);
            }
        }
        self.store()
    }

    pub(crate) fn report_acked(&mut self, request_message_id: &Id) -> Vec<LostChange> {
        let (acked, kept) = std::mem::take(&mut self.entries)
            .into_iter()
            .partition(|entry| entry.request_message_id == *request_message_id);
        self.entries = kept;
        if !acked.is_empty() {
            self.store();
        }
        acked
    }

    pub(crate) fn ready_acked(&mut self, listed: &[LostChange]) {
        if listed.is_empty() {
            return;
        }
        for entry in listed {
            if let Some(index) = self.entries.iter().position(|kept| kept == entry) {
                self.entries.remove(index);
            }
        }
        self.store();
    }

    fn store(&self) -> bool {
        let bytes = serde_json::to_vec(&self.entries).expect("entries serialize");
        let stored = state::files::replace(&self.path, &bytes);
        if let Err(failure) = &stored {
            observe::error!(
                "lost_changes.not_saved",
                error.os_code = failure.source.raw_os_error().unwrap_or(0),
                error.code = observe::Code("lost_changes_not_saved"),
                error.message = observe::Cause::system(&failure.to_string())
            );
        }
        stored.is_ok()
    }
}

fn same_loss(one: &LostChange, other: &LostChange) -> bool {
    one.request_message_id == other.request_message_id && one.drive_id == other.drive_id
}

pub(crate) async fn unreported_losses(root: &StateRoot) -> Vec<(PathBuf, Vec<LostChange>)> {
    let Ok(sessions) = std::fs::read_dir(root.join(state::paths::SESSIONS)) else {
        return Vec::new();
    };
    let mut losses = Vec::new();
    for session in sessions.filter_map(Result::ok) {
        let path = session.path().join(drive::state::FILE_NAME);
        if !path.is_file() {
            continue;
        }
        if let Ok(entries) = drive::state::unreported_losses(&path).await
            && !entries.is_empty()
        {
            losses.push((path, entries));
        }
    }
    losses
}

fn unreadable(os_code: i32, cause: &str) {
    observe::error!(
        "lost_changes.unreadable",
        error.os_code = os_code,
        error.code = observe::Code("lost_changes_unreadable"),
        error.message = observe::Cause::system(cause)
    );
}
