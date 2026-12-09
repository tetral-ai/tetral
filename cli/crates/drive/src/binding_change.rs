use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use protocol::connection::LostChange;
use protocol::id::Id;
use protocol::ports::ConnectionPort;
use tokio::sync::oneshot;

use crate::final_upload::{FinalMode, FinalUploadRequest};
use crate::mount::{Bound, Failure};
use crate::state::Write;
use crate::sync::{DriveSync, Message, Owner};

pub const FINAL_UPLOAD_WAIT: Duration = Duration::from_secs(30);

pub struct BindingChange {
    pub old: Vec<Bound>,
    pub new: Vec<Bound>,
    pub request_message_id: Id,
    pub connection: Arc<dyn ConnectionPort>,
}

#[derive(Debug, Default)]
pub struct Applied {
    pub failures: Vec<Failure>,
    pub lost_changes: Vec<LostChange>,
}

impl DriveSync {
    pub async fn change_binding(
        &self,
        change: BindingChange,
        stop: impl Future<Output = ()>,
    ) -> Option<Applied> {
        let old: BTreeMap<&str, &Bound> = change
            .old
            .iter()
            .map(|bound| (bound.drive_id.as_str(), bound))
            .collect();
        let new: BTreeMap<&str, &Bound> = change
            .new
            .iter()
            .map(|bound| (bound.drive_id.as_str(), bound))
            .collect();
        let removed: BTreeSet<&str> = old
            .keys()
            .filter(|drive| !new.contains_key(*drive))
            .copied()
            .collect();
        let changed: BTreeSet<&str> = old
            .iter()
            .filter(|(drive, bound)| {
                new.get(*drive)
                    .is_some_and(|now| now.read_only != bound.read_only)
            })
            .map(|(drive, _)| *drive)
            .collect();

        let mut lost_changes = Vec::new();
        let ending: Vec<Id> = removed
            .union(&changed)
            .filter_map(|drive| Id::new(*drive).ok())
            .collect();
        if !ending.is_empty() {
            let mut upload = self.final_upload(FinalUploadRequest {
                session_close: false,
                drives: ending,
                end: self.clock.now() + FINAL_UPLOAD_WAIT,
                mode: FinalMode::Abandon {
                    request_message_id: change.request_message_id.clone(),
                    connection: change.connection.clone(),
                },
            });
            let ended = tokio::select! {
                lost = upload.ended() => Some(lost),
                () = stop => None,
            };
            match ended {
                Some(lost) => lost_changes = lost,
                None => {
                    upload.keep_now();
                    upload.ended().await;
                    return None;
                }
            }
        }
        for drive in &removed {
            self.remove_drive(drive).await;
        }
        for drive in &changed {
            self.send(Message::Detach((*drive).to_owned()));
        }
        let failures = self.mount_drives(change.new).await;
        Some(Applied {
            failures,
            lost_changes,
        })
    }

    async fn remove_drive(&self, drive: &str) {
        let (reply, removed) = oneshot::channel();
        self.send(Message::RemoveDrive {
            drive: drive.to_owned(),
            reply,
        });
        let _ = removed.await;
    }
}

impl Owner {
    pub(crate) async fn remove_drive(&mut self, drive: &str) {
        self.detach(drive);
        let tables = self.state.tables();
        let of_drive = |key: &&crate::state::Key| key.0 == drive;
        let write = Write {
            files_removed: tables.files.keys().filter(of_drive).cloned().collect(),
            pending_removed: tables
                .pending_changes
                .keys()
                .filter(of_drive)
                .cloned()
                .collect(),
            cursor_removed: vec![drive.to_owned()],
            inflight_removed_drives: vec![drive.to_owned()],
            mount_errors_removed: vec![drive.to_owned()],
            listing_removed_drives: vec![drive.to_owned()],
            abandoned_removed: tables
                .abandoned_changes
                .iter()
                .filter(|(_, mark)| {
                    mark.covers && !mark.report && mark.entry.drive_id.as_str() == drive
                })
                .map(|(key, _)| key.clone())
                .collect(),
            abandoned: tables
                .abandoned_changes
                .values()
                .filter(|mark| mark.covers && mark.report && mark.entry.drive_id.as_str() == drive)
                .map(|mark| crate::state::AbandonedChange {
                    covers: false,
                    ..mark.clone()
                })
                .collect(),
            ..Write::default()
        };
        if self.write(write).await.is_err() {
            return;
        }
        for folder in ["content", "metadata"] {
            let _ = std::fs::remove_dir_all(self.session_dir.join(folder).join(drive));
        }
        self.unmounted.remove(drive);
        self.closed.remove(drive);
        self.inodes.retain(|(each, _), _| each != drive);
        self.uploads.last_write.retain(|(each, _)| each != drive);
        self.content_syncs.forget_drive(drive);
        self.forget_settled();
    }
}
