use std::collections::{BTreeSet, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use protocol::connection::LostChange;
use protocol::id::Id;
use protocol::ports::ConnectionPort;
use tokio::sync::{Notify, mpsc, oneshot};

use crate::state::{AbandonedChange, Key};
use crate::sync::{DriveSync, Message, Owner, now_ns};

pub struct FinalUploadRequest {
    pub session_close: bool,
    pub drives: Vec<Id>,
    pub end: Duration,
    pub mode: FinalMode,
}

pub enum FinalMode {
    Abandon {
        request_message_id: Id,
        connection: Arc<dyn ConnectionPort>,
    },
    Keep,
}

pub struct FinalUpload {
    id: u64,
    mailbox: mpsc::UnboundedSender<Message>,
    flushing: Flushing,
    lost_changes: oneshot::Receiver<Vec<LostChange>>,
}

pub struct FinalKeeper {
    id: u64,
    mailbox: mpsc::UnboundedSender<Message>,
    flushing: Flushing,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum FinalEnd {
    Keep,
    Release,
}

pub(crate) type Flush = Pin<Box<dyn Future<Output = ()> + Send>>;

#[derive(Clone, Default)]
struct Flushing {
    ends: Arc<std::sync::Mutex<Option<Vec<FinalEnd>>>>,
    ended: Arc<Notify>,
}

impl Flushing {
    fn ends(&self) -> std::sync::MutexGuard<'_, Option<Vec<FinalEnd>>> {
        self.ends
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl FinalKeeper {
    pub fn keep_now(&self) {
        self.end(FinalEnd::Keep);
    }

    pub fn release(&self) {
        self.end(FinalEnd::Release);
    }

    fn end(&self, end: FinalEnd) {
        let mut ends = self.flushing.ends();
        match ends.as_mut() {
            Some(held) => {
                held.push(end);
                self.flushing.ended.notify_one();
            }
            None => {
                let _ = self.mailbox.send(match end {
                    FinalEnd::Keep => Message::FinalKeep(self.id),
                    FinalEnd::Release => Message::FinalRelease(self.id),
                });
            }
        }
    }
}

impl FinalUpload {
    pub fn keep_now(&self) {
        self.keeper().keep_now();
    }

    pub fn keeper(&self) -> FinalKeeper {
        FinalKeeper {
            id: self.id,
            mailbox: self.mailbox.clone(),
            flushing: self.flushing.clone(),
        }
    }

    pub async fn ended(&mut self) -> Vec<LostChange> {
        (&mut self.lost_changes).await.unwrap_or_default()
    }
}

impl DriveSync {
    pub fn final_upload(&self, request: FinalUploadRequest) -> FinalUpload {
        let drives = request
            .drives
            .iter()
            .map(|drive| drive.as_str().to_owned())
            .collect();
        let flush = self.flush(Some(drives), request.end);
        self.final_upload_after(request, flush)
    }

    pub(crate) fn final_upload_after(
        &self,
        request: FinalUploadRequest,
        flush: Option<Flush>,
    ) -> FinalUpload {
        let id = self.final_ids.fetch_add(1, Ordering::Relaxed);
        let (reply, lost_changes) = oneshot::channel();
        let flushing = Flushing::default();
        match flush {
            None => self.send(Message::FinalUpload {
                id,
                request,
                ends: Vec::new(),
                reply,
            }),
            Some(flush) => {
                *flushing.ends() = Some(Vec::new());
                let (mailbox, flushing) = (self.mailbox.clone(), flushing.clone());
                tokio::spawn(async move {
                    tokio::select! {
                        () = flush => {}
                        () = flushing.ended.notified() => {}
                    }
                    let mut ends = flushing.ends();
                    let _ = mailbox.send(Message::FinalUpload {
                        id,
                        request,
                        ends: ends.take().unwrap_or_default(),
                        reply,
                    });
                });
            }
        }
        FinalUpload {
            id,
            mailbox: self.mailbox.clone(),
            flushing,
            lost_changes,
        }
    }
}

pub(crate) const ABANDONED_RETRY: Duration = Duration::from_secs(1);

pub(crate) struct Final {
    session_close: bool,
    drives: BTreeSet<String>,
    covered: HashSet<Key>,
    end: Duration,
    mode: FinalMode,
    refused: Vec<Key>,
    marking: bool,
    reply: oneshot::Sender<Vec<LostChange>>,
}

impl Owner {
    pub(crate) async fn final_upload(
        &mut self,
        id: u64,
        request: FinalUploadRequest,
        ends: Vec<FinalEnd>,
        reply: oneshot::Sender<Vec<LostChange>>,
    ) {
        let drives: BTreeSet<String> = request
            .drives
            .iter()
            .map(|drive| drive.as_str().to_owned())
            .collect();
        let covered: HashSet<Key> = self
            .state
            .tables()
            .pending_changes
            .keys()
            .filter(|(drive, _)| drives.contains(drive))
            .cloned()
            .collect();
        self.retry_faults(Some(&covered)).await;
        let mut keys: Vec<&Key> = covered.iter().collect();
        keys.sort();
        for key in keys {
            self.start_upload(key, None);
        }
        self.startup_due.extend(covered.iter().cloned());
        self.final_uploads.insert(
            id,
            Final {
                session_close: request.session_close,
                drives,
                covered,
                end: request.end,
                mode: request.mode,
                refused: Vec::new(),
                marking: false,
                reply,
            },
        );
        state::seams::count("drive.final_upload");
        if request.session_close {
            self.release_sync_waits(&request.drives).await;
        }
        self.changes_ready().await;
        for end in ends {
            match end {
                FinalEnd::Keep => self.final_keep(id).await,
                FinalEnd::Release => self.final_release(id),
            }
        }
    }

    pub(crate) fn closing_drives(&self) -> Vec<Id> {
        self.final_uploads
            .values()
            .filter(|upload| upload.session_close)
            .flat_map(|upload| &upload.drives)
            .filter_map(|drive| Id::new(drive).ok())
            .collect()
    }

    pub(crate) async fn final_keep(&mut self, id: u64) {
        if let Some(upload) = self.final_uploads.get_mut(&id) {
            upload.mode = FinalMode::Keep;
            if upload.marking {
                for drive in &upload.drives {
                    self.closed.remove(drive);
                }
            }
            self.end_final(id).await;
        }
    }

    pub(crate) fn final_release(&mut self, id: u64) {
        if let Some(upload) = self.final_uploads.remove(&id) {
            let _ = upload.reply.send(Vec::new());
        }
    }

    pub(crate) async fn final_uploads_progress(&mut self) {
        let now = self.clock.now();
        let pending = &self.state.tables().pending_changes;
        let ended: Vec<u64> = self
            .final_uploads
            .iter()
            .filter(|(_, upload)| {
                now >= upload.end
                    || !upload.marking
                        && upload.covered.iter().all(|key| {
                            pending
                                .get(key)
                                .is_none_or(|change| change.fault_code.is_some())
                        })
            })
            .map(|(id, _)| *id)
            .collect();
        for id in ended {
            self.end_final(id).await;
        }
    }

    pub(crate) fn final_wake(&self) -> Option<Duration> {
        self.final_uploads.values().map(|upload| upload.end).min()
    }

    async fn end_final(&mut self, id: u64) {
        let Some(mut upload) = self.final_uploads.remove(&id) else {
            return;
        };
        let uploading: Vec<Key> = self
            .uploads
            .running
            .keys()
            .filter(|(drive, _)| upload.drives.contains(drive))
            .cloned()
            .collect();
        for key in &uploading {
            self.cancel_upload(key);
        }
        for drive in &upload.drives {
            if let Some(flight) = self.flights.remove(drive) {
                flight.task.abort();
                match &flight.answer {
                    Some(answer) => {
                        self.apply_results(drive, &flight, answer, None).await;
                        self.commit_cancelled(drive, &[]);
                        self.send_reports();
                    }
                    None => self.commit_cancelled(drive, &flight.changes),
                }
            }
        }
        self.recorded_during_flight
            .retain(|(drive, _), _| !upload.drives.contains(drive));
        let abandoning = match &upload.mode {
            FinalMode::Keep => None,
            FinalMode::Abandon {
                request_message_id,
                connection,
            } => Some((request_message_id.clone(), connection.clone())),
        };
        let lost_changes = match abandoning {
            None => Vec::new(),
            Some((request_message_id, connection)) => {
                let abandoned = self
                    .abandon(&mut upload, &request_message_id, connection.as_ref())
                    .await;
                let Some(lost_changes) = abandoned else {
                    upload.marking = true;
                    upload.end = self.clock.now() + ABANDONED_RETRY;
                    self.final_uploads.insert(id, upload);
                    return;
                };
                lost_changes
            }
        };
        let _ = upload.reply.send(lost_changes);
        self.sync_points_progress().await;
    }

    fn refuse_held_writes(&self, drives: &BTreeSet<String>) -> Vec<Key> {
        #[cfg(target_os = "macos")]
        if let crate::mount::Mounting::Nfs(server) = &self.mounting {
            return server
                .refuse_unanswered(self.session_id.as_str(), drives)
                .into_iter()
                .filter_map(|(drive, file_id)| {
                    let path = self
                        .inodes
                        .get(&(drive.clone(), i64::try_from(file_id).ok()?))?
                        .clone();
                    Some((drive, path))
                })
                .collect();
        }
        let _ = drives;
        Vec::new()
    }

    pub(crate) fn is_abandoned(&self, drive: &str) -> bool {
        self.state
            .tables()
            .abandoned_changes
            .values()
            .any(|mark| mark.covers && mark.entry.drive_id.as_str() == drive)
    }

    pub(crate) fn held_back(&self, drive: &str) -> bool {
        self.closed.contains(drive) || self.is_abandoned(drive)
    }

    async fn abandon(
        &mut self,
        upload: &mut Final,
        request_message_id: &Id,
        connection: &dyn ConnectionPort,
    ) -> Option<Vec<LostChange>> {
        self.closed.extend(upload.drives.iter().cloned());
        let refused = self.refuse_held_writes(&upload.drives);
        upload.refused.extend(refused);
        let abandoned = self
            .state
            .tables()
            .pending_changes
            .keys()
            .filter(|(drive, _)| upload.drives.contains(drive))
            .cloned();
        let entries = crate::lost_changes::entries(
            request_message_id,
            abandoned.chain(upload.refused.iter().cloned()),
        );
        if entries.is_empty() {
            return Some(Vec::new());
        }
        let before = self.state.tables().clone();
        let mut after = before.clone();
        for entry in &entries {
            let mark = AbandonedChange {
                entry: entry.clone(),
                covers: true,
                report: true,
            };
            after.abandoned_changes.insert(mark.key(), mark);
        }
        state::seams::barrier("drive.abandon_marking").await;
        if self
            .write(crate::state::diff(&before, &after))
            .await
            .is_err()
        {
            return None;
        }
        state::seams::barrier("drive.abandon_marked").await;
        let (kept, written) = oneshot::channel();
        connection.keep_lost_changes(
            entries.clone(),
            Box::new(move |saved| {
                let _ = kept.send(saved);
            }),
        );
        if written.await.unwrap_or(false) {
            self.reported.extend(entries.iter().map(loss_key));
        }
        self.settle_abandoned().await;
        Some(entries)
    }

    pub(crate) async fn settle_abandoned(&mut self) {
        let recorded = self.record_reported().await;
        let dropped = self.drop_covered().await;
        self.abandoned_retry = (!(recorded && dropped)).then(|| self.clock.now() + ABANDONED_RETRY);
    }

    async fn record_reported(&mut self) -> bool {
        if self.reported.is_empty() {
            return true;
        }
        let before = self.state.tables().clone();
        let mut after = before.clone();
        after.abandoned_changes.retain(|key, mark| {
            if self.reported.contains(key) {
                mark.report = false;
            }
            mark.covers || mark.report
        });
        if after != before
            && self
                .write(crate::state::diff(&before, &after))
                .await
                .is_err()
        {
            return false;
        }
        self.reported.clear();
        true
    }

    async fn drop_covered(&mut self) -> bool {
        let drives: BTreeSet<String> = self
            .state
            .tables()
            .abandoned_changes
            .values()
            .filter(|mark| mark.covers)
            .map(|mark| mark.entry.drive_id.as_str().to_owned())
            .collect();
        if drives.is_empty() {
            return true;
        }
        let drives = &drives;
        let before = self.state.tables().clone();
        let mut after = before.clone();
        let abandoned: Vec<Key> = before
            .pending_changes
            .keys()
            .filter(|(drive, _)| drives.contains(drive))
            .cloned()
            .collect();
        for key in &abandoned {
            after.pending_changes.remove(key);
        }
        after
            .inflight_commits
            .retain(|(drive, _), _| !drives.contains(drive));
        for drive in drives {
            let paths: Vec<String> = abandoned
                .iter()
                .filter(|(each, _)| each == drive)
                .map(|(_, path)| path.clone())
                .collect();
            if !paths.is_empty() {
                let restored = crate::catchup::restore(&after, drive, &paths, now_ns());
                after.apply(restored);
            }
        }
        after.abandoned_changes.retain(|_, mark| {
            mark.covers = false;
            mark.report
        });
        let mut removed = Vec::new();
        for drive in drives {
            for file_id in crate::commit::removed_content(drive, &before, &after) {
                removed.push((drive.clone(), file_id));
            }
        }
        if self
            .write(crate::state::diff(&before, &after))
            .await
            .is_err()
        {
            return false;
        }
        for (drive, file_id) in removed {
            self.remove_content(&drive, file_id);
        }
        for (drive, path) in &abandoned {
            if let Some(mounted) = self.mounted.get(drive)
                && let Some(row) = self.state.tables().files.get(&Owner::key(drive, path))
            {
                mounted.invalidate(row.file_id as u64);
            }
            self.uploads.last_write.remove(&Owner::key(drive, path));
        }
        self.forget_settled();
        true
    }

    pub(crate) async fn losses_acknowledged(&mut self, acked: Vec<LostChange>) {
        self.reported.extend(acked.iter().map(loss_key));
        self.settle_abandoned().await;
    }
}

fn loss_key(loss: &LostChange) -> Key {
    (
        loss.request_message_id.as_str().to_owned(),
        loss.drive_id.as_str().to_owned(),
    )
}
