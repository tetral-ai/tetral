use std::collections::HashMap;
use std::sync::Arc;

use drive::binding_change::{Applied, BindingChange};
use drive::cache::ContentCache;
use drive::mount::{Bound, Failure, Mounting, Registry};
use drive::state::{FILE_NAME, SyncState};
use drive::transfer::Binding as DriveBinding;
use drive::{DriveSync, DriveTransfer, SyncConfig};
use observe::{Identity, TraceContext};
use protocol::connection::{
    DriveAccess, DriveBinding as BoundDrive, DriveExclude, SessionOutcome, SessionStatus,
};
use protocol::field::List;
use protocol::id::Id;
use protocol::local::SessionState;
use protocol::ports::{Drives, Submission, TaskOwnership};
use protocol::tool::DriveMountFailure;
use tokio::sync::{oneshot, watch};

use crate::owner::{SessionMessage, SessionOwner, TaskStarter};
use crate::record::Binding;

pub struct DriveContext {
    pub transfer: Arc<dyn DriveTransfer>,
    pub cache: ContentCache,
    pub mounting: Mounting,
    pub registry: Arc<dyn Registry>,
    pub clock: state::clock::Clock,
}

impl std::fmt::Debug for DriveContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DriveContext")
            .field("mounting", &self.mounting)
            .finish_non_exhaustive()
    }
}

pub type DriveContexts = watch::Receiver<Option<Arc<DriveContext>>>;

#[cfg(test)]
pub(crate) fn no_drives() -> DriveContexts {
    let (sender, contexts) = watch::channel(None);
    std::mem::forget(sender);
    contexts
}

#[derive(Default)]
pub(crate) enum DriveSyncSlot {
    #[default]
    Closed,
    Opening(Vec<u64>),
    Open(DriveSync),
}

pub(crate) fn bound(binding: &Binding) -> Vec<Bound> {
    bound_of(&binding.drives, &binding.drive_exclude)
}

fn bound_of(drives: &[BoundDrive], drive_exclude: &[DriveExclude]) -> Vec<Bound> {
    drives
        .iter()
        .map(|drive| Bound {
            drive_id: drive.drive_id.clone(),
            read_only: drive.access == DriveAccess::ReadOnly,
            exclude: drive_exclude
                .iter()
                .filter(|exclude| exclude.drive_id.as_str() == drive.drive_id.as_str())
                .flat_map(|exclude| exclude.paths.iter().map(|path| path.as_str().to_owned()))
                .collect(),
        })
        .collect()
}

pub(crate) fn failures(failures: Vec<Failure>) -> Vec<DriveMountFailure> {
    failures
        .into_iter()
        .filter_map(|failure| {
            Some(DriveMountFailure {
                drive_id: Id::new(failure.drive_id).ok()?,
                error: protocol::field::NonEmptyString::new(failure.error).ok()?,
            })
        })
        .collect()
}

impl<S: TaskStarter> SessionOwner<S> {
    pub(crate) fn mount_drives(&mut self, operation: u64) {
        let Some(binding) = self.current_binding().filter(|b| b.operation == operation) else {
            return;
        };
        if binding.drives.is_empty() {
            return self.request_probe(operation);
        }
        match &mut self.drive_sync {
            DriveSyncSlot::Open(sync) => {
                let sync = sync.clone();
                self.spawn_mounts(operation, sync);
            }
            DriveSyncSlot::Opening(waiting) => waiting.push(operation),
            DriveSyncSlot::Closed => {
                self.drive_sync = DriveSyncSlot::Opening(vec![operation]);
                self.open_drive_sync();
            }
        }
    }

    pub(crate) fn drives(&mut self, drives: Drives) {
        let Some(preparation) = &self.preparation else {
            return;
        };
        let trace = drives.traceparent.as_deref().and_then(TraceContext::parse);
        let session_id = preparation.session_id.to_id();
        let _span = observe::correlation_span(
            &[
                (Identity::Session, session_id.as_str()),
                (Identity::Binding, drives.binding_id.as_str()),
                (Identity::Connection, drives.connection_id.as_str()),
                (Identity::Message, drives.message_id.as_str()),
            ],
            trace.as_ref(),
        )
        .entered();
        let Some(binding) = self.current_binding().filter(|binding| {
            binding.binding_id == drives.binding_id && binding.connection_id == drives.connection_id
        }) else {
            return;
        };
        match binding.state {
            SessionState::Closing => observe::info!("drives.ignored_closing"),
            SessionState::Failed => observe::info!("drives.ignored_failed"),
            SessionState::Prepared if binding.applying.is_none() && !binding.tasks.has_staged() => {
                self.apply_drives(drives);
            }
            _ => binding.tasks.stage_drives(drives),
        }
    }

    pub(crate) fn apply_drives(&mut self, drives: Drives) {
        let Some(connection) = self
            .preparation
            .as_ref()
            .map(|preparation| preparation.connection.clone())
        else {
            return;
        };
        let Some(binding) = self.current_binding() else {
            return;
        };
        let (stop, stopped) = oneshot::channel();
        binding.applying = Some(stop);
        let change = BindingChange {
            old: bound(binding),
            new: bound_of(&drives.drives, &binding.drive_exclude),
            request_message_id: drives.message_id.clone(),
            connection,
        };
        let waiting = PendingChange {
            drives,
            change,
            stopped,
        };
        match &mut self.drive_sync {
            DriveSyncSlot::Open(sync) => {
                let sync = sync.clone();
                self.spawn_change(sync, waiting);
            }
            DriveSyncSlot::Closed if waiting.change.new.is_empty() => {
                let _ = self.mailbox.send(SessionMessage::DrivesApplied {
                    drives: Box::new(waiting.drives),
                    applied: Some(Applied::default()),
                });
            }
            DriveSyncSlot::Opening(_) => self.drives_waiting = Some(waiting),
            DriveSyncSlot::Closed => {
                self.drives_waiting = Some(waiting);
                self.drive_sync = DriveSyncSlot::Opening(Vec::new());
                self.open_drive_sync();
            }
        }
    }

    fn spawn_change(&self, sync: DriveSync, waiting: PendingChange) {
        let mailbox = self.mailbox.clone();
        let PendingChange {
            drives,
            change,
            stopped,
        } = waiting;
        tokio::spawn(async move {
            let stop = async move {
                let _ = stopped.await;
            };
            let applied = sync.change_binding(change, stop).await;
            let _ = mailbox.send(SessionMessage::DrivesApplied {
                drives: Box::new(drives),
                applied,
            });
        });
    }

    pub(crate) fn drives_applied(&mut self, drives: Drives, applied: Option<Applied>) {
        let Some(record) = self.record.as_mut() else {
            return;
        };
        for binding in [&mut record.current, &mut record.unavailable]
            .into_iter()
            .flatten()
            .filter(|binding| {
                binding.binding_id == drives.binding_id
                    && binding.connection_id == drives.connection_id
            })
        {
            binding.applying = None;
            if applied.is_some() {
                binding.drives = drives.drives.clone();
            }
        }
        let Some(applied) = applied else {
            return;
        };
        if let Some(preparation) = &self.preparation {
            let report = applied_report(preparation.session_id.to_id(), &drives, &applied);
            preparation.reports.submit(report);
            state::seams::count("drives.applied");
        }
        self.mount_failures_reported(&applied.failures);
        self.start_staged();
    }

    fn open_drive_sync(&self) {
        let Some(preparation) = &self.preparation else {
            return;
        };
        let mut contexts = preparation.shared.drives.clone();
        let session_id = preparation.session_id.clone();
        let root = preparation.shared.paths.canonical.clone();
        let directory = state::paths::session_directory(&root, session_id.as_str());
        let tasks: Arc<dyn TaskOwnership> = crate::owner::task_ownership(self.mailbox.clone());
        let reports = preparation.reports.clone();
        let mailbox = self.mailbox.clone();
        tokio::spawn(async move {
            state::seams::count("drive_sync.opening");
            let context = loop {
                if let Some(context) = contexts.borrow().clone() {
                    break context;
                }
                if contexts.changed().await.is_err() {
                    let ended = Err("sync state: the App Server is stopping".to_owned());
                    let _ = mailbox.send(SessionMessage::DriveSyncOpened(ended));
                    return;
                }
            };
            let path = directory.join(FILE_NAME);
            let state = if path.exists() {
                SyncState::open(&path)
                    .await
                    .map_err(|error| error.to_string())
            } else {
                match state::files::create_private_dirs(&directory) {
                    Ok(()) => SyncState::create(&path)
                        .await
                        .map_err(|error| error.to_string()),
                    Err(error) => Err(format!("sync state: {}", error.source)),
                }
            };
            let opened = state.map(|state| {
                let sync = DriveSync::spawn(SyncConfig {
                    commit_batch_size: drive::commit::MAX_CHANGES,
                    session_id: session_id.clone(),
                    root,
                    state,
                    transfer: context.transfer.clone(),
                    cache: context.cache.clone(),
                    tasks,
                    mounting: context.mounting.clone(),
                    registry: context.registry.clone(),
                    clock: context.clock.clone(),
                    reports,
                });
                context.registry.add(session_id, sync.clone());
                sync
            });
            let _ = mailbox.send(SessionMessage::DriveSyncOpened(opened));
        });
    }

    pub(crate) fn drive_sync_opened(&mut self, opened: Result<DriveSync, String>) {
        let waiting = match std::mem::take(&mut self.drive_sync) {
            DriveSyncSlot::Opening(waiting) => waiting,
            other => {
                self.drive_sync = other;
                return;
            }
        };
        match opened {
            Ok(sync) => {
                self.drive_sync = DriveSyncSlot::Open(sync.clone());
                if let Some(waiting) = self.drives_waiting.take() {
                    self.spawn_change(sync.clone(), waiting);
                }
                if let Some(binding) = self.current_binding()
                    && binding.state == protocol::local::SessionState::Prepared
                {
                    sync.binding_current(DriveBinding {
                        connection_id: binding.connection_id.clone(),
                        binding_id: binding.binding_id.clone(),
                    });
                }
                for operation in waiting {
                    if self.is_preparing(operation) {
                        self.spawn_mounts(operation, sync.clone());
                    }
                }
            }
            Err(error) => {
                if let Some(waiting) = self.drives_waiting.take() {
                    let all: Vec<Failure> = waiting
                        .change
                        .new
                        .iter()
                        .map(|bound| Failure {
                            drive_id: bound.drive_id.as_str().to_owned(),
                            error: error.clone(),
                        })
                        .collect();
                    let failures = new_open_failures(&mut self.open_failures, all);
                    let _ = self.mailbox.send(SessionMessage::DrivesApplied {
                        drives: Box::new(waiting.drives),
                        applied: Some(Applied {
                            failures,
                            lost_changes: Vec::new(),
                        }),
                    });
                }
                for operation in waiting {
                    let Some(binding) = self
                        .current_binding()
                        .filter(|binding| binding.operation == operation)
                    else {
                        continue;
                    };
                    let all: Vec<Failure> = binding
                        .drives
                        .iter()
                        .map(|drive| Failure {
                            drive_id: drive.drive_id.as_str().to_owned(),
                            error: error.clone(),
                        })
                        .collect();
                    let new = new_open_failures(&mut self.open_failures, all);
                    self.mounts_done(operation, new);
                }
            }
        }
    }

    fn spawn_mounts(&mut self, operation: u64, sync: DriveSync) {
        let Some(binding) = self
            .record
            .as_ref()
            .and_then(|record| record.current.as_ref())
            .filter(|binding| binding.operation == operation)
        else {
            return;
        };
        let bound = bound(binding);
        self.mounting.insert(operation);
        let mailbox = self.mailbox.clone();
        tokio::spawn(async move {
            let failures = sync.mount_drives(bound).await;
            let _ = mailbox.send(SessionMessage::MountsDone {
                operation,
                failures,
            });
        });
    }

    pub(crate) fn mounts_done(&mut self, operation: u64, failures: Vec<Failure>) {
        self.mounting.remove(&operation);
        if !self.is_preparing(operation) {
            return;
        }
        let Some(binding) = self.current_binding() else {
            return;
        };
        binding.drive_mount_failures = failures;
        self.request_probe(operation);
    }

    pub(crate) fn mount_failures_reported(&self, failures: &[Failure]) {
        if let DriveSyncSlot::Open(sync) = &self.drive_sync
            && !failures.is_empty()
        {
            sync.reported(failures.to_vec());
        }
    }

    pub(crate) fn drive_binding_current(&self) {
        let (DriveSyncSlot::Open(sync), Some(binding)) = (
            &self.drive_sync,
            self.record
                .as_ref()
                .and_then(|record| record.current.as_ref()),
        ) else {
            return;
        };
        sync.binding_current(DriveBinding {
            connection_id: binding.connection_id.clone(),
            binding_id: binding.binding_id.clone(),
        });
    }

    pub(crate) fn drive_binding_gone(&self) {
        if let DriveSyncSlot::Open(sync) = &self.drive_sync {
            sync.binding_gone();
        }
    }
}

fn new_open_failures(
    reported: &mut HashMap<String, String>,
    failures: Vec<Failure>,
) -> Vec<Failure> {
    failures
        .into_iter()
        .filter(|failure| {
            reported.insert(failure.drive_id.clone(), failure.error.clone())
                != Some(failure.error.clone())
        })
        .collect()
}

pub(crate) struct PendingChange {
    drives: Drives,
    change: BindingChange,
    stopped: oneshot::Receiver<()>,
}

fn applied_report(session_id: Id, drives: &Drives, applied: &Applied) -> Submission {
    let request_message_id = drives.message_id.clone();
    let binding_id = drives.binding_id.clone();
    let failures = failures(applied.failures.clone());
    let lost = applied.lost_changes.clone();
    let mut submission = Submission::new(
        drives.connection_id.clone(),
        move |connection_id, message_id| {
            let status = |lost_changes| SessionStatus {
                connection_id: connection_id.clone(),
                message_id: message_id.clone(),
                request_message_id: request_message_id.clone(),
                session_id: session_id.clone(),
                binding_id: binding_id.clone(),
                outcome: SessionOutcome::Applied {
                    drive_mount_failures: (!failures.is_empty()).then(|| List(failures.clone())),
                    lost_changes,
                },
            };
            let fitted = drive::lost_changes::fit(&lost, |candidate| {
                protocol::encode(&status(candidate.cloned())).len()
            });
            status(fitted)
        },
    );
    submission.final_for = vec![drives.message_id.clone()];
    submission.traceparent = drives.traceparent.clone();
    submission
}
