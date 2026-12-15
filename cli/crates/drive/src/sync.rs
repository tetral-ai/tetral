use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use protocol::drive_transfer::CommitResponse;
use protocol::drive_transfer::{ListChangesResponse, ListFilesResponse, Operation};
use protocol::id::{Id, SafeId};
use protocol::path::DrivePath;
use protocol::ports::TaskOwnership;
use rustix::io::Errno;
use state::clock::Clock;
use tokio::sync::{mpsc, oneshot, watch};

use crate::cache::ContentCache;
use crate::catchup::{self, Record, Version};
use crate::commit::Flight;
use crate::mount::{Bound, Failure, Mounted, Mounting, Registry};
use crate::ops::{Done, Notice, Op};
use crate::paths;
use crate::state::{Key, ListingRow, SyncState, Tables, Write};
use crate::sync_point::{SyncOutcome, SyncPoint, SyncPointRequest};
use crate::transfer::{Binding, DriveTransfer, Ended, ListChanges, ListFiles, Request};
use crate::upload::{Uploaded, Uploads};

pub struct SyncConfig {
    pub commit_batch_size: usize,
    pub session_id: SafeId,
    pub root: PathBuf,
    pub state: SyncState,
    pub transfer: Arc<dyn DriveTransfer>,
    pub cache: ContentCache,
    pub tasks: Arc<dyn TaskOwnership>,
    pub mounting: Mounting,
    pub registry: Arc<dyn Registry>,
    pub clock: Clock,
    pub reports: Arc<dyn protocol::ports::ReportSink>,
}

#[derive(Clone)]
pub struct DriveSync {
    pub(crate) mailbox: mpsc::UnboundedSender<Message>,
    pub(crate) session_id: SafeId,
    pub(crate) cache: ContentCache,
    pub(crate) tasks: Arc<dyn TaskOwnership>,
    pub(crate) clock: Clock,
    binds: Arc<std::sync::atomic::AtomicBool>,
    session_dir: PathBuf,
    mounting: Mounting,
    pub(crate) final_ids: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) mount_guard: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(crate) write_guard: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl std::fmt::Debug for DriveSync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("drive sync")
    }
}

pub(crate) type Reply = oneshot::Sender<Result<Done, Errno>>;

pub(crate) enum Message {
    Connected,
    DriveChanged {
        drive_id: Id,
        seq: i64,
    },
    BindingCurrent(Binding),
    BindingGone,
    LossesAcknowledged(Vec<protocol::connection::LostChange>),
    Mounted {
        drive_id: Id,
        exclude: Vec<String>,
    },
    Detached {
        drive_id: Id,
    },
    Check(oneshot::Sender<()>),
    Tables(oneshot::Sender<Tables>),
    Unmounted(oneshot::Sender<BTreeMap<String, String>>),
    Answer {
        drive_id: Id,
        generation: u64,
        answer: Answer,
    },
    Op {
        drive_id: String,
        op: Op,
        reply: Reply,
    },
    ReadEnded(u64),
    Reads(oneshot::Sender<Vec<(PathBuf, String, u64)>>),
    #[cfg(any(test, feature = "test-seams"))]
    NoticesTaken(oneshot::Sender<(u64, BTreeMap<String, i64>)>),
    #[cfg(any(test, feature = "test-seams"))]
    Inspect(oneshot::Sender<Inspection>),
    Notices {
        task_id: String,
        reply: oneshot::Sender<Vec<Notice>>,
    },
    BindAndMount {
        bound: Vec<Bound>,
        reply: oneshot::Sender<Vec<Failure>>,
    },
    Bound(oneshot::Sender<Vec<Bound>>),
    NotMounted(oneshot::Sender<Vec<Id>>),
    FirstFailures {
        task_id: String,
        failures: Vec<Failure>,
    },
    TakeFirstFailures {
        task_id: String,
        reply: oneshot::Sender<Vec<Failure>>,
    },
    DropCheck(u64),
    CheckMounts {
        bound: Vec<Bound>,
        reply: oneshot::Sender<Vec<Failure>>,
    },
    BeginCheck(oneshot::Sender<(u64, Vec<Failure>)>),
    EndCheck {
        check: u64,
        earlier: Vec<Failure>,
        reply: oneshot::Sender<Vec<Failure>>,
    },
    Judge {
        failures: Vec<Failure>,
        reply: oneshot::Sender<Vec<Failure>>,
    },
    Reported(Vec<Failure>),
    ReportOutcome(protocol::ports::ReportId, protocol::ports::ReportOutcome),
    Detach(String),
    DetachAll,
    UploadGranted {
        key: Key,
        id: u64,
        generation: u64,
        reply: oneshot::Sender<Option<crate::upload::UploadInput>>,
    },
    UploadEnded {
        key: Key,
        id: u64,
        generation: u64,
        ended: Uploaded,
    },
    CommitAnswerArrived {
        drive: String,
        id: u64,
        answer: CommitResponse,
    },
    CommitAnswered {
        drive: String,
        id: u64,
        answer: Result<CommitResponse, Ended>,
        verified: crate::cache::VerifiedCopies,
    },
    SyncPoint {
        request: SyncPointRequest,
        began: std::time::Duration,
        reply: oneshot::Sender<SyncOutcome>,
    },
    TaskStarted(String),
    TaskExited(String),
    FinalUpload {
        id: u64,
        request: crate::final_upload::FinalUploadRequest,
        ends: Vec<crate::final_upload::FinalEnd>,
        reply: oneshot::Sender<Vec<protocol::connection::LostChange>>,
    },
    FinalKeep(u64),
    FinalRelease(u64),
    RemoveDrive {
        drive: String,
        reply: oneshot::Sender<()>,
    },
    Close(oneshot::Sender<()>),
}

pub(crate) enum Answer {
    Files {
        first: bool,
        result: Result<ListFilesResponse, Ended>,
    },
    Changes(Result<ListChangesResponse, Ended>),
}

impl DriveSync {
    pub fn spawn(config: SyncConfig) -> DriveSync {
        DriveSync::spawn_with_syncer(config, crate::content_syncs::disk())
    }

    pub(crate) fn spawn_with_syncer(
        config: SyncConfig,
        syncer: crate::content_syncs::Syncer,
    ) -> DriveSync {
        let (mailbox, inbox) = mpsc::unbounded_channel();
        let inodes = config
            .state
            .tables()
            .files
            .values()
            .map(|row| ((row.drive_id.clone(), row.file_id), row.path.clone()))
            .collect();
        let root = config
            .root
            .canonicalize()
            .unwrap_or_else(|_| config.root.clone());
        let owner = Owner {
            state: config.state,
            transfer: config.transfer,
            cache: config.cache.clone(),
            clock: config.clock.clone(),
            uploads: Uploads::default(),
            listed: HashSet::new(),
            uncovered: HashSet::new(),
            reported_tasks: HashSet::new(),
            startup_due: HashSet::new(),
            final_uploads: BTreeMap::new(),
            closed: HashSet::new(),
            reported: HashSet::new(),
            abandoned_retry: None,
            flights: HashMap::new(),
            flight_ids: 0,
            commit_batch_size: config
                .commit_batch_size
                .clamp(1, crate::commit::MAX_CHANGES),
            recorded_during_flight: HashMap::new(),
            sync_points: BTreeMap::new(),
            sync_point_ids: 0,
            report_delivery: crate::report::Delivery::default(),
            reports: config.reports,
            last_connection: None,
            binding: watch::Sender::new(None),
            mailbox: mailbox.clone(),
            mounts: HashMap::new(),
            notified: HashMap::new(),
            unmounted: BTreeMap::new(),
            connected: 0,
            generations: 0,
            checks: Vec::new(),
            #[cfg(any(test, feature = "test-seams"))]
            listing_requests: std::cell::Cell::new(0),
            session_dir: state::paths::session_directory(&root, config.session_id.as_str()),
            blobs: root.join("cache/blobs"),
            session_id: config.session_id.clone(),
            inodes,
            reads: HashMap::new(),
            read_tokens: 0,
            open_files: HashMap::new(),
            content_syncs: crate::content_syncs::ContentSyncs::default(),
            syncer,
            notices: BTreeMap::new(),
            taskless_notices: Vec::new(),
            mounting: config.mounting,
            registry: config.registry,
            mounted: HashMap::new(),
            held: Vec::new(),
            checking: HashMap::new(),
            check_ids: 0,
            clean: std::collections::HashSet::new(),
            handle: None,
            bound: Vec::new(),
            binds: Arc::default(),
            first_failures: HashMap::new(),
        };
        let sync = DriveSync {
            mailbox,
            session_id: config.session_id,
            cache: config.cache,
            tasks: config.tasks,
            clock: config.clock,
            binds: owner.binds.clone(),
            session_dir: owner.session_dir.clone(),
            mounting: owner.mounting.clone(),
            final_ids: Arc::default(),
            mount_guard: None,
            write_guard: None,
        };
        let mut owner = owner;
        owner.handle = Some(sync.clone());
        tokio::spawn(owner.run(inbox));
        sync
    }

    pub fn connected(&self) {
        self.send(Message::Connected);
    }

    pub fn drive_changed(&self, drive_id: Id, seq: i64) {
        self.send(Message::DriveChanged { drive_id, seq });
    }

    pub fn binding_current(&self, binding: Binding) {
        self.send(Message::BindingCurrent(binding));
    }

    pub fn losses_acknowledged(&self, acked: Vec<protocol::connection::LostChange>) {
        self.send(Message::LossesAcknowledged(acked));
    }

    pub fn binding_gone(&self) {
        self.send(Message::BindingGone);
    }

    pub fn mounted(&self, drive_id: Id, exclude: Vec<String>) {
        self.send(Message::Mounted { drive_id, exclude });
    }

    pub fn detached(&self, drive_id: Id) {
        self.send(Message::Detached { drive_id });
    }

    pub async fn check(&self) {
        let (reply, done) = oneshot::channel();
        self.send(Message::Check(reply));
        let _ = done.await;
    }

    pub async fn tables(&self) -> Tables {
        let (reply, answer) = oneshot::channel();
        self.send(Message::Tables(reply));
        answer.await.unwrap_or_default()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn notices_taken(&self) -> (u64, BTreeMap<String, i64>) {
        let (reply, answer) = oneshot::channel();
        self.send(Message::NoticesTaken(reply));
        answer.await.unwrap_or_default()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub async fn inspect(&self) -> Inspection {
        let (reply, answer) = oneshot::channel();
        self.send(Message::Inspect(reply));
        answer.await.unwrap_or_default()
    }

    pub async fn mount_drives(&self, bound: Vec<Bound>) -> Vec<Failure> {
        let (reply, answer) = oneshot::channel();
        self.send(Message::BindAndMount { bound, reply });
        let failures = answer.await.unwrap_or_default();
        let (reply, answer) = oneshot::channel();
        self.send(Message::Judge { failures, reply });
        answer.await.unwrap_or_default()
    }

    pub async fn check_drives(&self, bound: Vec<Bound>) -> Vec<Failure> {
        let (reply, answer) = oneshot::channel();
        self.send(Message::BeginCheck(reply));
        let Ok((check, mut earlier)) = answer.await else {
            return Vec::new();
        };
        let mut open = OpenCheck {
            mailbox: self.mailbox.clone(),
            check: Some(check),
        };
        let (reply, answer) = oneshot::channel();
        self.send(Message::CheckMounts { bound, reply });
        earlier.extend(answer.await.unwrap_or_default());
        self.check().await;
        let (reply, answer) = oneshot::channel();
        open.check = None;
        self.send(Message::EndCheck {
            check,
            earlier,
            reply,
        });
        answer.await.unwrap_or_default()
    }

    pub fn reported(&self, failures: Vec<Failure>) {
        self.send(Message::Reported(failures));
    }

    pub fn detach(&self, drive_id: &Id) {
        self.send(Message::Detach(drive_id.as_str().to_owned()));
    }

    pub fn detach_all(&self) {
        self.send(Message::DetachAll);
    }

    pub fn sync_point(
        &self,
        request: SyncPointRequest,
    ) -> impl std::future::Future<Output = SyncOutcome> + use<> {
        let (reply, answer) = oneshot::channel();
        let began = self.clock.now();
        let flush = match request.wait.is_zero() {
            true => None,
            false => self.flush(None, began.saturating_add(request.wait)),
        };
        let message = Message::SyncPoint {
            request,
            began,
            reply,
        };
        match flush {
            None => self.send(message),
            Some(flush) => {
                let mailbox = self.mailbox.clone();
                tokio::spawn(async move {
                    flush.await;
                    let _ = mailbox.send(message);
                });
            }
        }
        async move { answer.await.unwrap_or_default() }
    }

    pub(crate) fn flush(
        &self,
        drives: Option<std::collections::BTreeSet<String>>,
        end: std::time::Duration,
    ) -> Option<crate::final_upload::Flush> {
        #[cfg(target_os = "macos")]
        if let Mounting::Nfs(server) = &self.mounting {
            let server = server.clone();
            let session_id = self.session_id.clone();
            let session_dir = self.session_dir.clone();
            let clock = self.clock.clone();
            let received = server.received(session_id.as_str(), drives.as_ref());
            let flush = tokio::task::spawn_blocking(move || {
                crate::mount_macos::flush(
                    &server,
                    session_id.as_str(),
                    &session_dir,
                    drives.as_ref(),
                );
            });
            return Some(Box::pin(async move {
                tokio::select! {
                    () = async {
                        let _ = flush.await;
                        received.answered().await;
                    } => {}
                    () = clock.sleep_until(end) => {}
                }
            }));
        }
        let _ = (drives, end);
        None
    }

    pub fn now(&self) -> std::time::Duration {
        self.clock.now()
    }

    pub fn task_started(&self, task_id: &Id) {
        self.send(Message::TaskStarted(task_id.as_str().to_owned()));
    }

    pub fn task_exited(&self, task_id: &Id) {
        self.send(Message::TaskExited(task_id.as_str().to_owned()));
    }

    pub async fn close(&self) {
        let (reply, closed) = oneshot::channel();
        self.send(Message::Close(reply));
        let _ = closed.await;
    }

    pub async fn unmounted(&self) -> BTreeMap<String, String> {
        let (reply, answer) = oneshot::channel();
        self.send(Message::Unmounted(reply));
        answer.await.unwrap_or_default()
    }

    pub(crate) fn send(&self, message: Message) {
        let _ = self.mailbox.send(message);
    }
}

#[cfg(any(test, feature = "test-seams"))]
#[derive(Debug, Default)]
pub struct Inspection {
    pub listing_requests: u64,
    pub upload_requests: u64,
    pub commit_requests: u64,
    pub waiting_checks: usize,
    pub waiting_operations: usize,
    pub content_syncs: usize,
}

pub(crate) struct Mount {
    pub(crate) exclude: Vec<String>,
    generation: u64,
    pub(crate) cursor_generation: i64,
    running: Option<Running>,
    again: bool,
    finished_began: Option<u64>,
    first: bool,
    pub(crate) until_listed: Vec<(Op, Reply)>,
    pub(crate) until_caught_up: Vec<(Op, Reply)>,
}

impl Mount {
    pub(crate) fn catching_up(&self) -> bool {
        self.running.is_some()
    }
}

struct Running {
    began: u64,
    start_seq: Option<i64>,
}

pub(crate) struct Owner {
    pub(crate) state: SyncState,
    pub(crate) transfer: Arc<dyn DriveTransfer>,
    pub(crate) cache: ContentCache,
    pub(crate) clock: Clock,
    pub(crate) uploads: Uploads,
    pub(crate) listed: HashSet<Key>,
    pub(crate) uncovered: HashSet<Key>,
    pub(crate) reported_tasks: HashSet<String>,
    pub(crate) startup_due: HashSet<Key>,
    pub(crate) final_uploads: BTreeMap<u64, crate::final_upload::Final>,
    pub(crate) closed: HashSet<String>,
    pub(crate) reported: HashSet<Key>,
    pub(crate) abandoned_retry: Option<std::time::Duration>,
    pub(crate) flights: HashMap<String, Flight>,
    pub(crate) flight_ids: u64,
    pub(crate) commit_batch_size: usize,
    pub(crate) recorded_during_flight: HashMap<Key, i64>,
    pub(crate) sync_points: BTreeMap<u64, SyncPoint>,
    pub(crate) sync_point_ids: u64,
    pub(crate) report_delivery: crate::report::Delivery,
    pub(crate) reports: Arc<dyn protocol::ports::ReportSink>,
    last_connection: Option<Id>,
    pub(crate) binding: watch::Sender<Option<Binding>>,
    pub(crate) mailbox: mpsc::UnboundedSender<Message>,
    pub(crate) mounts: HashMap<String, Mount>,
    notified: HashMap<String, i64>,
    pub(crate) unmounted: BTreeMap<String, String>,
    connected: u64,
    #[cfg(any(test, feature = "test-seams"))]
    listing_requests: std::cell::Cell<u64>,
    generations: u64,
    checks: Vec<oneshot::Sender<()>>,
    pub(crate) session_dir: PathBuf,
    pub(crate) blobs: PathBuf,
    pub(crate) session_id: SafeId,
    pub(crate) inodes: HashMap<(String, i64), String>,
    pub(crate) reads: HashMap<u64, (String, String, String, u64)>,
    pub(crate) read_tokens: u64,
    pub(crate) open_files: HashMap<(String, i64), crate::handles::OpenFile>,
    pub(crate) content_syncs: crate::content_syncs::ContentSyncs,
    pub(crate) syncer: crate::content_syncs::Syncer,
    pub(crate) notices: BTreeMap<String, Vec<Notice>>,
    pub(crate) taskless_notices: Vec<Notice>,
    pub(crate) mounting: Mounting,
    pub(crate) registry: Arc<dyn Registry>,
    pub(crate) mounted: HashMap<String, Mounted>,
    pub(crate) held: Vec<Failure>,
    pub(crate) checking: HashMap<u64, Vec<Failure>>,
    pub(crate) check_ids: u64,
    pub(crate) clean: std::collections::HashSet<String>,
    pub(crate) handle: Option<DriveSync>,
    bound: Vec<Bound>,
    binds: Arc<std::sync::atomic::AtomicBool>,
    first_failures: HashMap<String, Vec<Failure>>,
}

pub(crate) fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_nanos()).unwrap_or(i64::MAX)
        })
}

impl Owner {
    async fn run(mut self, mut inbox: mpsc::UnboundedReceiver<Message>) {
        self.settle_abandoned().await;
        self.retry_faults(None).await;
        self.startup_due = self
            .state
            .tables()
            .pending_changes
            .keys()
            .filter(|(drive, _)| !self.is_abandoned(drive))
            .cloned()
            .collect();
        self.resend_stored();
        loop {
            let wake = [
                self.quiet_wake(),
                self.sync_point_wake(),
                self.final_wake(),
                self.report_wake(),
                self.abandoned_retry,
            ]
            .into_iter()
            .flatten()
            .min();
            let message = match wake {
                Some(at) => tokio::select! {
                    message = inbox.recv() => message,
                    () = self.clock.sleep_until(at) => {
                        if self
                            .abandoned_retry
                            .is_some_and(|due| self.clock.now() >= due)
                        {
                            self.settle_abandoned().await;
                        }
                        self.send_reports();
                        self.quiet_uploads();
                        self.sync_points_progress().await;
                        self.final_uploads_progress().await;
                        continue;
                    }
                },
                None => inbox.recv().await,
            };
            let message = match message {
                Some(Message::Close(reply)) => {
                    self.cancel_uploads();
                    self.cache.forget_session(self.session_id.clone());
                    #[cfg(target_os = "macos")]
                    if let crate::mount::Mounting::Nfs(server) = &self.mounting {
                        server.forget(self.session_id.as_str());
                    }
                    self.state.close().await;
                    let _ = reply.send(());
                    return;
                }
                Some(message) => message,
                None => return,
            };
            let span = match &message {
                Message::UploadEnded { key, .. } => self
                    .uploads
                    .running
                    .get(key)
                    .map(|upload| upload.span.clone()),
                Message::CommitAnswerArrived { drive, .. }
                | Message::CommitAnswered { drive, .. } => {
                    self.flights.get(drive).map(|flight| flight.span.clone())
                }
                Message::SyncPoint { request, .. } => {
                    let trace = request
                        .traceparent
                        .as_deref()
                        .and_then(observe::TraceContext::parse);
                    Some(observe::correlation_span(
                        &[(observe::Identity::Session, self.session_id.as_str())],
                        trace.as_ref(),
                    ))
                }
                _ => None,
            }
            .unwrap_or_else(|| {
                observe::correlation_span(
                    &[(observe::Identity::Session, self.session_id.as_str())],
                    None,
                )
            });
            use tracing::Instrument;
            self.handle(message).instrument(span).await;
            self.final_uploads_progress().await;
            self.answer_checks();
        }
    }

    async fn binding_current(&mut self, binding: Binding) {
        let new = self.binding.borrow().is_none()
            || self.last_connection.as_ref() != Some(&binding.connection_id);
        if new {
            self.reports_rebound();
        }
        self.last_connection = Some(binding.connection_id.clone());
        self.binding.send_replace(Some(binding));
        self.send_reports();
        if !new {
            return;
        }
        self.retry_faults(None).await;
        let keys: Vec<Key> = self
            .state
            .tables()
            .pending_changes
            .keys()
            .cloned()
            .collect();
        for key in &keys {
            self.start_upload(key, None);
        }
        self.uncovered.extend(keys.iter().cloned());
        self.startup_due.extend(keys);
        self.resend_stored();
        self.changes_ready().await;
    }

    async fn handle(&mut self, message: Message) {
        match message {
            #[cfg(any(test, feature = "test-seams"))]
            Message::NoticesTaken(reply) => {
                let notified = self.notified.iter();
                let _ = reply.send((
                    self.connected,
                    notified.map(|(drive, seq)| (drive.clone(), *seq)).collect(),
                ));
            }
            #[cfg(any(test, feature = "test-seams"))]
            Message::Inspect(reply) => {
                let _ = reply.send(Inspection {
                    listing_requests: self.listing_requests.get(),
                    upload_requests: self.uploads.ids,
                    commit_requests: self.flight_ids,
                    waiting_checks: self.checks.len(),
                    waiting_operations: self
                        .mounts
                        .values()
                        .map(|mount| mount.until_listed.len() + mount.until_caught_up.len())
                        .sum(),
                    content_syncs: self.content_syncs.len(),
                });
            }
            Message::Connected => {
                self.connected += 1;
                let drives: Vec<String> = self.mounts.keys().cloned().collect();
                for drive in drives {
                    self.trigger(&drive);
                }
            }
            Message::DriveChanged { drive_id, seq } => {
                let drive = drive_id.as_str().to_owned();
                let notified = self.notified.entry(drive.clone()).or_default();
                *notified = (*notified).max(seq);
                if seq > self.applied_seq(&drive) && self.mounts.contains_key(&drive) {
                    self.trigger(&drive);
                }
            }
            Message::BindingCurrent(binding) => self.binding_current(binding).await,
            Message::LossesAcknowledged(acked) => self.losses_acknowledged(acked).await,
            Message::BindingGone => {
                self.binding.send_replace(None);
                self.cancel_uploads();
                for mount in self.mounts.values_mut() {
                    for (_, reply) in mount
                        .until_listed
                        .drain(..)
                        .chain(mount.until_caught_up.drain(..))
                    {
                        let _ = reply.send(Err(Errno::IO));
                    }
                }
            }
            Message::Mounted { drive_id, exclude } => {
                let generation = self.cursor_generation(drive_id.as_str());
                self.mount_catch_up(drive_id, exclude, generation);
            }
            Message::Detached { drive_id } => {
                self.open_files
                    .retain(|(drive, _), _| *drive != drive_id.as_str());
                self.mounts.remove(drive_id.as_str());
            }
            Message::Check(reply) => self.checks.push(reply),
            Message::Tables(reply) => {
                let _ = reply.send(self.state.tables().clone());
            }
            Message::Unmounted(reply) => {
                let _ = reply.send(self.unmounted.clone());
            }
            Message::Answer {
                drive_id,
                generation,
                answer,
            } => {
                let drive = drive_id.as_str().to_owned();
                let current = self
                    .mounts
                    .get(&drive)
                    .is_some_and(|mount| mount.generation == generation && mount.running.is_some());
                if current {
                    self.answered(&drive, answer).await;
                }
            }
            Message::Op {
                drive_id,
                op,
                reply,
            } => self.op(drive_id, op, reply).await,
            Message::ReadEnded(token) => {
                self.reads.remove(&token);
            }
            Message::Reads(reply) => {
                let _ = reply.send(self.waiting_reads());
            }
            Message::Notices { task_id, reply } => {
                let _ = reply.send(self.notices.remove(&task_id).unwrap_or_default());
            }
            Message::BindAndMount { bound, reply } => {
                self.binds.store(!bound.is_empty(), Ordering::Release);
                self.bound = bound.clone();
                let failures = self.check_mounts(bound);
                let _ = reply.send(failures);
            }
            Message::Bound(reply) => {
                let _ = reply.send(self.bound.clone());
            }
            Message::NotMounted(reply) => {
                let unmounted = self
                    .bound
                    .iter()
                    .filter(|bound| {
                        let drive = bound.drive_id.as_str();
                        !self.mounts.contains_key(drive)
                            || self.binding.borrow().is_none()
                                && !self.state.tables().drive_cursor.contains_key(drive)
                    })
                    .map(|bound| bound.drive_id.to_id())
                    .collect();
                let _ = reply.send(unmounted);
            }
            Message::FirstFailures { task_id, failures } => {
                self.first_failures.insert(task_id, failures);
            }
            Message::TakeFirstFailures { task_id, reply } => {
                let _ = reply.send(self.first_failures.remove(&task_id).unwrap_or_default());
            }
            Message::DropCheck(check) => {
                self.checking.remove(&check);
            }
            Message::CheckMounts { bound, reply } => {
                let failures = self.check_mounts(bound);
                let _ = reply.send(failures);
            }
            Message::BeginCheck(reply) => {
                self.check_ids += 1;
                self.checking.insert(self.check_ids, Vec::new());
                let _ = reply.send((self.check_ids, std::mem::take(&mut self.held)));
            }
            Message::EndCheck {
                check,
                mut earlier,
                reply,
            } => {
                earlier.extend(self.checking.remove(&check).unwrap_or_default());
                let _ = reply.send(self.judge(earlier));
            }
            Message::Judge { failures, reply } => {
                let _ = reply.send(self.judge(failures));
            }
            Message::Reported(failures) => self.reported(failures).await,
            Message::ReportOutcome(id, outcome) => self.report_outcome(id, outcome).await,
            Message::Detach(drive) => self.detach(&drive),
            Message::DetachAll => {
                let drives: Vec<String> = self.mounted.keys().cloned().collect();
                for drive in drives {
                    self.detach(&drive);
                }
            }
            Message::UploadGranted {
                key,
                id,
                generation,
                reply,
            } => {
                let _ = reply.send(self.upload_input(&key, id, generation));
            }
            Message::UploadEnded {
                key,
                id,
                generation,
                ended,
            } => self.upload_ended(key, id, generation, ended).await,
            Message::CommitAnswerArrived { drive, id, answer } => {
                self.commit_answer_arrived(&drive, id, answer)
            }
            Message::CommitAnswered {
                drive,
                id,
                answer,
                verified,
            } => {
                self.commit_answered(drive, id, answer, verified).await;
            }
            Message::SyncPoint {
                request,
                began,
                reply,
            } => self.sync_point(request, began, reply).await,
            Message::TaskStarted(task) => self.task_started(task),
            Message::TaskExited(task) => self.task_exited(&task),
            Message::FinalUpload {
                id,
                request,
                ends,
                reply,
            } => {
                self.final_upload(id, request, ends, reply).await;
            }
            Message::FinalKeep(id) => self.final_keep(id).await,
            Message::FinalRelease(id) => self.final_release(id),
            Message::RemoveDrive { drive, reply } => {
                self.remove_drive(&drive).await;
                let _ = reply.send(());
            }
            Message::Close(_) => unreachable!("the run loop ends at a close"),
        }
    }

    fn applied_seq(&self, drive: &str) -> i64 {
        self.state
            .tables()
            .drive_cursor
            .get(drive)
            .map_or(0, |cursor| cursor.applied_seq)
    }

    pub(crate) fn cursor_generation(&self, drive: &str) -> i64 {
        self.state
            .tables()
            .drive_cursor
            .get(drive)
            .map_or_else(rand::random::<i64>, |cursor| cursor.generation)
    }

    pub(crate) fn mount_catch_up(
        &mut self,
        drive_id: Id,
        exclude: Vec<String>,
        cursor_generation: i64,
    ) {
        let drive = drive_id.as_str().to_owned();
        self.generations += 1;
        self.unmounted.remove(&drive);
        self.clean.remove(&drive);
        self.closed.remove(&drive);
        self.mounts.insert(
            drive.clone(),
            Mount {
                exclude,
                generation: self.generations,
                cursor_generation,
                running: None,
                again: false,
                finished_began: None,
                first: true,
                until_listed: Vec::new(),
                until_caught_up: Vec::new(),
            },
        );
        self.trigger(&drive);
    }

    fn trigger(&mut self, drive: &str) {
        let connected = self.connected;
        let Some(mount) = self.mounts.get_mut(drive) else {
            return;
        };
        if mount.running.is_some() {
            mount.again = true;
            return;
        }
        mount.running = Some(Running {
            began: connected,
            start_seq: None,
        });
        if self.state.tables().drive_cursor.contains_key(drive) {
            let after_seq = self.applied_seq(drive);
            self.list_changes(drive, after_seq, None);
        } else {
            self.list_files(drive, None);
        }
    }

    fn request<B>(&self, drive: &str, body: B) -> Request<B> {
        Request {
            drive_id: Id::new(drive).expect("a mounted drive's id"),
            binding: self.binding.subscribe(),
            traceparent: None,
            body,
        }
    }

    fn generation(&self, drive: &str) -> u64 {
        self.mounts.get(drive).map_or(0, |mount| mount.generation)
    }

    fn list_files(&self, drive: &str, after_path: Option<DrivePath>) {
        let first = after_path.is_none();
        #[cfg(any(test, feature = "test-seams"))]
        self.listing_requests.set(self.listing_requests.get() + 1);
        let request = self.request(drive, ListFiles { after_path });
        let (transfer, mailbox) = (self.transfer.clone(), self.mailbox.clone());
        let (drive_id, generation) = (request.drive_id.clone(), self.generation(drive));
        tokio::spawn(async move {
            let result = transfer.list_files(request).await;
            let _ = mailbox.send(Message::Answer {
                drive_id,
                generation,
                answer: Answer::Files { first, result },
            });
        });
    }

    fn list_changes(&self, drive: &str, after_seq: i64, after_index: Option<i64>) {
        #[cfg(any(test, feature = "test-seams"))]
        self.listing_requests.set(self.listing_requests.get() + 1);
        let request = self.request(
            drive,
            ListChanges {
                after_seq,
                after_index,
            },
        );
        let (transfer, mailbox) = (self.transfer.clone(), self.mailbox.clone());
        let (drive_id, generation) = (request.drive_id.clone(), self.generation(drive));
        tokio::spawn(async move {
            let result = transfer.list_changes(request).await;
            let _ = mailbox.send(Message::Answer {
                drive_id,
                generation,
                answer: Answer::Changes(result),
            });
        });
    }

    async fn answered(&mut self, drive: &str, answer: Answer) {
        let outcome = match answer {
            Answer::Files { first, result } => match result {
                Ok(page) => self.files_page(drive, first, page).await,
                Err(Ended::CursorExpired) => Err("list files: invalid answer".to_owned()),
                Err(ended) => Err(failed("list files", &ended)),
            },
            Answer::Changes(result) => match result {
                Ok(page) => self.changes_page(drive, page).await,
                Err(Ended::CursorExpired) => {
                    self.list_files(drive, None);
                    Ok(())
                }
                Err(ended) => Err(failed("list changes", &ended)),
            },
        };
        if let Err(error) = outcome {
            self.detach(drive);
            self.listing_failed(drive, &error);
            self.unmounted.insert(drive.to_owned(), error);
        }
    }

    async fn files_page(
        &mut self,
        drive: &str,
        first: bool,
        page: ListFilesResponse,
    ) -> Result<(), String> {
        let exclude = self.exclude(drive);
        let mut write = Write::default();
        if first {
            write.listing_removed_drives.push(drive.to_owned());
            let start_seq = page.start_seq.map_or(0, |seq| seq.get());
            if let Some(running) = self
                .mounts
                .get_mut(drive)
                .and_then(|mount| mount.running.as_mut())
            {
                running.start_seq = Some(start_seq);
            }
        }
        write.listing = page
            .files
            .iter()
            .filter(|file| !paths::excluded(file.path.as_str(), &exclude))
            .map(|file| ListingRow {
                drive_id: drive.to_owned(),
                path: file.path.as_str().to_owned(),
                version_id: file.version_id.as_str().to_owned(),
                content_sha256: file.content_sha256.as_str().to_owned(),
                size_bytes: file.size_bytes.get(),
                executable: file.executable,
            })
            .collect();
        self.write(write).await?;
        if page.has_more {
            let last = page.files.last().map(|file| file.path.clone());
            self.list_files(drive, last);
            return Ok(());
        }
        let start_seq = self
            .mounts
            .get(drive)
            .and_then(|mount| mount.running.as_ref())
            .and_then(|running| running.start_seq)
            .unwrap_or(0);
        let write = catchup::finish_listing(
            self.state.tables(),
            drive,
            start_seq,
            self.mounts
                .get(drive)
                .map_or_else(rand::random::<i64>, |mount| mount.cursor_generation),
            now_ns(),
        );
        let observed = self
            .state
            .tables()
            .inflight_commits
            .keys()
            .filter(|(each, _)| each == drive)
            .map(|key| (key.clone(), start_seq))
            .collect();
        self.write_replacing(drive, write, observed).await?;
        self.list_changes(drive, start_seq, None);
        let waiting = self
            .mounts
            .get_mut(drive)
            .map(|mount| std::mem::take(&mut mount.until_listed))
            .unwrap_or_default();
        for (op, reply) in waiting {
            self.op(drive.to_owned(), op, reply).await;
        }
        Ok(())
    }

    async fn changes_page(&mut self, drive: &str, page: ListChangesResponse) -> Result<(), String> {
        let exclude = self.exclude(drive);
        let seqs: Vec<i64> = page.records.iter().map(|record| record.seq.get()).collect();
        let applied = catchup::page_applied_seq(self.applied_seq(drive), &seqs, page.has_more);
        let records: Vec<Record> = page
            .records
            .iter()
            .filter(|record| !paths::excluded(record.path.as_str(), &exclude))
            .map(|record| Record {
                path: record.path.as_str().to_owned(),
                state: match (record.operation, &record.content_sha256.0) {
                    (Operation::Deleted, _) | (_, None) => None,
                    (_, Some(sha256)) => Some(Version {
                        version_id: record.version_id.as_str().to_owned(),
                        sha256: sha256.as_str().to_owned(),
                        size: record.size_bytes.get(),
                        executable: record.executable,
                    }),
                },
            })
            .collect();
        let write = catchup::apply_page(self.state.tables(), drive, &records, applied, now_ns());
        let observed = page
            .records
            .iter()
            .filter(|record| !paths::excluded(record.path.as_str(), &exclude))
            .map(|record| (Owner::key(drive, record.path.as_str()), record.seq.get()))
            .collect();
        self.write_replacing(drive, write, observed).await?;
        if page.has_more {
            let last = page
                .records
                .last()
                .expect("a page with more holds a record");
            self.list_changes(drive, last.seq.get(), Some(last.index.get()));
            return Ok(());
        }
        let Some(mount) = self.mounts.get_mut(drive) else {
            return Ok(());
        };
        let running = mount
            .running
            .take()
            .expect("an answer of a running catch-up");
        mount.finished_began = Some(running.began);
        let first = std::mem::take(&mut mount.first);
        let again = std::mem::take(&mut mount.again);
        let waiting = std::mem::take(&mut mount.until_caught_up);
        for (op, reply) in waiting {
            self.op(drive.to_owned(), op, reply).await;
        }
        if first {
            self.caught_up_first(drive).await?;
        }
        if again {
            self.trigger(drive);
        }
        Ok(())
    }

    fn exclude(&self, drive: &str) -> Vec<String> {
        self.mounts
            .get(drive)
            .map(|mount| mount.exclude.clone())
            .unwrap_or_default()
    }

    async fn write_replacing(
        &mut self,
        drive: &str,
        write: Write,
        observed: Vec<(Key, i64)>,
    ) -> Result<(), String> {
        let replaced = catchup::replaced(self.state.tables(), &write);
        self.write(write).await?;
        if self.flights.contains_key(drive) {
            for (key, seq) in observed {
                if self.state.tables().inflight_commits.contains_key(&key) {
                    self.recorded_during_flight
                        .entry(key)
                        .and_modify(|last| *last = (*last).max(seq))
                        .or_insert(seq);
                }
            }
        }
        if let Some(mounted) = self.mounted.get(drive) {
            for file_id in replaced {
                mounted.invalidate(file_id as u64);
            }
        }
        Ok(())
    }

    pub(crate) async fn write(&mut self, write: Write) -> Result<(), String> {
        let tables = self.state.tables();
        let gone: Vec<(String, i64)> = write
            .files_removed
            .iter()
            .filter_map(|key| tables.files.get(key))
            .map(|row| (row.drive_id.clone(), row.file_id))
            .collect();
        let named: Vec<((String, i64), String)> = write
            .files
            .iter()
            .map(|row| ((row.drive_id.clone(), row.file_id), row.path.clone()))
            .collect();
        let drives: std::collections::BTreeSet<String> = write
            .files
            .iter()
            .map(|row| row.drive_id.clone())
            .chain(write.pending.iter().map(|row| row.drive_id.clone()))
            .chain(write.cursor.iter().map(|row| row.drive_id.clone()))
            .chain(write.inflight.iter().map(|row| row.drive_id.clone()))
            .chain(write.listing.iter().map(|row| row.drive_id.clone()))
            .chain(
                write
                    .files_removed
                    .iter()
                    .chain(&write.pending_removed)
                    .chain(&write.changed_during_flight)
                    .map(|key| key.0.clone()),
            )
            .chain(
                write
                    .cursor_removed
                    .iter()
                    .chain(&write.inflight_removed_drives)
                    .chain(&write.mount_errors_removed)
                    .chain(&write.listing_removed_drives)
                    .cloned(),
            )
            .chain(write.mount_errors.iter().map(|key| key.0.clone()))
            .collect();
        if let Err(error) = self.state.apply(write).await {
            if drives.is_empty() {
                observe::warn!(
                    "drive.state_write_failed",
                    session.id = observe::Id(self.session_id.as_str()),
                    error.code = observe::Code("sync_state_write_failed"),
                    error.message = observe::Cause::system(&error.to_string())
                );
            }
            for drive in drives {
                self.transfer_span(&drive, None).in_scope(|| {
                    observe::warn!(
                        "drive.state_write_failed",
                        error.code = observe::Code("sync_state_write_failed"),
                        error.message = observe::Cause::system(&error.to_string())
                    );
                });
            }
            return Err(format!("sync state: {error}"));
        }
        for key in gone {
            self.inodes.remove(&key);
        }
        self.inodes.extend(named);
        self.refresh_open_files();
        Ok(())
    }

    fn ready(&self) -> bool {
        self.mounts.iter().all(|(drive, mount)| {
            mount.running.is_none()
                && self.applied_seq(drive) >= self.notified.get(drive).copied().unwrap_or(0)
                && mount.finished_began == Some(self.connected)
        })
    }

    fn answer_checks(&mut self) {
        if !self.checks.is_empty() && self.ready() {
            for check in self.checks.drain(..) {
                let _ = check.send(());
            }
        }
    }
}

fn failed(request: &str, ended: &Ended) -> String {
    match ended {
        Ended::Permanent { status, code } => format!("{request}: {status} {code}"),
        _ => format!("{request}: invalid answer"),
    }
}

impl protocol::ports::DriveSyncPort for DriveSync {
    fn check(&self, check: protocol::ports::DriveCheck) -> protocol::ports::DriveCheckAnswer {
        let sync = self.clone();
        Box::pin(async move {
            let (reply, answer) = oneshot::channel();
            sync.send(Message::Bound(reply));
            let bound = answer.await.unwrap_or_default();
            let failures = sync.check_drives(bound).await;
            let (reply, answer) = oneshot::channel();
            sync.send(Message::NotMounted(reply));
            let unmounted_drives = answer.await.unwrap_or_default();
            let drive_sync = if check.view_image {
                sync.fitted(crate::outcome::Facts {
                    unmounted: unmounted(failures),
                    ..crate::outcome::Facts::default()
                })
            } else {
                if !failures.is_empty() {
                    sync.send(Message::FirstFailures {
                        task_id: check.task_id.as_str().to_owned(),
                        failures,
                    });
                }
                None
            };
            protocol::ports::DriveChecked {
                drive_sync,
                unmounted: unmounted_drives,
            }
        })
    }

    fn sync_point(&self, point: protocol::ports::DriveSyncPoint) -> protocol::ports::DriveAnswer {
        let sync = self.clone();
        let task = point.task_id.as_str().to_owned();
        let outcome = self.sync_point(SyncPointRequest {
            task_id: Some(task.clone()),
            wait: point.wait,
            traceparent: point.traceparent,
        });
        Box::pin(async move {
            let outcome = outcome.await;
            let failures = match point.first {
                true => {
                    let (reply, answer) = oneshot::channel();
                    sync.send(Message::TakeFirstFailures {
                        task_id: task.clone(),
                        reply,
                    });
                    answer.await.ok()
                }
                false => None,
            };
            let downloading = match point.running {
                true => sync.downloading().await,
                false => Vec::new(),
            };
            sync.fitted(crate::outcome::Facts {
                committed: outcome.committed,
                deleted: outcome.deleted,
                rejected: outcome.rejected,
                not_synced: outcome.not_synced,
                downloading: downloading
                    .into_iter()
                    .filter_map(|download| {
                        Some(protocol::tool::DriveDownload {
                            path: protocol::field::AbsolutePath::new(
                                download.path.to_string_lossy().into_owned(),
                            )
                            .ok()?,
                            downloaded_bytes: protocol::field::Count::saturating(
                                download.downloaded_bytes,
                            ),
                            size_bytes: protocol::field::Count::saturating(download.size_bytes),
                        })
                    })
                    .collect(),
                unmounted: unmounted(failures.unwrap_or_default()),
            })
        })
    }

    fn drives_variable(&self) -> Option<PathBuf> {
        let binds = self.binds.load(Ordering::Acquire);
        crate::mount::drives_variable(&self.session_dir, binds, &self.mounting)
    }
}

struct OpenCheck {
    mailbox: mpsc::UnboundedSender<Message>,
    check: Option<u64>,
}

impl Drop for OpenCheck {
    fn drop(&mut self) {
        if let Some(check) = self.check.take() {
            let _ = self.mailbox.send(Message::DropCheck(check));
        }
    }
}

impl DriveSync {
    fn fitted(&self, facts: crate::outcome::Facts) -> Option<protocol::tool::DriveSyncOutcome> {
        let fitted = crate::outcome::fit(facts);
        if !fitted.placed.is_empty() {
            self.reported(
                fitted
                    .placed
                    .iter()
                    .map(|failure| Failure {
                        drive_id: failure.drive_id.as_str().to_owned(),
                        error: failure.error.as_str().to_owned(),
                    })
                    .collect(),
            );
        }
        fitted.drive_sync
    }
}

fn unmounted(failures: Vec<Failure>) -> Vec<protocol::tool::DriveMountFailure> {
    failures
        .into_iter()
        .filter_map(|failure| {
            Some(protocol::tool::DriveMountFailure {
                drive_id: Id::new(failure.drive_id).ok()?,
                error: protocol::field::NonEmptyString::new(failure.error).ok()?,
            })
        })
        .collect()
}
