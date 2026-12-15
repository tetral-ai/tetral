use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use state::files::{self, IoFailure};
use tokio::sync::watch;

use crate::process;

pub const DIRECTORY: &str = "execution";

pub const CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub const RECORD_MAX_BYTES: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub check_interval: Duration,
    pub record_max_bytes: usize,
}

impl Default for Limits {
    fn default() -> Limits {
        Limits {
            check_interval: CHECK_INTERVAL,
            record_max_bytes: RECORD_MAX_BYTES,
        }
    }
}

#[cfg(target_os = "linux")]
const PLATFORM: &str = "linux";
#[cfg(not(target_os = "linux"))]
const PLATFORM: &str = std::env::consts::OS;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Record {
    pub session_id: String,
    pub platform: String,
    pub boot_id: String,
    pub pid: u32,
    pub start_time: u64,
    pub pid_namespace: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_user: Option<u32>,
}

impl Record {
    pub fn new(
        session_id: &str,
        boot_id: &str,
        leader: process::Leader,
        tracking: process::Tracking,
    ) -> Record {
        Record {
            session_id: session_id.to_owned(),
            platform: PLATFORM.to_owned(),
            boot_id: boot_id.to_owned(),
            pid: leader.pid,
            start_time: leader.start_time,
            pid_namespace: leader.namespace,
            group_user: tracking.record_user(),
        }
    }

    fn tracking(&self) -> process::Tracking {
        process::Tracking::of_record(self.group_user)
    }

    pub fn write(&self, path: &Path) -> Result<(), IoFailure> {
        let bytes = serde_json::to_vec(self).expect("a record always encodes");
        files::replace(path, &bytes)
    }
}

pub fn record_path(state_root: &Path, task_name: &str) -> PathBuf {
    state_root.join(DIRECTORY).join(format!("{task_name}.json"))
}

pub fn remove(path: &Path) {
    let _ = std::fs::remove_file(path);
}

#[derive(Debug, Clone)]
pub struct Leftovers(watch::Receiver<Arc<BTreeSet<String>>>);

impl Leftovers {
    pub fn none() -> Leftovers {
        Leftovers(watch::channel(Arc::default()).1)
    }

    pub fn pending(&self, session_id: &str) -> bool {
        self.0.borrow().contains(session_id)
    }

    pub fn any(&self) -> bool {
        !self.0.borrow().is_empty()
    }
}

#[derive(Debug)]
pub struct Check {
    state_root: PathBuf,
    check_interval: Duration,
    records: BTreeMap<String, Vec<Leftover>>,
    published: watch::Sender<Arc<BTreeSet<String>>>,
}

#[derive(Debug)]
struct Leftover {
    path: PathBuf,
    record: Record,
    signalled: bool,
}

pub fn read(state_root: &Path) -> Result<(Check, Leftovers), IoFailure> {
    read_with(state_root, Limits::default())
}

pub fn read_with(state_root: &Path, limits: Limits) -> Result<(Check, Leftovers), IoFailure> {
    let directory = state_root.join(DIRECTORY);
    files::create_private_dirs(&directory)?;
    files::remove_interrupted_replacements(&directory)?;
    let boot_id = process::boot_id().ok();
    let mut records: BTreeMap<String, Vec<Leftover>> = BTreeMap::new();
    let mut confirmed = BTreeSet::new();
    let entries =
        std::fs::read_dir(&directory).map_err(|error| IoFailure::new(&directory, error))?;
    for entry in entries.flatten() {
        let path = entry.path();
        let record = files::read_bounded(&path, limits.record_max_bytes)
            .ok()
            .flatten()
            .filter(|bytes| bytes.len() <= limits.record_max_bytes)
            .and_then(|bytes| serde_json::from_slice::<Record>(&bytes).ok());
        match record {
            Some(record) if Some(&record.boot_id) == boot_id.as_ref() => {
                records
                    .entry(record.session_id.clone())
                    .or_default()
                    .push(Leftover {
                        path,
                        record,
                        signalled: false,
                    });
            }
            Some(record) => {
                remove(&path);
                confirmed.insert(record.session_id);
            }
            None => remove(&path),
        }
    }
    for session_id in confirmed
        .iter()
        .filter(|session_id| !records.contains_key(*session_id))
    {
        crate::store::clear_session_tasks(state_root, session_id);
    }
    let (published, leftovers) = watch::channel(Arc::new(records.keys().cloned().collect()));
    let check = Check {
        state_root: state_root.to_path_buf(),
        check_interval: limits.check_interval,
        records,
        published,
    };
    Ok((check, Leftovers(leftovers)))
}

impl Check {
    pub async fn run(mut self) {
        loop {
            self.check().await;
            if self.records.is_empty() {
                return;
            }
            state::seams::sleep_until_counted(
                state::seams::now() + self.check_interval,
                "cleanup.checked",
            )
            .await;
        }
    }

    async fn check(&mut self) {
        let sessions: Vec<String> = self.records.keys().cloned().collect();
        for session_id in sessions {
            let mut leftovers = self.records.remove(&session_id).unwrap_or_default();
            let mut kept = Vec::new();
            for mut leftover in leftovers.drain(..) {
                let record = &leftover.record;
                let tracking = record.tracking();
                if tracking.not_the_tasks(record.pid, record.start_time, record.pid_namespace) {
                    state::seams::barrier("cleanup.confirmed").await;
                    remove(&leftover.path);
                    continue;
                }
                let alive = process::start_time(record.pid) == Some(record.start_time);
                if alive || (tracking.is_group() && !tracking.empty(record.pid_namespace)) {
                    if !leftover.signalled {
                        tracking.kill_recorded(record.pid, record.pid_namespace);
                        leftover.signalled = true;
                    }
                    kept.push(leftover);
                    continue;
                }
                state::seams::barrier("cleanup.confirmed").await;
                remove(&leftover.path);
            }
            if kept.is_empty() {
                crate::store::clear_session_tasks(&self.state_root, &session_id);
                self.published
                    .send_replace(Arc::new(self.records.keys().cloned().collect()));
            } else {
                self.records.insert(session_id, kept);
            }
        }
    }
}
