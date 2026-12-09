use std::fs::{self, DirBuilder, File};
use std::io::{self, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use rustix::fs::{Mode, OFlags};
use sha2::{Digest, Sha256};
use state::files::{self, IoFailure};

use crate::isolation::RunAs;

const TASK_NAME_BYTES: usize = 16;

const TEMPORARY_NAME_CHARS: usize = 16;

const PARENT_DIGEST_BYTES: usize = 4;

#[cfg(target_os = "linux")]
const TEMPORARY_ROOT: &str = "/tmp";
#[cfg(target_os = "macos")]
const TEMPORARY_ROOT: &str = "/private/tmp";

pub const TASKS: &str = "tasks";

const STDOUT_LOG: &str = "stdout.log";
const STDERR_LOG: &str = "stderr.log";

const DIRECTORY_MODE: u32 = 0o700;

const SHARED_PARENT_MODE: u32 = 0o711;

const LOG_MODE: Mode = Mode::from_raw_mode(0o600);

pub const LOG_HEAD_BYTES: usize = crate::capture::STORED_HALF_BYTES;

pub fn task_name() -> String {
    hex(&rand::random::<[u8; TASK_NAME_BYTES]>())
}

pub fn task_parent(state_root: &Path) -> PathBuf {
    let digest = Sha256::digest(state_root.as_os_str().as_bytes());
    let root = std::fs::canonicalize(TEMPORARY_ROOT).unwrap_or_else(|_| TEMPORARY_ROOT.into());
    root.join(format!("tetral-{}", hex(&digest[..PARENT_DIGEST_BYTES])))
}

pub fn task_temporary_directory(parent: &Path, name: &str) -> PathBuf {
    parent.join(&name[..TEMPORARY_NAME_CHARS.min(name.len())])
}

pub fn task_directory(state_root: &Path, session_id: &str, name: &str) -> PathBuf {
    state::paths::session_directory(state_root, session_id)
        .join(TASKS)
        .join(name)
}

#[derive(Debug, thiserror::Error)]
pub enum StorageFailure {
    #[error("the task's files could not be created: {0}")]
    Io(#[from] IoFailure),
    #[error(
        "the task's files could not be created: {} is not a directory of this user with no permission for group or others",
        .0.display()
    )]
    UnsafeParent(PathBuf),
}

pub struct TaskFiles {
    directory: PathBuf,
    temporary: PathBuf,
    run_as: Option<RunAs>,
    pub stdout: Log,
    pub stderr: Log,
}

impl TaskFiles {
    pub fn new(directory: PathBuf, temporary: PathBuf, log_head_bytes: usize) -> TaskFiles {
        let log = |name: &str| Log {
            path: directory.join(name),
            room: log_head_bytes,
        };
        TaskFiles {
            stdout: log(STDOUT_LOG),
            stderr: log(STDERR_LOG),
            directory,
            temporary,
            run_as: None,
        }
    }

    pub fn handed_to(self, run_as: Option<RunAs>) -> TaskFiles {
        TaskFiles { run_as, ..self }
    }

    pub fn temporary(&self) -> &Path {
        &self.temporary
    }

    pub fn create(&self) -> Result<(), StorageFailure> {
        files::create_private_dirs(self.directory.parent().unwrap_or(&self.directory))?;
        new_directory(&self.directory)?;
        for log in [&self.stdout, &self.stderr] {
            rustix::fs::open(
                &log.path,
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                LOG_MODE,
            )
            .map_err(|error| IoFailure::new(&log.path, error))?;
        }
        let parent = self.temporary.parent().unwrap_or(&self.temporary);
        ensure_task_parent(parent, self.run_as.is_some())?;
        new_directory(&self.temporary)?;
        if let Some(run_as) = self.run_as {
            std::os::unix::fs::lchown(&self.temporary, Some(run_as.uid), Some(run_as.gid))
                .map_err(|error| IoFailure::new(&self.temporary, error))?;
        }
        Ok(())
    }

    pub fn remove(&self) -> [(&'static str, Result<(), IoFailure>); 2] {
        [
            (
                "temporary",
                remove_owned_tree(&self.temporary)
                    .map_err(|error| IoFailure::new(&self.temporary, error)),
            ),
            (
                "logs",
                remove_directory(&self.directory)
                    .map_err(|error| IoFailure::new(&self.directory, error)),
            ),
        ]
    }
}

pub fn ensure_task_parent(parent: &Path, shared: bool) -> Result<(), StorageFailure> {
    let created = DirBuilder::new().mode(DIRECTORY_MODE).create(parent);
    match created {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
            return Err(IoFailure::new(parent, error).into());
        }
        Ok(()) if shared => {
            fs::set_permissions(parent, fs::Permissions::from_mode(SHARED_PARENT_MODE))
                .map_err(|error| IoFailure::new(parent, error))?;
        }
        _ => {}
    }
    if !is_task_parent(parent, shared) {
        return Err(StorageFailure::UnsafeParent(parent.to_path_buf()));
    }
    Ok(())
}

pub fn remove_owned_tree(path: &Path) -> io::Result<()> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if !metadata.is_dir() {
        return gone_is_removed(fs::remove_file(path));
    }
    if metadata.uid() == rustix::process::geteuid().as_raw() && metadata.mode() & 0o700 != 0o700 {
        gone_is_removed(fs::set_permissions(
            path,
            fs::Permissions::from_mode(metadata.mode() | 0o700),
        ))?;
    }
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in entries {
        match entry {
            Ok(entry) => remove_owned_tree(&entry.path())?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(error) => return Err(error),
        }
    }
    gone_is_removed(fs::remove_dir(path))
}

fn gone_is_removed(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn remove_directory(path: &Path) -> io::Result<()> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

pub struct Log {
    path: PathBuf,
    room: usize,
}

impl Log {
    pub fn append(&mut self, bytes: &[u8]) -> Result<(), IoFailure> {
        let part = &bytes[..bytes.len().min(self.room)];
        if part.is_empty() {
            return Ok(());
        }
        self.write(OFlags::APPEND, part)?;
        self.room -= part.len();
        Ok(())
    }

    pub fn finish(&self, text: &str) -> Result<(), IoFailure> {
        self.write(OFlags::TRUNC, text.as_bytes())
    }

    fn write(&self, mode: OFlags, bytes: &[u8]) -> Result<(), IoFailure> {
        let failure = |error: io::Error| IoFailure::new(&self.path, error);
        let file = rustix::fs::open(
            &self.path,
            OFlags::WRONLY | mode | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|error| failure(error.into()))?;
        File::from(file).write_all(bytes).map_err(failure)
    }
}

pub fn clear_task_parent(parent: &Path, shared: bool) {
    if is_task_parent(parent, shared) {
        remove_entries(parent);
    }
}

pub fn clear_session_tasks(state_root: &Path, session_id: &str) {
    remove_entries(&state::paths::session_directory(state_root, session_id).join(TASKS));
}

fn remove_entries(directory: &Path) {
    let Ok(entries) = fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let _ = match entry.file_type() {
            Ok(kind) if kind.is_dir() => fs::remove_dir_all(&path),
            _ => fs::remove_file(&path),
        };
    }
}

fn new_directory(path: &Path) -> Result<(), IoFailure> {
    DirBuilder::new()
        .mode(DIRECTORY_MODE)
        .create(path)
        .map_err(|error| IoFailure::new(path, error))
}

fn is_task_parent(path: &Path, shared: bool) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| {
        metadata.is_dir()
            && metadata.uid() == rustix::process::geteuid().as_raw()
            && if shared {
                metadata.mode() & 0o777 == SHARED_PARENT_MODE
            } else {
                metadata.mode() & 0o077 == 0
            }
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_removers_of_one_tree_both_succeed() {
        let parent = tempfile::tempdir().unwrap();
        for round in 0..50 {
            let tree = parent.path().join(round.to_string());
            for directory in 0..20 {
                let directory = tree.join(directory.to_string());
                fs::create_dir_all(&directory).unwrap();
                for file in 0..20 {
                    fs::write(directory.join(file.to_string()), b"x").unwrap();
                }
            }
            let start = std::sync::Barrier::new(2);
            let results = std::thread::scope(|scope| {
                let removers = [(); 2].map(|()| {
                    scope.spawn(|| {
                        start.wait();
                        remove_owned_tree(&tree)
                    })
                });
                removers.map(|remover| remover.join().unwrap())
            });
            for result in results {
                result.unwrap_or_else(|error| panic!("round {round}: {error}"));
            }
            assert!(!tree.exists(), "round {round}");
        }
    }
}
