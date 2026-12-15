use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::record::Case;
use crate::reference::ReferenceServer;
use crate::tasks::TaskMachine;

pub const DRIVE: &str = "drive_a";
pub const READ_WRITE: &str = "read_write";
pub const READ_ONLY: &str = "read_only";

pub fn write(path: &str, text: &str) -> Value {
    json!({ "path": path, "text": text })
}

pub fn write_executable(path: &str, text: &str) -> Value {
    json!({ "path": path, "text": text, "executable": true })
}

pub fn delete(path: &str) -> Value {
    json!({ "path": path, "delete": true })
}

pub fn commit(engine: &ReferenceServer, drive: &str, changes: &[Value]) -> u64 {
    let committed = engine.control(
        "drive_commit",
        json!({ "drive_id": drive, "changes": changes }),
    );
    committed["seq"]
        .as_u64()
        .expect("the commit made a version")
}

pub fn failure_reports(engine: &ReferenceServer) -> Vec<Value> {
    let mut reports = engine.received("drive-sync");
    reports.extend(engine.received("protocol-error"));
    reports.extend(
        engine
            .received("session-status")
            .into_iter()
            .filter(|report| {
                [
                    "drive_mount_failures",
                    "error",
                    "lost_changes",
                    "cleanup_failures",
                ]
                .iter()
                .any(|member| !report["body"][member].is_null())
            }),
    );
    reports.extend(
        engine
            .received("ready")
            .into_iter()
            .filter(|report| !report["body"]["lost_changes"].is_null()),
    );
    reports.extend(
        engine
            .received("tool-status")
            .into_iter()
            .filter(|report| lists_unmounted(&report["body"])),
    );
    reports
}

fn lists_unmounted(value: &Value) -> bool {
    match value {
        Value::Object(members) => members.iter().any(|(name, member)| {
            (name == "unmounted" && member.as_array().is_some_and(|drives| !drives.is_empty()))
                || lists_unmounted(member)
        }),
        Value::Array(items) => items.iter().any(lists_unmounted),
        _ => false,
    }
}

pub fn state(engine: &ReferenceServer, drive: &str) -> Value {
    engine.control("drive_state", json!({ "drive_id": drive }))
}

pub fn files(engine: &ReferenceServer, drive: &str) -> Vec<(String, String)> {
    state(engine, drive)["files"]
        .as_array()
        .expect("files")
        .iter()
        .map(|file| {
            (
                file["path"].as_str().unwrap().to_owned(),
                file["content_sha256"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

pub fn held(engine: &ReferenceServer) -> usize {
    engine.state()["held"].as_array().map_or(0, Vec::len)
}

pub const FINAL_UPLOAD: &str = "drive.final_upload";

pub const COMMIT_VERIFICATION: &str = "drive.commit_verification";

pub fn requests(engine: &ReferenceServer, endpoint: &str, drive: &str) -> Vec<Value> {
    engine
        .requests(endpoint)
        .into_iter()
        .filter(|request| request["drive_id"] == drive)
        .collect()
}

pub fn commits(engine: &ReferenceServer, drive: &str) -> Vec<Value> {
    engine
        .received("commit")
        .into_iter()
        .filter(|commit| commit["drive_id"] == drive)
        .map(|commit| commit["body"]["changes"].clone())
        .collect()
}

pub fn in_drive(drive: &str, path: &str) -> String {
    format!("\"$TETRAL_DRIVES/{drive}/{path}\"")
}

pub fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

pub struct DriveMachine {
    tasks: TaskMachine,
    _unmount: Unmount,
    pub directory: tempfile::TempDir,
    _socket_directory: crate::socket_directory::IsolatedSocketDir,
    commands: AtomicU64,
    _memory: Option<crate::small_volume::MemoryVolume>,
}

impl std::ops::Deref for DriveMachine {
    type Target = TaskMachine;

    fn deref(&self) -> &TaskMachine {
        &self.tasks
    }
}

impl std::ops::DerefMut for DriveMachine {
    fn deref_mut(&mut self) -> &mut TaskMachine {
        &mut self.tasks
    }
}

impl DriveMachine {
    pub fn start(case: &mut Case, drives: &[(&str, &str)]) -> DriveMachine {
        DriveMachine::start_with(case, drives, &[], |_| {})
    }

    pub fn start_seeded(
        case: &mut Case,
        drives: &[(&str, &str)],
        seed: impl FnOnce(&ReferenceServer),
    ) -> DriveMachine {
        DriveMachine::start_with(case, drives, &[], seed)
    }

    pub fn start_seeded_in_memory(
        case: &mut Case,
        drives: &[(&str, &str)],
        seed: impl FnOnce(&ReferenceServer),
    ) -> DriveMachine {
        let memory = crate::small_volume::MemoryVolume::attach();
        let directory = match &memory {
            Some(memory) => tempfile::tempdir_in(memory.path()),
            None => tempfile::tempdir(),
        };
        let mut machine = DriveMachine::start_in(
            directory.expect("a temporary directory"),
            case,
            &[],
            drives,
            &[],
            seed,
        );
        machine._memory = memory;
        machine
    }

    pub fn start_seeded_under(
        case: &mut Case,
        parent: &Path,
        drives: &[(&str, &str)],
        seed: impl FnOnce(&ReferenceServer),
    ) -> DriveMachine {
        let directory = tempfile::tempdir_in(parent).expect("a temporary directory");
        DriveMachine::start_in(directory, case, &[], drives, &[], seed)
    }

    pub fn start_with(
        case: &mut Case,
        drives: &[(&str, &str)],
        exclude: &[(&str, &[&str])],
        seed: impl FnOnce(&ReferenceServer),
    ) -> DriveMachine {
        let directory = tempfile::tempdir().expect("a temporary directory");
        DriveMachine::start_in(directory, case, &[], drives, exclude, seed)
    }

    pub fn start_with_arguments(
        case: &mut Case,
        arguments: &[&str],
        drives: &[(&str, &str)],
    ) -> DriveMachine {
        let directory = tempfile::tempdir().expect("a temporary directory");
        DriveMachine::start_in(directory, case, arguments, drives, &[], |_| {})
    }

    pub fn start_unable_to_mount(case: &mut Case) -> DriveMachine {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let socket_directory = crate::socket_directory::isolated();
        let unmount = Unmount::under(directory.path());
        let mut environment = Vec::new();
        if cfg!(target_os = "linux") {
            use std::os::unix::fs::PermissionsExt;
            let programs = directory.path().join("no-fuse");
            std::fs::create_dir(&programs).unwrap();
            let fusermount3 = programs.join("fusermount3");
            std::fs::write(
                &fusermount3,
                "#!/bin/sh\necho \"fusermount3: fuse device not found, try 'modprobe fuse' first\" >&2\nexit 1\n",
            )
            .unwrap();
            std::fs::set_permissions(&fusermount3, std::fs::Permissions::from_mode(0o755)).unwrap();
            environment.push((
                "PATH",
                format!("{}:{}", programs.display(), crate::machine::SYSTEM_PATH),
            ));
        }
        let tasks = TaskMachine::start_with_environment(case, directory.path(), &environment);
        DriveMachine {
            tasks,
            _unmount: unmount,
            directory,
            _socket_directory: socket_directory,
            commands: AtomicU64::new(0),
            _memory: None,
        }
    }

    pub fn start_container(
        case: &mut Case,
        container: crate::tasks::ContainerRun,
        drives: &[(&str, &str)],
        seed: impl FnOnce(&ReferenceServer),
    ) -> DriveMachine {
        let directory = tempfile::tempdir().expect("a temporary directory");
        let socket_directory = crate::socket_directory::isolated();
        let unmount = Unmount::under(directory.path());
        let tasks = TaskMachine::start_container(case, directory.path(), container, drives, seed);
        DriveMachine {
            tasks,
            _unmount: unmount,
            directory,
            _socket_directory: socket_directory,
            commands: AtomicU64::new(0),
            _memory: None,
        }
    }

    fn start_in(
        directory: tempfile::TempDir,
        case: &mut Case,
        arguments: &[&str],
        drives: &[(&str, &str)],
        exclude: &[(&str, &[&str])],
        seed: impl FnOnce(&ReferenceServer),
    ) -> DriveMachine {
        let socket_directory = crate::socket_directory::isolated();
        let unmount = Unmount::under(directory.path());
        let tasks = TaskMachine::start_with_drives(
            case,
            directory.path(),
            arguments,
            drives,
            exclude,
            seed,
        );
        DriveMachine {
            tasks,
            _unmount: unmount,
            directory,
            _socket_directory: socket_directory,
            commands: AtomicU64::new(0),
            _memory: None,
        }
    }

    pub fn mount(&self, drive: &str) -> PathBuf {
        self.tasks
            .root
            .join("sessions")
            .join(crate::tasks::SESSION)
            .join("drives")
            .join(drive)
    }

    pub fn start_command_waiting(&self, cmd: &str, wait_ms: u64) -> String {
        self.issue(json!({ "cmd": cmd, "wait_ms": wait_ms }))
    }

    pub fn start_background(&self, cmd: &str, wait_ms: u64) -> String {
        self.issue(json!({ "cmd": cmd, "wait_ms": wait_ms, "on_wait_expiry": "detach" }))
    }

    fn issue(&self, input: Value) -> String {
        let task = format!("task_{}", self.commands.fetch_add(1, Ordering::SeqCst) + 1);
        self.tasks
            .execute(&task, input, self.tasks.default_policy());
        task
    }

    pub fn start_command(&self, cmd: &str) -> String {
        self.start_command_waiting(cmd, 0)
    }

    pub fn command(&self, cmd: &str) -> Value {
        self.command_within(crate::seams::WAIT_LIMIT, cmd)
    }

    pub fn command_within(&self, limit: Duration, cmd: &str) -> Value {
        let task = self.start_command(cmd);
        self.tasks.report_within(limit, &task, "terminal")
    }

    pub fn applied(&self, message_id: &str) -> Value {
        let report = self.tasks.session_report(message_id);
        assert_eq!(report["status"], "applied", "{report}");
        report
    }

    pub fn output(&self, cmd: &str) -> String {
        let terminal = self.command(cmd);
        let (exit, stdout, _) = outcome(&terminal);
        assert_eq!(exit, 0, "{cmd}: {terminal}");
        stdout.trim_end_matches('\n').to_owned()
    }
}

impl TaskMachine {
    pub fn run_in(&self, session: &str, binding: &str, task_id: &str, cmd: &str) -> Value {
        self.execute_with(
            session,
            binding,
            task_id,
            json!({ "cmd": cmd, "wait_ms": 0 }),
            self.default_policy(),
            None,
        );
        self.terminal(task_id)
    }

    pub fn run(&self, task_id: &str, cmd: &str) -> Value {
        self.run_in(crate::tasks::SESSION, crate::tasks::BINDING, task_id, cmd)
    }
}

pub fn outcome(terminal: &Value) -> (i64, String, Value) {
    let envelope = &terminal["result"];
    (
        envelope["result"]["exit_code"]
            .as_i64()
            .unwrap_or_else(|| panic!("no exit code in {terminal}")),
        envelope["result"]["stdout"]["text"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        envelope["drive_sync"].clone(),
    )
}

pub struct Unmount(pub PathBuf);

impl Unmount {
    pub fn under(directory: &Path) -> Unmount {
        Unmount(directory.canonicalize().expect("the directory exists"))
    }
}

impl Drop for Unmount {
    #[cfg(target_os = "linux")]
    fn drop(&mut self) {
        let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
        for point in mountinfo.lines().filter_map(|line| line.split(' ').nth(4)) {
            if Path::new(point).starts_with(&self.0) {
                let _ = std::process::Command::new("fusermount3")
                    .args(["-u", "-z", point])
                    .status();
            }
        }
    }

    #[cfg(target_os = "macos")]
    fn drop(&mut self) {
        unmount_under(&self.0);
    }
}

#[cfg(target_os = "macos")]
pub fn unmount_under(directory: &Path) {
    let mounted = std::process::Command::new("/sbin/mount")
        .output()
        .map(|output| String::from_utf8_lossy(&output.stdout).into_owned())
        .unwrap_or_default();
    for point in mounted
        .lines()
        .filter_map(|line| line.split(" on ").nth(1))
        .filter_map(|rest| rest.rsplit_once(" (").map(|(point, _)| point))
    {
        if Path::new(point).starts_with(directory) {
            let _ = std::process::Command::new("/sbin/umount")
                .args(["-f", point])
                .status();
        }
    }
}
