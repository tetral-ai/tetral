use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::Write;
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::ExitCode;

use rustix::io::FdFlags;
use serde_json::json;

use super::DirectoryError;
use crate::isolation::{ENVIRONMENT_DESCRIPTOR, PASSED_DESCRIPTOR, START_DESCRIPTOR};

pub const KIND: &str = "exec";

const NOT_STARTED: &str = "process could not start";

pub fn arguments(directory: &Path, shell: &str, cmd: &str) -> Vec<OsString> {
    vec![
        super::ENTRY.into(),
        KIND.into(),
        directory.into(),
        shell.into(),
        "-c".into(),
        cmd.into(),
    ]
}

pub(super) fn run(arguments: &[OsString]) -> ExitCode {
    let [directory, program, command_arguments @ ..] = arguments else {
        return ExitCode::FAILURE;
    };
    let (status, start) = unsafe {
        (
            OwnedFd::from_raw_fd(PASSED_DESCRIPTOR),
            OwnedFd::from_raw_fd(START_DESCRIPTOR),
        )
    };
    let failure = launch(
        &status,
        &start,
        Path::new(directory),
        program,
        command_arguments,
    );
    if let Some(failure) = failure {
        let mut status = File::from(status);
        let _ = status.write_all(failure.to_string().as_bytes());
    }
    ExitCode::FAILURE
}

fn launch(
    status: &OwnedFd,
    start: &OwnedFd,
    directory: &Path,
    program: &OsStr,
    arguments: &[OsString],
) -> Option<serde_json::Value> {
    let environment_file = unsafe { File::from_raw_fd(ENVIRONMENT_DESCRIPTOR) };
    let environment =
        serde_json::from_reader::<_, std::collections::HashMap<String, String>>(environment_file);
    let Ok(environment) = environment else {
        return Some(not_started());
    };
    let directory_failure = |error: DirectoryError| match error {
        DirectoryError::Other => not_started(),
        error => serde_json::to_value(error.tool_error(directory)).unwrap_or_default(),
    };
    if let Err(error) = super::check_directory(directory) {
        return Some(directory_failure(error));
    }
    state::seams::barrier_blocking("task.launch");
    if let Err(error) = super::enter_directory(directory) {
        return Some(directory_failure(error));
    }
    #[cfg(target_os = "linux")]
    if rustix::process::getpgrp() != rustix::process::getpid()
        && rustix::process::setpgid(None, None).is_err()
    {
        return Some(not_started());
    }
    for descriptor in [status, start] {
        if rustix::io::fcntl_setfd(descriptor, FdFlags::CLOEXEC).is_err() {
            return Some(not_started());
        }
    }
    let mut command = std::process::Command::new(program);
    command.args(arguments).env_clear().envs(environment);
    if let Some((name, _)) = state::seams::harness_variable() {
        command.env_remove(name);
    }
    if rustix::io::write(status, super::STARTED).is_err() {
        return Some(not_started());
    }
    match super::wait_for_start(start) {
        Ok(true) => {}
        Ok(false) => return None,
        Err(_) => return Some(not_started()),
    }
    let _ = command.exec();
    Some(not_started())
}

fn not_started() -> serde_json::Value {
    json!({"kind": "exec_spawn_failed", "message": NOT_STARTED, "path": null})
}
