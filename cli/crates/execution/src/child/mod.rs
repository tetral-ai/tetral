pub mod edit;
pub mod exec;
pub mod view_image;

use std::ffi::OsString;
use std::io::{Read, Write};
use std::os::fd::{FromRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use protocol::tool::{HelperEnvelope, HelperStatus, HelperTool, Object, ToolError, ToolResult};
use rustix::io::Errno;
use serde::{Deserialize, Serialize};

use crate::exec::tool_error;
use crate::isolation::{PASSED_DESCRIPTOR, START_DESCRIPTOR};

pub const ENTRY: &str = "__tetral-task";

pub const STARTED: &[u8] = b"\n";

const FILE_TOOL_STARTED: &str = "file_tool.started";

const REQUEST_MAX_BYTES: usize =
    protocol::tool::limits::TOOL_INPUT_JSON_BYTES + protocol::tool::limits::METADATA_JSON_BYTES;

pub fn run(arguments: &[OsString]) -> ExitCode {
    match arguments.split_first() {
        Some((kind, rest)) if kind == exec::KIND => exec::run(rest),
        Some((kind, [])) if kind == edit::KIND => run_file_tool(HelperTool::Edit, edit::run),
        Some((kind, [])) if kind == view_image::KIND => {
            run_file_tool(HelperTool::ViewImage, view_image::run)
        }
        _ => ExitCode::FAILURE,
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct FileRequest {
    pub cwd: PathBuf,
    pub input: serde_json::Value,
}

pub fn file_tool_arguments(kind: &str) -> Vec<OsString> {
    vec![ENTRY.into(), kind.into()]
}

fn run_file_tool(
    kind: HelperTool,
    tool: fn(&Path, serde_json::Value) -> Option<Result<ToolResult, ToolError>>,
) -> ExitCode {
    let (status, start) = unsafe {
        (
            OwnedFd::from_raw_fd(PASSED_DESCRIPTOR),
            OwnedFd::from_raw_fd(START_DESCRIPTOR),
        )
    };
    if rustix::io::write(&status, STARTED).is_err() {
        return ExitCode::FAILURE;
    }
    drop(status);
    state::seams::barrier_blocking(FILE_TOOL_STARTED);
    if !matches!(wait_for_start(&start), Ok(true)) {
        return ExitCode::FAILURE;
    }
    drop(start);
    let mut request = Vec::new();
    let read = std::io::stdin()
        .take(REQUEST_MAX_BYTES as u64 + 1)
        .read_to_end(&mut request);
    if read.is_err() || request.len() > REQUEST_MAX_BYTES {
        return ExitCode::FAILURE;
    }
    let Ok(request) = serde_json::from_slice::<FileRequest>(&request) else {
        return ExitCode::FAILURE;
    };
    let Some(result) = tool(&request.cwd, request.input) else {
        return ExitCode::FAILURE;
    };
    let envelope = match result {
        Ok(result) => HelperEnvelope {
            tool: kind,
            status: HelperStatus::Success,
            truncated: false,
            error: None,
            result,
            metrics: None,
            drive_sync: None,
        },
        Err(error) => failed(kind, error),
    };
    let mut stdout = std::io::stdout().lock();
    match stdout
        .write_all(&protocol::encode(&envelope))
        .and_then(|()| stdout.flush())
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

fn wait_for_start(start: &OwnedFd) -> rustix::io::Result<bool> {
    let mut byte = [0; 1];
    loop {
        match rustix::io::read(start, &mut byte) {
            Ok(read) => return Ok(read == 1),
            Err(Errno::INTR) => {}
            Err(error) => return Err(error),
        }
    }
}

pub fn failed(tool: HelperTool, error: ToolError) -> HelperEnvelope {
    HelperEnvelope {
        tool,
        status: HelperStatus::Error,
        truncated: false,
        error: Some(error),
        result: ToolResult::Object(Object::new()),
        metrics: None,
        drive_sync: None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DirectoryError {
    NotFound,
    NotDirectory,
    Inaccessible,
    Other,
}

impl DirectoryError {
    fn of(errno: Errno) -> DirectoryError {
        match errno {
            Errno::NOENT | Errno::NOTDIR => DirectoryError::NotFound,
            Errno::ACCESS | Errno::PERM => DirectoryError::Inaccessible,
            _ => DirectoryError::Other,
        }
    }

    fn tool_error(self, directory: &Path) -> ToolError {
        let (kind, message) = match self {
            DirectoryError::NotFound => ("cwd_not_found", "cwd does not exist"),
            DirectoryError::NotDirectory => ("cwd_not_directory", "cwd is not a directory"),
            DirectoryError::Inaccessible | DirectoryError::Other => {
                ("cwd_inaccessible", "cwd is not accessible")
            }
        };
        tool_error(kind, message, Some(directory.display().to_string()))
    }
}

fn check_directory(directory: &Path) -> Result<(), DirectoryError> {
    let stat = rustix::fs::stat(directory).map_err(DirectoryError::of)?;
    if rustix::fs::FileType::from_raw_mode(stat.st_mode).is_dir() {
        Ok(())
    } else {
        Err(DirectoryError::NotDirectory)
    }
}

fn enter_directory(directory: &Path) -> Result<(), DirectoryError> {
    rustix::process::chdir(directory).map_err(DirectoryError::of)
}

fn resolve(cwd: &Path, path: &str) -> Result<PathBuf, ToolError> {
    let path = Path::new(path);
    if path.is_absolute() {
        return Ok(path.to_path_buf());
    }
    check_directory(cwd)
        .and_then(|()| enter_directory(cwd))
        .map_err(|error| error.tool_error(cwd))?;
    Ok(cwd.join(path))
}
