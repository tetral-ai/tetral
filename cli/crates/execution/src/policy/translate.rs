use std::path::{Path, PathBuf};

use codex_protocol::models::{ManagedFileSystemPermissions, PermissionProfile};
use codex_protocol::permissions::{
    FileSystemAccessMode, FileSystemPath, FileSystemSandboxEntry, FileSystemSpecialPath,
    NetworkSandboxPolicy, PROTECTED_METADATA_PATH_NAMES,
};
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_path_uri::PathUri;
use protocol::connection::DriveAccess;
use protocol::tool::{FilesystemAccess, RejectionCode};

use super::PolicyRejection;
use super::validate::{Network, ValidPolicy};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TranslationInputs {
    pub state_root: PathBuf,
    pub socket_directory: PathBuf,
    pub task_directories: PathBuf,
    pub task_temporary_directory: PathBuf,
    pub drives: Option<SessionDrives>,
    pub drive_server_port: Option<u16>,
    pub trusted_programs: Vec<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionDrives {
    pub directory: PathBuf,
    pub mounts: Vec<DriveMount>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DriveMount {
    pub path: PathBuf,
    pub access: DriveAccess,
}

const READ_ONLY_METADATA_NAME: &str = ".git";

pub fn translate(
    policy: &ValidPolicy,
    inputs: &TranslationInputs,
) -> Result<PermissionProfile, PolicyRejection> {
    let protected: Vec<&Path> = [
        inputs.state_root.as_path(),
        inputs.socket_directory.as_path(),
        inputs.task_directories.as_path(),
    ]
    .into_iter()
    .chain(inputs.trusted_programs.iter().map(PathBuf::as_path))
    .collect();
    let reachable = |path: &Path| {
        !protected
            .iter()
            .any(|protected| path.starts_with(protected))
    };

    let mut entries = vec![FileSystemSandboxEntry::new(
        FileSystemPath::Special {
            value: FileSystemSpecialPath::Minimal,
        },
        FileSystemAccessMode::Read,
    )];
    for (path, access) in &policy.rules {
        let path = Path::new(path);
        if reachable(path) {
            entries.push(entry(path, mode(*access), false)?);
        }
    }
    for (path, access) in &policy.rules {
        if *access != FilesystemAccess::ReadWrite {
            continue;
        }
        for name in PROTECTED_METADATA_PATH_NAMES
            .iter()
            .filter(|name| **name != READ_ONLY_METADATA_NAME)
        {
            let metadata = Path::new(path).join(name);
            let has_own_rule = metadata
                .to_str()
                .is_some_and(|metadata| policy.rules.contains_key(metadata));
            if !has_own_rule && reachable(&metadata) {
                entries.push(entry(&metadata, FileSystemAccessMode::Write, true)?);
            }
        }
    }

    entries.push(entry(
        &inputs.state_root,
        FileSystemAccessMode::Read,
        false,
    )?);
    for path in [
        &inputs.state_root.join(state::paths::CREDENTIAL_DIRECTORY),
        &inputs.state_root.join(state::paths::RUN),
        &inputs.socket_directory,
        &inputs.task_directories,
    ] {
        entries.push(entry(path, FileSystemAccessMode::Deny, false)?);
    }
    if let Some(drives) = &inputs.drives {
        let writes_allowed = policy
            .rules
            .values()
            .any(|access| *access == FilesystemAccess::ReadWrite);
        for mount in &drives.mounts {
            if writes_allowed && mount.access == DriveAccess::ReadWrite {
                writable(&mut entries, &mount.path)?;
            } else {
                entries.push(entry(&mount.path, FileSystemAccessMode::Read, false)?);
            }
        }
    }
    writable(&mut entries, &inputs.task_temporary_directory)?;
    for program in &inputs.trusted_programs {
        entries.push(entry(program, FileSystemAccessMode::Read, false)?);
    }

    let network = match policy.network {
        Network::Disabled => NetworkSandboxPolicy::Restricted,
        Network::Direct => NetworkSandboxPolicy::Enabled,
    };
    Ok(PermissionProfile::Managed {
        file_system: ManagedFileSystemPermissions::Restricted {
            entries,
            glob_scan_max_depth: None,
        },
        network,
    })
}

fn writable(entries: &mut Vec<FileSystemSandboxEntry>, path: &Path) -> Result<(), PolicyRejection> {
    entries.push(entry(path, FileSystemAccessMode::Write, false)?);
    for name in PROTECTED_METADATA_PATH_NAMES {
        entries.push(entry(&path.join(name), FileSystemAccessMode::Write, true)?);
    }
    Ok(())
}

fn mode(access: FilesystemAccess) -> FileSystemAccessMode {
    match access {
        FilesystemAccess::Deny => FileSystemAccessMode::Deny,
        FilesystemAccess::Read => FileSystemAccessMode::Read,
        FilesystemAccess::ReadWrite => FileSystemAccessMode::Write,
    }
}

fn entry(
    path: &Path,
    access: FileSystemAccessMode,
    skip_missing: bool,
) -> Result<FileSystemSandboxEntry, PolicyRejection> {
    let path = AbsolutePathBuf::from_absolute_path(path).map_err(|_| PolicyRejection {
        code: RejectionCode::UnsupportedPolicy,
        message: "sandbox_policy holds a path that the isolation cannot express".to_owned(),
    })?;
    let path = FileSystemPath::Path {
        path: PathUri::from_abs_path(&path),
    };
    Ok(if skip_missing {
        FileSystemSandboxEntry::skip_missing_path(path, access)
    } else {
        FileSystemSandboxEntry::new(path, access)
    })
}
