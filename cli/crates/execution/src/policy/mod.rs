mod translate;
mod validate;

use std::path::{Path, PathBuf};

use codex_protocol::models::{ManagedFileSystemPermissions, PermissionProfile};
use codex_protocol::permissions::FileSystemPath;
use protocol::tool::{FilesystemAccess, ProtocolError, RejectionCode};
use serde_json::Value;

pub use translate::{DriveMount, SessionDrives, TranslationInputs, translate};
pub use validate::{Network, ValidPolicy, validate};

pub type PolicyRejection = ProtocolError<RejectionCode>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskPermissions {
    profile: PermissionProfile,
    drives_directory: Option<PathBuf>,
    unix_sockets: UnixSockets,
    drive_server_port: Option<u16>,
    open: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnixSockets {
    pub denied: [PathBuf; 3],
    pub own: PathBuf,
}

impl TaskPermissions {
    pub fn admit(
        policy: Option<&Value>,
        inputs: &TranslationInputs,
    ) -> Result<TaskPermissions, PolicyRejection> {
        let policy = validate(policy)?;
        let open = policy.network == Network::Direct
            && policy.rules.get("/") == Some(&FilesystemAccess::ReadWrite)
            && policy
                .rules
                .values()
                .all(|access| *access == FilesystemAccess::ReadWrite);
        Ok(TaskPermissions {
            profile: translate(&policy, inputs)?,
            drives_directory: inputs
                .drives
                .as_ref()
                .map(|drives| drives.directory.clone()),
            unix_sockets: UnixSockets {
                denied: [
                    inputs.state_root.clone(),
                    inputs.socket_directory.clone(),
                    inputs.task_directories.clone(),
                ],
                own: inputs.task_temporary_directory.clone(),
            },
            drive_server_port: inputs.drive_server_port,
            open,
        })
    }

    pub fn is_open(&self) -> bool {
        self.open
    }

    pub fn profile(&self) -> &PermissionProfile {
        &self.profile
    }

    pub fn drives_directory(&self) -> Option<&Path> {
        self.drives_directory.as_deref()
    }

    pub fn unix_sockets(&self) -> &UnixSockets {
        &self.unix_sockets
    }

    pub fn drive_server_port(&self) -> Option<u16> {
        self.drive_server_port
    }

    pub fn without(&self, paths: &[PathBuf]) -> TaskPermissions {
        let mut profile = self.profile.clone();
        if let PermissionProfile::Managed {
            file_system: ManagedFileSystemPermissions::Restricted { entries, .. },
            ..
        } = &mut profile
        {
            entries.retain(|entry| match &entry.path {
                FileSystemPath::Path { path } => path.to_abs_path().is_ok_and(|path| {
                    !paths
                        .iter()
                        .any(|left_out| path.as_path().starts_with(left_out))
                }),
                _ => true,
            });
        }
        TaskPermissions {
            profile,
            drives_directory: self.drives_directory.clone(),
            unix_sockets: self.unix_sockets.clone(),
            drive_server_port: self.drive_server_port,
            open: self.open,
        }
    }
}
