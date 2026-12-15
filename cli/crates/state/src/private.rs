use std::fmt;
use std::fs::{FileType, Metadata};
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};

use rustix::fs::{Mode, OFlags};

use crate::files::IoFailure;
use crate::paths::{self, StateRoot};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unsafe {
    NotUtf8,
    SymbolicLink,
    OtherOwner,
    NotDirectory,
    NotRegularFile,
    NotSocket,
    OpenToOthers,
    Mode { expected: u32, found: u32 },
}

impl fmt::Display for Unsafe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Unsafe::NotUtf8 => f.write_str("is not UTF-8"),
            Unsafe::SymbolicLink => f.write_str("is a symbolic link"),
            Unsafe::OtherOwner => f.write_str("is owned by another user"),
            Unsafe::NotDirectory => f.write_str("is not a directory"),
            Unsafe::NotRegularFile => f.write_str("is not a regular file"),
            Unsafe::NotSocket => f.write_str("is not a socket"),
            Unsafe::OpenToOthers => f.write_str("has permission bits for group or others"),
            Unsafe::Mode { expected, found } => {
                write!(f, "has mode {found:04o}, not {expected:04o}")
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CheckError {
    #[error("{}", unsafe_path_message(path, reason))]
    Unsafe { path: PathBuf, reason: Unsafe },
    #[error(transparent)]
    Io(#[from] IoFailure),
}

fn unsafe_path_message(path: &Path, reason: &Unsafe) -> String {
    if *reason == Unsafe::NotUtf8 {
        "the state root path is not UTF-8".to_owned()
    } else {
        format!("{} {reason}", path.display())
    }
}

pub fn check_root_utf8(root: &StateRoot) -> Result<(), CheckError> {
    check_canonical_root_utf8(root.path())?;
    let resolved = root
        .resolved_for_creation()
        .map_err(|error| IoFailure::new(root.path(), error))?;
    check_canonical_root_utf8(&resolved)
}

pub fn check_canonical_root_utf8(root: &Path) -> Result<(), CheckError> {
    root.to_str().map(|_| ()).ok_or_else(|| CheckError::Unsafe {
        path: root.to_path_buf(),
        reason: Unsafe::NotUtf8,
    })
}

#[derive(Clone, Copy)]
enum Kind {
    Directory,
    RegularFile,
    Socket,
}

#[derive(Clone, Copy)]
enum Permissions {
    Private,
    Exactly(u32),
}

pub fn check_root(root: &StateRoot) -> Result<(), CheckError> {
    check_canonical_root_utf8(root.path())?;
    let exists = check(root.path(), Kind::Directory, Permissions::Private)?;
    check_root_utf8(root)?;
    if !exists {
        return Ok(());
    }
    check(
        &root.join(paths::RUN),
        Kind::Directory,
        Permissions::Private,
    )?;
    check_credentials(root)?;
    for file in [paths::LOCK, paths::CONFIG] {
        check(&root.join(file), Kind::RegularFile, Permissions::Private)?;
    }
    check_socket(root)?;
    Ok(())
}

pub fn check_credentials(root: &StateRoot) -> Result<(), CheckError> {
    check(
        &root.join(paths::CREDENTIAL_DIRECTORY),
        Kind::Directory,
        Permissions::Private,
    )?;
    for file in [paths::CREDENTIALS, paths::LEGACY_CREDENTIALS] {
        check(&root.join(file), Kind::RegularFile, Permissions::Private)?;
    }
    Ok(())
}

pub fn check_socket(root: &StateRoot) -> Result<Option<PathBuf>, CheckError> {
    let socket = paths::socket_path(root).map_err(|error| IoFailure::new(root.path(), error))?;
    let directory = paths::socket_dir();
    check_socket_paths(socket, &directory)
}

#[cfg(feature = "test-seams")]
pub fn check_socket_in(
    root: &StateRoot,
    context: &paths::TestSocketContext,
) -> Result<Option<PathBuf>, CheckError> {
    let socket = context
        .socket_path(root)
        .map_err(|error| IoFailure::new(root.path(), error))?;
    check_socket_paths(socket, &context.socket_dir())
}

fn check_socket_paths(
    socket: Option<PathBuf>,
    directory: &Path,
) -> Result<Option<PathBuf>, CheckError> {
    if check(directory, Kind::Directory, Permissions::Exactly(0o700))?
        && let Some(socket) = &socket
    {
        check(socket, Kind::Socket, Permissions::Exactly(0o600))?;
    }
    Ok(socket)
}

pub fn create_socket_dir() -> Result<(), CheckError> {
    let directory = paths::socket_dir();
    match rustix::fs::mkdir(&directory, Mode::from_raw_mode(0o700)) {
        Ok(()) => {
            let created = rustix::fs::open(
                &directory,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
                Mode::empty(),
            )
            .map_err(|error| IoFailure::new(&directory, error))?;
            rustix::fs::fchmod(&created, Mode::from_raw_mode(0o700))
                .map_err(|error| IoFailure::new(&directory, error))?;
        }
        Err(rustix::io::Errno::EXIST) => {}
        Err(error) => return Err(IoFailure::new(&directory, error).into()),
    }
    check(&directory, Kind::Directory, Permissions::Exactly(0o700))?;
    Ok(())
}

fn check(path: &Path, kind: Kind, permissions: Permissions) -> Result<bool, CheckError> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(IoFailure::new(path, error).into()),
    };
    match reason(&metadata, kind, permissions) {
        None => Ok(true),
        Some(reason) => Err(CheckError::Unsafe {
            path: path.to_path_buf(),
            reason,
        }),
    }
}

fn reason(metadata: &Metadata, kind: Kind, permissions: Permissions) -> Option<Unsafe> {
    let file_type: FileType = metadata.file_type();
    if file_type.is_symlink() {
        return Some(Unsafe::SymbolicLink);
    }
    if metadata.uid() != rustix::process::geteuid().as_raw() {
        return Some(Unsafe::OtherOwner);
    }
    match kind {
        Kind::Directory if !file_type.is_dir() => return Some(Unsafe::NotDirectory),
        Kind::RegularFile if !file_type.is_file() => return Some(Unsafe::NotRegularFile),
        Kind::Socket if !file_type.is_socket() => return Some(Unsafe::NotSocket),
        _ => {}
    }
    let mode = metadata.mode() & 0o7777;
    match permissions {
        Permissions::Private if mode & 0o077 != 0 => Some(Unsafe::OpenToOthers),
        Permissions::Exactly(expected) if mode != expected => Some(Unsafe::Mode {
            expected,
            found: mode,
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::fs;
    use std::os::unix::ffi::OsStringExt;
    use std::os::unix::fs::symlink;

    use super::*;

    #[test]
    fn root_encoding_is_checked_before_any_missing_directory_is_created() {
        let base = tempfile::tempdir().unwrap();
        let non_utf8 = base.path().join(OsString::from_vec(b"root-\xff".to_vec()));
        let rows = vec![non_utf8.clone(), non_utf8.join("missing")];
        #[cfg(target_os = "linux")]
        let rows = {
            fs::create_dir(&non_utf8).unwrap();
            let link = base.path().join("alias");
            symlink(&non_utf8, &link).unwrap();
            let mut rows = rows;
            rows.extend([link.clone(), link.join("missing/child")]);
            rows
        };
        for path in rows {
            let root = StateRoot::new(path.as_os_str()).unwrap();
            let error = check_root_utf8(&root).unwrap_err();
            assert!(matches!(
                error,
                CheckError::Unsafe {
                    reason: Unsafe::NotUtf8,
                    ..
                }
            ));
            assert_eq!(error.to_string(), "the state root path is not UTF-8");
        }
        assert!(!non_utf8.join("missing").exists());
    }

    #[test]
    fn missing_root_resolution_keeps_filesystem_symlinks_and_parent_components() {
        let names = [
            OsString::from("target"),
            #[cfg(target_os = "linux")]
            OsString::from_vec(b"root-\xff".to_vec()),
        ];
        for name in names {
            check_missing_root_resolution(name);
        }
    }

    fn check_missing_root_resolution(name: OsString) {
        let base = tempfile::tempdir().unwrap();
        let canonical_base = base.path().canonicalize().unwrap();
        let target = base.path().join(&name);
        fs::create_dir_all(target.join("child")).unwrap();
        let alias = base.path().join("alias");
        symlink(target.join("child"), &alias).unwrap();

        let inside = StateRoot::new(alias.join("../missing").as_os_str()).unwrap();
        assert_eq!(
            inside.resolved_for_creation().unwrap(),
            canonical_base.join(&name).join("missing")
        );
        let outside = StateRoot::new(alias.join("../../missing").as_os_str()).unwrap();
        check_root_utf8(&outside).unwrap();
        assert_eq!(
            outside.resolved_for_creation().unwrap(),
            canonical_base.join("missing")
        );

        let reentered =
            StateRoot::new(base.path().join("missing/../alias/../new").as_os_str()).unwrap();
        assert_eq!(
            reentered.resolved_for_creation().unwrap(),
            canonical_base.join(&name).join("new")
        );
        for root in [&inside, &reentered] {
            if name.to_str().is_some() {
                check_root_utf8(root).unwrap();
            } else {
                assert!(matches!(
                    check_root_utf8(root),
                    Err(CheckError::Unsafe {
                        reason: Unsafe::NotUtf8,
                        ..
                    })
                ));
            }
        }
        assert!(!base.path().join("missing").exists());
        assert!(!target.join("missing").exists());
        assert!(!target.join("new").exists());
    }

    #[test]
    fn a_dangling_root_link_keeps_its_existing_unsafe_path_refusal() {
        let base = tempfile::tempdir().unwrap();
        let link = base.path().join("root");
        symlink(base.path().join("missing"), &link).unwrap();
        let root = StateRoot::new(link.as_os_str()).unwrap();
        assert!(matches!(
            check_root(&root),
            Err(CheckError::Unsafe {
                reason: Unsafe::SymbolicLink,
                ..
            })
        ));
        assert!(!base.path().join("missing").exists());
    }
}
