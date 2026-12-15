use std::ffi::OsStr;
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use sha2::{Digest, Sha256};

pub const ROOT_VARIABLE: &str = "TETRAL_HOME";
pub const DEFAULT_ROOT: &str = ".tetral";

pub const CONFIG: &str = "config.toml";
pub const CREDENTIALS: &str = "credentials/credentials.json";
pub const CREDENTIAL_DIRECTORY: &str = "credentials";
pub const LEGACY_CREDENTIALS: &str = "credentials.json";
pub const RUN: &str = "run";
pub const LOCK: &str = "run/app-server.lock";
pub const LOGS: &str = "logs";
pub const SESSIONS: &str = "sessions";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StateRoot(PathBuf);

impl StateRoot {
    pub fn from_environment() -> Result<StateRoot, &'static str> {
        if let Some(root) = std::env::var_os(ROOT_VARIABLE) {
            return StateRoot::new(&root).ok_or("TETRAL_HOME must name an absolute path");
        }
        let home = std::env::var_os("HOME")
            .and_then(|home| StateRoot::new(&home))
            .ok_or("HOME must name an absolute path when TETRAL_HOME is unset")?;
        Ok(StateRoot(home.0.join(DEFAULT_ROOT)))
    }

    pub fn new(value: &OsStr) -> Option<StateRoot> {
        value
            .as_bytes()
            .starts_with(b"/")
            .then(|| StateRoot(Path::new(value).components().collect()))
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    pub fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    pub fn canonical(&self) -> io::Result<Option<PathBuf>> {
        match self.0.canonicalize() {
            Ok(path) => Ok(Some(path)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn resolved_for_creation(&self) -> io::Result<PathBuf> {
        let mut resolved = PathBuf::new();
        let mut missing = 0_usize;
        for component in self.0.components() {
            if missing > 0 {
                match component {
                    Component::ParentDir => {
                        resolved.pop();
                        missing -= 1;
                    }
                    Component::Normal(name) => {
                        resolved.push(name);
                        missing += 1;
                    }
                    _ => {}
                }
                continue;
            }
            resolved.push(component.as_os_str());
            match resolved.canonicalize() {
                Ok(path) => resolved = path,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    match std::fs::symlink_metadata(&resolved) {
                        Err(missing_error) if missing_error.kind() == io::ErrorKind::NotFound => {
                            missing = 1;
                        }
                        _ => return Err(error),
                    }
                }
                Err(error) => return Err(error),
            }
        }
        Ok(resolved)
    }
}

pub fn session_directory(root: &Path, session_id: &str) -> PathBuf {
    root.join(SESSIONS).join(session_id)
}

#[cfg(target_os = "linux")]
const SOCKET_PARENT: &str = "/tmp";
#[cfg(target_os = "macos")]
const SOCKET_PARENT: &str = "/private/tmp";

pub fn socket_dir() -> PathBuf {
    #[cfg(feature = "test-seams")]
    if let Some(parent) = std::env::var_os(TEST_SOCKET_PARENT_VARIABLE) {
        return TestSocketContext::new(Path::new(&parent))
            .expect("the test socket parent must be an existing absolute directory")
            .socket_dir();
    }
    socket_dir_of(rustix::process::getuid().as_raw())
}

fn socket_dir_of(uid: u32) -> PathBuf {
    PathBuf::from(format!("{SOCKET_PARENT}/tetral-sock-{uid}"))
}

const SOCKET_NAME_DIGEST_BYTES: usize = 8;

pub fn socket_path(root: &StateRoot) -> io::Result<Option<PathBuf>> {
    socket_path_in(root, &socket_dir())
}

fn socket_path_in(root: &StateRoot, directory: &Path) -> io::Result<Option<PathBuf>> {
    let Some(canonical) = root.canonical()? else {
        return Ok(None);
    };
    Ok(Some(socket_path_under(
        directory,
        canonical.as_os_str().as_bytes(),
    )))
}

#[cfg(test)]
fn socket_path_of(uid: u32, canonical: &[u8]) -> PathBuf {
    socket_path_under(&socket_dir_of(uid), canonical)
}

fn socket_path_under(directory: &Path, canonical: &[u8]) -> PathBuf {
    let digest = Sha256::digest(canonical);
    let name: String = digest[..SOCKET_NAME_DIGEST_BYTES]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    directory.join(format!("{name}.sock"))
}

#[cfg(feature = "test-seams")]
pub const TEST_SOCKET_PARENT_VARIABLE: &str = "TETRAL_TEST_SOCKET_PARENT";

#[cfg(feature = "test-seams")]
#[derive(Debug, Clone)]
pub struct TestSocketContext {
    parent: PathBuf,
}

#[cfg(feature = "test-seams")]
impl TestSocketContext {
    pub fn new(parent: &Path) -> io::Result<Self> {
        if !parent.is_absolute() || !parent.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the test socket parent must be an existing absolute directory",
            ));
        }
        let parent = parent.canonicalize()?;
        if parent.as_os_str().len() + "/tetral-sock-4294967295/0000000000000000.sock".len() >= 104 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "the test socket parent is too long",
            ));
        }
        Ok(Self { parent })
    }

    pub fn parent(&self) -> &Path {
        &self.parent
    }

    pub fn socket_dir(&self) -> PathBuf {
        self.parent.join(format!(
            "tetral-sock-{}",
            rustix::process::getuid().as_raw()
        ))
    }

    pub fn socket_path(&self, root: &StateRoot) -> io::Result<Option<PathBuf>> {
        socket_path_in(root, &self.socket_dir())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_socket_path_does_not_grow_with_the_root_or_the_user_id() {
        let root = format!("/{}", "r".repeat(3_999));
        assert_eq!(root.len(), 4_000);
        let path = socket_path_of(4_294_967_294, root.as_bytes());
        assert_eq!(
            path,
            PathBuf::from(format!(
                "{SOCKET_PARENT}/tetral-sock-4294967294/3182798be1f1fbe1.sock"
            ))
        );
        let length = path.as_os_str().len();
        assert_eq!(length, if cfg!(target_os = "linux") { 49 } else { 57 });
        assert!(length <= 57);
    }
}
