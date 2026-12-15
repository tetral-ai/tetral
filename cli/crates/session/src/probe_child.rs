use std::ffi::OsStr;
use std::io::{self, Read};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use protocol::connection::{PreparationError, PreparationErrorCode};
use rustix::fs::{CWD, Mode, OFlags};
use serde::{Deserialize, Serialize};

pub const PROBE_NAME: &str = "tetral-cwd-probe";

const CANONICAL_PATH_NOT_UTF8: &str = "the working directory's canonical path is not UTF-8";

pub const INPUT_MAX_BYTES: u64 = 131_072;

pub fn read_input(reader: impl Read, max_bytes: u64) -> Vec<u8> {
    let mut input = Vec::new();
    let _ = reader.take(max_bytes).read_to_end(&mut input);
    input
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Input {
    pub cwd: String,
    pub create_cwd: bool,
    #[serde(default)]
    pub validate_only: bool,
    pub state_root: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Output {
    Entered { cwd: String },
    Failed { error: PreparationError },
}

pub fn run(input: &[u8]) -> Vec<u8> {
    let output = match serde_json::from_slice::<Input>(input) {
        Ok(input) => {
            let result = if input.validate_only {
                validate(&input)
            } else {
                check(&input)
            };
            match result {
                Ok(cwd) => match cwd.into_os_string().into_string() {
                    Ok(cwd) => Output::Entered { cwd },
                    Err(_) => Output::Failed {
                        error: PreparationError {
                            code: PreparationErrorCode::CwdInaccessible,
                            message: CANONICAL_PATH_NOT_UTF8.to_owned(),
                        },
                    },
                },
                Err(error) => Output::Failed { error },
            }
        }
        Err(error) => Output::Failed {
            error: PreparationError::new(
                PreparationErrorCode::InvalidInput,
                Some(&error.to_string()),
            ),
        },
    };
    let mut line = serde_json::to_vec(&output).expect("the output encodes");
    line.push(b'\n');
    line
}

fn validate(input: &Input) -> Result<PathBuf, PreparationError> {
    let path = resolved(Path::new(&input.cwd));
    if path.starts_with(&input.state_root) {
        return Err(failure(PreparationErrorCode::CwdForbidden, None));
    }
    Ok(path)
}

fn check(input: &Input) -> Result<PathBuf, PreparationError> {
    let resolved = match std::fs::canonicalize(&input.cwd) {
        Err(error) if error.kind() == io::ErrorKind::NotFound && input.create_cwd => {
            create_missing(Path::new(&input.cwd), Path::new(&input.state_root))?;
            std::fs::canonicalize(&input.cwd).map_err(|error| resolution(&error))?
        }
        resolved => resolved.map_err(|error| resolution(&error))?,
    };
    if resolved.starts_with(&input.state_root) {
        return Err(failure(PreparationErrorCode::CwdForbidden, None));
    }
    let metadata = std::fs::metadata(&resolved).map_err(|error| resolution(&error))?;
    if !metadata.is_dir() {
        return Err(failure(PreparationErrorCode::CwdNotDirectory, None));
    }
    std::env::set_current_dir(&resolved).map_err(|error| match error.raw_os_error() {
        Some(code) if code == libc_eacces() || code == libc_eperm() => {
            failure(PreparationErrorCode::CwdInaccessible, Some(&error))
        }
        _ => resolution(&error),
    })?;
    Ok(resolved)
}

fn create_missing(target: &Path, state_root: &Path) -> Result<(), PreparationError> {
    let mut missing = Vec::new();
    let mut ancestor = target;
    let resolved = loop {
        match std::fs::canonicalize(ancestor) {
            Ok(resolved) => break resolved,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(resolution(&error)),
        }
        let (Some(parent), Some(name)) = (ancestor.parent(), ancestor.file_name()) else {
            return Err(failure(PreparationErrorCode::CwdNotFound, None));
        };
        missing.push(name.to_owned());
        ancestor = parent;
    };
    if resolved.starts_with(state_root) {
        return Err(failure(PreparationErrorCode::CwdForbidden, None));
    }
    #[cfg(target_os = "linux")]
    let directory_access = OFlags::PATH;
    #[cfg(not(target_os = "linux"))]
    let directory_access = OFlags::RDONLY;
    let directory_flags = OFlags::DIRECTORY | directory_access | OFlags::CLOEXEC;
    let mut directory = rustix::fs::openat(CWD, &resolved, directory_flags, Mode::empty())
        .map_err(|errno| resolution(&io::Error::from(errno)))?;
    for name in missing.iter().rev() {
        match rustix::fs::mkdirat(&directory, name.as_os_str(), Mode::from_raw_mode(0o777)) {
            Ok(()) | Err(rustix::io::Errno::EXIST) => {}
            Err(errno) => return Err(creation(&io::Error::from(errno))),
        }
        directory = rustix::fs::openat(
            &directory,
            name.as_os_str(),
            directory_flags | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(|errno| creation(&io::Error::from(errno)))?;
    }
    Ok(())
}

fn resolved(path: &Path) -> PathBuf {
    let mut remaining = Vec::new();
    let mut ancestor = path;
    loop {
        if let Ok(resolved) = std::fs::canonicalize(ancestor) {
            return remaining
                .iter()
                .rev()
                .fold(resolved, |path, name| path.join(name));
        }
        match (ancestor.parent(), ancestor.file_name()) {
            (Some(parent), Some(name)) => {
                remaining.push(name.to_owned());
                ancestor = parent;
            }
            _ => return lexical(path),
        }
    }
}

pub fn lexical(path: &Path) -> PathBuf {
    let mut normal = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normal.pop();
            }
            other => normal.push(other.as_os_str()),
        }
    }
    normal
}

fn resolution(error: &io::Error) -> PreparationError {
    match error.raw_os_error() {
        Some(code) if code == libc_eacces() => {
            failure(PreparationErrorCode::CwdInaccessible, Some(error))
        }
        _ => failure(PreparationErrorCode::CwdNotFound, Some(error)),
    }
}

fn creation(error: &io::Error) -> PreparationError {
    match error.raw_os_error() {
        Some(code) if code == libc_eacces() || code == libc_eperm() => {
            failure(PreparationErrorCode::CwdInaccessible, Some(error))
        }
        _ => failure(PreparationErrorCode::CwdNotFound, Some(error)),
    }
}

fn failure(code: PreparationErrorCode, cause: Option<&io::Error>) -> PreparationError {
    PreparationError::new(code, cause.map(io::Error::to_string).as_deref())
}

fn libc_eacces() -> i32 {
    rustix::io::Errno::ACCESS.raw_os_error()
}

fn libc_eperm() -> i32 {
    rustix::io::Errno::PERM.raw_os_error()
}

pub fn is_probe(argv0: &OsStr) -> bool {
    Path::new(argv0)
        .file_name()
        .is_some_and(|name| name.as_bytes() == PROBE_NAME.as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn code(line: &[u8]) -> PreparationErrorCode {
        match serde_json::from_slice(line).unwrap() {
            Output::Failed { error } => error.code,
            Output::Entered { cwd, .. } => panic!("entered {cwd}"),
        }
    }

    #[test]
    fn an_input_cut_at_its_limit_fails_as_invalid_input() {
        let input = br#"{"cwd":"/missing-directory-of-the-probe-test","create_cwd":false,"state_root":"/root"}"#;
        let limit = input.len() as u64;
        assert_eq!(
            code(&run(&read_input(&input[..], limit))),
            PreparationErrorCode::CwdNotFound
        );
        assert_eq!(
            code(&run(&read_input(&input[..], limit - 1))),
            PreparationErrorCode::InvalidInput
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn directory_creation_uses_search_permissions_and_keeps_partial_prefixes() {
        use std::os::unix::fs::PermissionsExt;

        assert!(!rustix::process::geteuid().is_root());
        let base = tempfile::tempdir().unwrap();
        for (name, parent_mode, umask, succeeds, leaves_prefix) in [
            ("search_and_write", 0o300, 0o477, true, true),
            ("no_write", 0o100, 0o022, false, false),
            ("no_search", 0o200, 0o022, false, false),
            ("no_child_search", 0o700, 0o777, false, true),
        ] {
            let parent = base.path().join(name);
            std::fs::create_dir(&parent).unwrap();
            std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(parent_mode))
                .unwrap();
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "probe_child::tests::directory_creation_child",
                    "--nocapture",
                ])
                .env("TETRAL_PROBE_TEST_PARENT", &parent)
                .env("TETRAL_PROBE_TEST_UMASK", umask.to_string())
                .env("TETRAL_PROBE_TEST_SUCCESS", succeeds.to_string())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{name}: {}; stdout: {}; stderr: {}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(
                std::fs::metadata(&parent).unwrap().permissions().mode() & 0o777,
                parent_mode
            );
            std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
            let first = parent.join("first");
            assert_eq!(first.exists(), leaves_prefix, "{name}");
            if leaves_prefix {
                assert_eq!(
                    std::fs::metadata(&first).unwrap().permissions().mode() & 0o777,
                    0o777 & !umask
                );
                std::fs::set_permissions(&first, std::fs::Permissions::from_mode(0o700)).unwrap();
                let second = first.join("second");
                assert_eq!(second.exists(), succeeds, "{name}");
                if succeeds {
                    assert_eq!(
                        std::fs::metadata(&second).unwrap().permissions().mode() & 0o777,
                        0o777 & !umask
                    );
                    std::fs::set_permissions(&second, std::fs::Permissions::from_mode(0o700))
                        .unwrap();
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn directory_creation_child() {
        let Some(parent) = std::env::var_os("TETRAL_PROBE_TEST_PARENT") else {
            return;
        };
        let umask = std::env::var("TETRAL_PROBE_TEST_UMASK")
            .unwrap()
            .parse()
            .unwrap();
        let succeeds = std::env::var("TETRAL_PROBE_TEST_SUCCESS").unwrap() == "true";
        rustix::process::umask(Mode::from_raw_mode(umask));
        let input = Input {
            cwd: Path::new(&parent)
                .join("first/second")
                .to_str()
                .unwrap()
                .to_owned(),
            create_cwd: true,
            validate_only: false,
            state_root: "/unrelated-state-root".into(),
        };
        let result = check(&input);
        if succeeds {
            assert_eq!(result.unwrap(), std::env::current_dir().unwrap());
        } else {
            assert_eq!(
                result.unwrap_err().code,
                PreparationErrorCode::CwdInaccessible
            );
        }
    }
}
