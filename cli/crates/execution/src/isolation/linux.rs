use std::fs::File;
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use codex_protocol::models::{ManagedFileSystemPermissions, PermissionProfile};
use codex_protocol::permissions::{
    FileSystemAccessMode, FileSystemPath, FileSystemSandboxEntry, FileSystemSandboxPolicy,
};
use codex_utils_absolute_path::AbsolutePathBuf;
use codex_utils_path_uri::PathUri;
use sha2::{Digest, Sha256};

use super::probe::Probed;
use super::{Isolation, Launcher, Refusal};
use crate::policy::TaskPermissions;

const BWRAP: &str = "bwrap";

const REQUIRED_OPTIONS: [&str; 3] = ["--as-pid-1", "--perms", "--argv0"];

const STICKY: u32 = 0o1000;

const BUNDLED_BWRAP_SHA256: Option<&str> = option_env!("CODEX_BWRAP_SHA256");

const USER_NAMESPACE_FAILURES: [&str; 4] = [
    "loopback: Failed RTM_NEWADDR",
    "loopback: Failed RTM_NEWLINK",
    "setting up uid map: Permission denied",
    "No permissions to create a new namespace",
];

pub(super) async fn check(
    isolation: &Isolation,
    permissions: &TaskPermissions,
    cwd: &Path,
    tetral: &Path,
) -> Result<Launcher, Refusal> {
    if let Some(planted) = planted_launcher() {
        return Err(Refusal::Unavailable(planted.into()));
    }
    let file_system = permissions.profile().file_system_sandbox_policy();
    let (launcher, bwrap) = select(isolation, &file_system, cwd, tetral)
        .await
        .map_err(|missing| Refusal::Unavailable(missing.into()))?;
    if is_wsl1() {
        return Err(Refusal::Unavailable(
            "WSL1 cannot create the namespaces that bwrap needs".into(),
        ));
    }
    let probe = isolation
        .probe(
            &bwrap,
            &[
                "--unshare-user",
                "--unshare-net",
                "--ro-bind",
                "/",
                "/",
                "/bin/true",
            ],
        )
        .await;
    match probe {
        Probed::Exited(output)
            if !output.success
                && USER_NAMESPACE_FAILURES
                    .iter()
                    .any(|failure| output.stderr.contains(failure)) =>
        {
            Err(Refusal::Unavailable("bwrap cannot create user namespaces on this machine; on Ubuntu, install the AppArmor profile that allows them for tetral".into()))
        }
        _ => Ok(launcher),
    }
}

pub(super) fn bwrap_candidates(tetral: &Path, cwd: &Path) -> Vec<PathBuf> {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let directories = std::env::var_os("PATH")
        .map(|path| std::env::split_paths(&path).collect::<Vec<_>>())
        .unwrap_or_default();
    let system = directories.into_iter().filter_map(|directory| {
        let directory = match (directory.strip_prefix("~"), &home) {
            (Ok(rest), Some(home)) => home.join(rest),
            _ => directory,
        };
        let candidate = directory.join("bwrap");
        if !std::fs::metadata(&candidate).ok()?.is_file() {
            return None;
        }
        candidate.canonicalize().ok()
    });
    let bundled =
        codex_linux_sandbox::find_bundled_bwrap_for_exe(tetral, cwd, |name| std::env::var_os(name))
            .and_then(|bundled| bundled.into_path_buf().canonicalize().ok());
    system.chain(bundled).collect()
}

pub(super) fn planted_launcher() -> Option<String> {
    let search_path = std::env::var_os("PATH")?;
    let cwd = std::env::current_dir().ok()?;
    let cwd = cwd.canonicalize().unwrap_or(cwd);
    let cwd_is_root = cwd.parent().is_none();
    for directory in std::env::split_paths(&search_path) {
        let binary = if directory.starts_with("~") {
            PathBuf::from(BWRAP)
        } else {
            cwd.join(&directory).join(BWRAP)
        };
        let Ok(found) = which::which_in(binary, Some(&directory), &cwd) else {
            continue;
        };
        if !found.is_absolute() {
            continue;
        }
        let (Some(name), Some(Ok(parent))) =
            (found.file_name(), found.parent().map(std::fs::canonicalize))
        else {
            continue;
        };
        let alias = parent.join(name);
        let Ok(canonical) = found.canonicalize() else {
            continue;
        };
        if !cwd_is_root && (alias.starts_with(&cwd) || canonical.starts_with(&cwd)) {
            continue;
        }
        let changeable = [&found, &alias, &canonical]
            .into_iter()
            .any(|path| user_can_modify(path) || user_can_replace(path));
        return changeable.then(|| {
            format!(
                "{} on PATH is a bwrap that this user can modify or replace, so no bwrap is run; remove it, or put a bwrap that this user cannot change ahead of it on PATH",
                found.display()
            )
        });
    }
    None
}

fn user_can_modify(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return true;
    };
    if metadata.uid() == rustix::process::geteuid().as_raw() {
        return true;
    }
    match rustix::fs::accessat(
        rustix::fs::CWD,
        path,
        rustix::fs::Access::WRITE_OK,
        rustix::fs::AtFlags::EACCESS,
    ) {
        Ok(()) => true,
        Err(rustix::io::Errno::ACCESS | rustix::io::Errno::ROFS) => false,
        Err(_) => true,
    }
}

fn user_can_replace(path: &Path) -> bool {
    path.ancestors().any(|component| {
        let (Some(parent), Some(name)) = (component.parent(), component.file_name()) else {
            return false;
        };
        let Ok(parent) = parent.canonicalize() else {
            return true;
        };
        user_can_replace_child(&parent, &parent.join(name))
    })
}

fn user_can_replace_child(parent: &Path, child: &Path) -> bool {
    if !user_can_modify(parent) {
        return false;
    }
    let euid = rustix::process::geteuid();
    if euid.is_root() {
        return true;
    }
    let Ok(metadata) = std::fs::metadata(parent) else {
        return true;
    };
    if metadata.mode() & STICKY == 0 || metadata.uid() == euid.as_raw() {
        return true;
    }
    std::fs::symlink_metadata(child).map_or(true, |metadata| metadata.uid() == euid.as_raw())
}

async fn select(
    isolation: &Isolation,
    file_system: &FileSystemSandboxPolicy,
    cwd: &Path,
    tetral: &Path,
) -> Result<(Launcher, PathBuf), String> {
    let on_path = match usable_on_path(isolation, file_system, cwd).await {
        Ok(system) => return Ok((Launcher::Platform, system)),
        Err(reason) => reason,
    };
    let bundled =
        codex_linux_sandbox::find_bundled_bwrap_for_exe(tetral, cwd, |name| std::env::var_os(name))
            .map(PathBuf::from);
    let beside = match bundled {
        Some(bundled) if digest_matches(&bundled) => return Ok((Launcher::Bundled, bundled)),
        Some(changed) => format!(
            "{} does not match the digest that this tetral was built with",
            changed.display()
        ),
        None => "no bwrap is beside tetral".to_owned(),
    };
    Err(format!(
        "no usable bwrap: {on_path}, and {beside}; put bubblewrap 0.9.0 or later on PATH, or the bwrap of this tetral's release archive beside tetral"
    ))
}

async fn usable_on_path(
    isolation: &Isolation,
    file_system: &FileSystemSandboxPolicy,
    cwd: &Path,
) -> Result<PathBuf, String> {
    let lookup = (file_system.clone(), cwd.to_path_buf());
    let found = tokio::task::spawn_blocking(move || {
        codex_sandboxing::find_system_bwrap_in_path(&lookup.0, &lookup.1)
    })
    .await
    .ok()
    .flatten()
    .ok_or("PATH has no bwrap that commands cannot change")?;
    let Probed::Exited(help) = isolation.probe(&found, &["--help"]).await else {
        return Err(format!("{} did not answer --help", found.display()));
    };
    let missing: Vec<&str> = REQUIRED_OPTIONS
        .into_iter()
        .filter(|option| !help.lists(option))
        .collect();
    if missing.is_empty() {
        Ok(found)
    } else {
        Err(format!(
            "{} does not support {}",
            found.display(),
            missing.join(", ")
        ))
    }
}

pub(super) fn launch_profile(profile: &PermissionProfile) -> PermissionProfile {
    let PermissionProfile::Managed {
        file_system:
            ManagedFileSystemPermissions::Restricted {
                entries,
                glob_scan_max_depth,
            },
        network,
    } = profile
    else {
        return profile.clone();
    };
    let path_of = |entry: &FileSystemSandboxEntry| match &entry.path {
        FileSystemPath::Path { path } => path.to_abs_path().ok().map(PathBuf::from),
        _ => None,
    };
    let writable: Vec<PathBuf> = entries
        .iter()
        .filter(|entry| entry.access == FileSystemAccessMode::Write)
        .filter_map(path_of)
        .collect();
    let left_to_the_system = |entry: &FileSystemSandboxEntry| {
        entry.access != FileSystemAccessMode::Write
            && path_of(entry)
                .and_then(|path| first_missing_component(&path))
                .is_some_and(|missing| {
                    writable.iter().any(|root| missing.starts_with(root))
                        && missing.parent().is_some_and(refuses_new_entries)
                })
    };
    let mut adjusted: Vec<FileSystemSandboxEntry> = entries
        .iter()
        .filter(|entry| !left_to_the_system(entry))
        .cloned()
        .collect();
    for root in &writable {
        let git = root.join(".git");
        let has_entry = adjusted
            .iter()
            .any(|entry| path_of(entry).as_deref() == Some(git.as_path()));
        if !has_entry
            && root.exists()
            && std::fs::symlink_metadata(&git).is_err()
            && refuses_new_entries(root)
            && let Ok(git) = AbsolutePathBuf::from_absolute_path(&git)
        {
            adjusted.push(FileSystemSandboxEntry::new(
                FileSystemPath::Path {
                    path: PathUri::from_abs_path(&git),
                },
                FileSystemAccessMode::Write,
            ));
        }
    }
    super::host_ipc::deny_host_services(&mut adjusted);
    PermissionProfile::Managed {
        file_system: ManagedFileSystemPermissions::Restricted {
            entries: adjusted,
            glob_scan_max_depth: *glob_scan_max_depth,
        },
        network: *network,
    }
}

fn first_missing_component(path: &Path) -> Option<PathBuf> {
    path.ancestors()
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .find(|ancestor| !ancestor.exists())
        .map(Path::to_path_buf)
}

fn refuses_new_entries(holder: &Path) -> bool {
    if !holder.is_dir() {
        return true;
    }
    match rustix::fs::access(holder, rustix::fs::Access::WRITE_OK) {
        Ok(()) => false,
        Err(rustix::io::Errno::ROFS) => true,
        Err(_) => std::fs::metadata(holder)
            .is_ok_and(|metadata| metadata.uid() != rustix::process::getuid().as_raw()),
    }
}

const DIGEST_READ_BYTES: usize = 8_192;

fn digest_matches(bwrap: &Path) -> bool {
    let Some(expected) = BUNDLED_BWRAP_SHA256 else {
        return true;
    };
    let expected = expected.to_ascii_lowercase();
    if expected.bytes().all(|digit| digit == b'0') {
        return true;
    }
    let Ok(mut file) = File::open(bwrap) else {
        return false;
    };
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; DIGEST_READ_BYTES];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => hasher.update(&buffer[..read]),
            Err(_) => return false,
        }
    }
    let actual: String = hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    actual == expected
}

fn is_wsl1() -> bool {
    std::fs::read_to_string("/proc/version").is_ok_and(|version| proc_version_is_wsl1(&version))
}

fn proc_version_is_wsl1(version: &str) -> bool {
    let version = version.to_ascii_lowercase();
    let mut remaining = version.as_str();
    while let Some(marker) = remaining.find("wsl") {
        let digits: String = remaining[marker + 3..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        if let Ok(number) = digits.parse::<u32>() {
            return number == 1;
        }
        remaining = &remaining[marker + 3..];
    }
    version.contains("microsoft") && !version.contains("microsoft-standard")
}

impl super::probe::ProbeOutput {
    fn lists(&self, option: &str) -> bool {
        self.stdout.contains(option) || self.stderr.contains(option)
    }
}

const DESCRIPTOR_LIST_READ_BYTES: usize = 4_096;

pub(super) fn mark_listed_close_on_exec(first: std::os::fd::RawFd) {
    let directory = unsafe {
        libc::open(
            c"/proc/self/fd".as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if directory == -1 {
        return;
    }
    let mut buffer = [0_u8; DESCRIPTOR_LIST_READ_BYTES];
    'read: loop {
        let count = unsafe {
            libc::syscall(
                libc::SYS_getdents64,
                directory,
                buffer.as_mut_ptr(),
                buffer.len(),
            )
        };
        if count == -1 && std::io::Error::last_os_error().raw_os_error() == Some(libc::EINTR) {
            continue;
        }
        let Ok(count) = usize::try_from(count) else {
            break;
        };
        if count == 0 {
            break;
        }
        let mut entries = &buffer[..count];
        while !entries.is_empty() {
            let length = match entries.get(16..18) {
                Some(&[low, high]) => usize::from(u16::from_ne_bytes([low, high])),
                _ => break 'read,
            };
            if length < 20 || length > entries.len() {
                break 'read;
            }
            if let Ok(name) = std::ffi::CStr::from_bytes_until_nul(&entries[19..length])
                && let Ok(name) = name.to_str()
                && let Ok(descriptor) = name.parse::<std::os::fd::RawFd>()
                && descriptor >= first
            {
                unsafe {
                    let flags = libc::fcntl(descriptor, libc::F_GETFD);
                    if flags != -1 && flags & libc::FD_CLOEXEC == 0 {
                        libc::fcntl(descriptor, libc::F_SETFD, flags | libc::FD_CLOEXEC);
                    }
                }
            }
            entries = &entries[length..];
        }
    }
    unsafe { libc::close(directory) };
}
