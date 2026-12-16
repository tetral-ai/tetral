#[cfg(feature = "test-seams")]
pub mod harness;
#[cfg(target_os = "linux")]
mod host_ipc;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
mod probe;

#[cfg(all(target_os = "macos", feature = "test-seams"))]
pub use macos::TEST_SANDBOX_EXEC_VARIABLE;

use std::collections::HashMap;
use std::io::{self, Write};
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use codex_protocol::config_types::WindowsSandboxLevel;
use codex_protocol::models::PermissionProfile;
use codex_sandboxing::{
    SandboxCommand, SandboxExecRequest, SandboxManager, SandboxTransformRequest,
    SandboxablePreference,
};
use codex_utils_path_uri::PathUri;
use protocol::tool::RejectionCode;

use crate::policy::{PolicyRejection, TaskPermissions};

pub const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

pub const PROBE_OUTPUT_LIMIT_BYTES: usize = 65_536;

#[derive(Debug, Clone, Copy)]
pub struct Isolation {
    probe_timeout: Duration,
    probe_output_limit: usize,
    mode: Mode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    Sandboxed,
    Container { run_as: Option<RunAs> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunAs {
    pub uid: u32,
    pub gid: u32,
}

impl RunAs {
    pub fn parse(text: &str) -> Result<RunAs, &'static str> {
        let number = |part: &str| {
            if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            part.parse::<u32>().ok()
        };
        let (uid, gid) = text
            .split_once(':')
            .and_then(|(uid, gid)| Some((number(uid)?, number(gid)?)))
            .ok_or("--tool-user takes <uid>:<gid> in decimal")?;
        if !rustix::process::geteuid().is_root() {
            return Err("--tool-user needs the App Server to run as root");
        }
        if uid == 0 {
            return Err("--tool-user names a user other than root");
        }
        Ok(RunAs { uid, gid })
    }
}

impl Default for Isolation {
    fn default() -> Self {
        Isolation::new()
    }
}

#[derive(Debug)]
pub struct Available(Launcher);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Launcher {
    Platform,
    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    Bundled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Command {
    pub argv: Vec<String>,
    pub env: Option<HashMap<String, String>>,
    pub directory: Option<PathBuf>,
}

pub const PASSED_DESCRIPTOR: RawFd = 3;

pub const ENVIRONMENT_DESCRIPTOR: RawFd = 4;

pub const START_DESCRIPTOR: RawFd = 5;

#[derive(Debug)]
pub struct Process {
    pub child: tokio::process::Child,
    pub pid: u32,
    pub start: Option<StartPipe>,
}

#[derive(Debug)]
pub struct StartPipe(io::PipeWriter);

impl StartPipe {
    pub fn release(mut self) -> io::Result<()> {
        self.0.write_all(&[0])
    }
}

#[derive(Debug)]
pub enum LaunchError {
    Rejected(PolicyRejection),
    Spawn(io::Error),
}

#[cfg(target_os = "linux")]
pub fn planted_launcher() -> Option<String> {
    linux::planted_launcher()
}

pub fn trusted_programs(tetral: &Path, mcp_programs: &[PathBuf], cwd: &Path) -> Vec<PathBuf> {
    let mut programs = vec![tetral.to_path_buf()];
    for program in mcp_programs {
        let program = program
            .canonicalize()
            .unwrap_or_else(|_| program.to_path_buf());
        if !programs.contains(&program) {
            programs.push(program);
        }
    }
    #[cfg(target_os = "linux")]
    for bwrap in linux::bwrap_candidates(tetral, cwd) {
        if !programs.contains(&bwrap) {
            programs.push(bwrap);
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = cwd;
    programs
}

#[derive(Debug)]
pub(super) enum Refusal {
    Unavailable(std::borrow::Cow<'static, str>),
    #[cfg_attr(not(target_os = "macos"), expect(dead_code))]
    Exhausted(String),
}

impl Refusal {
    pub(super) fn rejection(self) -> PolicyRejection {
        match self {
            Refusal::Unavailable(message) => PolicyRejection {
                code: RejectionCode::SandboxUnavailable,
                message: message.into_owned(),
            },
            Refusal::Exhausted(message) => PolicyRejection {
                code: RejectionCode::ResourceExhausted,
                message,
            },
        }
    }
}

impl Isolation {
    pub fn new() -> Isolation {
        Isolation {
            probe_timeout: PROBE_TIMEOUT,
            probe_output_limit: PROBE_OUTPUT_LIMIT_BYTES,
            mode: Mode::Sandboxed,
        }
    }

    pub fn with_probe_bounds(probe_timeout: Duration, probe_output_limit: usize) -> Isolation {
        Isolation {
            probe_timeout,
            probe_output_limit,
            mode: Mode::Sandboxed,
        }
    }

    pub fn container(run_as: Option<RunAs>) -> Isolation {
        Isolation {
            mode: Mode::Container { run_as },
            ..Isolation::new()
        }
    }

    pub fn mode(&self) -> Mode {
        self.mode
    }

    pub fn tracking(&self) -> crate::process::Tracking {
        match self.mode {
            Mode::Sandboxed => crate::process::Tracking::Sandbox,
            Mode::Container { run_as } => crate::process::Tracking::Group {
                user: run_as.map_or_else(|| rustix::process::geteuid().as_raw(), |run| run.uid),
            },
        }
    }

    pub async fn check(
        &self,
        permissions: &TaskPermissions,
        cwd: &Path,
        tetral: &Path,
    ) -> Result<Available, PolicyRejection> {
        if let Mode::Container { .. } = self.mode {
            return if permissions.is_open() {
                Ok(Available(Launcher::Platform))
            } else {
                Err(PolicyRejection {
                    code: RejectionCode::UnsupportedPolicy,
                    message: "this CLI runs tools in container mode, which enforces no sandbox_policy that restricts anything".to_owned(),
                })
            };
        }
        #[cfg(target_os = "linux")]
        let checked = linux::check(self, permissions, cwd, tetral).await;
        #[cfg(target_os = "macos")]
        let checked = {
            let _ = (permissions, cwd, tetral);
            macos::check(self).await.map(|()| Launcher::Platform)
        };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let checked = {
            let _ = (permissions, cwd, tetral);
            Err::<Launcher, _>(Refusal::Unavailable(
                "this system has no platform isolation".into(),
            ))
        };
        checked.map(Available).map_err(Refusal::rejection)
    }

    pub async fn launch(
        &self,
        available: &Available,
        command: Command,
        permissions: &TaskPermissions,
        cwd: &Path,
        tetral: &Path,
        passed: Option<OwnedFd>,
    ) -> Result<Process, LaunchError> {
        let environment = command
            .env
            .as_ref()
            .map(crate::env::command_environment_file)
            .transpose()
            .map_err(LaunchError::Spawn)?;
        let (start_reader, start_writer) = io::pipe().map_err(LaunchError::Spawn)?;
        let duplicate = |fd: OwnedFd| {
            rustix::io::fcntl_dupfd_cloexec(&fd, START_DESCRIPTOR + 1)
                .map_err(|error| LaunchError::Spawn(error.into()))
        };
        let passed = passed.map(duplicate).transpose()?;
        let environment = environment.map(OwnedFd::from).map(duplicate).transpose()?;
        let start_reader = duplicate(OwnedFd::from(start_reader))?;
        let mut launcher_environment = crate::env::launcher_environment(std::env::vars_os());
        if available.0 == Launcher::Bundled {
            launcher_environment.remove("PATH");
        }
        if (permissions.profile().network_sandbox_policy().is_enabled()
            || self.mode != Mode::Sandboxed)
            && let Some((name, value)) = state::seams::harness_variable()
        {
            launcher_environment.insert(name.to_owned(), value.to_string_lossy().into_owned());
        }
        let run_as = match self.mode {
            Mode::Sandboxed => None,
            Mode::Container { run_as } => Some(run_as),
        };
        let (argv, env, arg0) = match run_as {
            None => {
                let request = transformed(
                    command.directory.clone(),
                    command.argv,
                    permissions,
                    cwd,
                    tetral,
                    launcher_environment,
                )
                .await?;
                (request.command, request.env, request.arg0)
            }
            Some(_) => (command.argv, launcher_environment, None),
        };
        let Some((program, args)) = argv.split_first() else {
            return Err(LaunchError::Spawn(io::Error::other(
                "the sandboxed command is empty",
            )));
        };
        let mut child = tokio::process::Command::new(program);
        child
            .args(args)
            .env_clear()
            .envs(&env)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(directory) = &command.directory {
            child.current_dir(directory);
        }
        if let Some(arg0) = &arg0 {
            child.arg0(arg0);
        }
        let drop_to = run_as.flatten();
        if let Some(run) = drop_to {
            child.uid(run.uid).gid(run.gid);
        }
        let passed_raw = passed.as_ref().map(AsRawFd::as_raw_fd);
        let environment_raw = environment.as_ref().map(AsRawFd::as_raw_fd);
        let start_raw = start_reader.as_raw_fd();
        let parent = rustix::process::getpid().as_raw_nonzero().get();
        let no_new_privileges = drop_to.is_some();
        unsafe {
            child.pre_exec(move || {
                prepare_child(
                    passed_raw,
                    environment_raw,
                    start_raw,
                    parent,
                    no_new_privileges,
                )
            });
        }
        state::seams::count("process.spawn");
        let child = child.spawn().map_err(LaunchError::Spawn)?;
        drop((passed, environment, start_reader));
        let pid = child
            .id()
            .ok_or_else(|| LaunchError::Spawn(io::Error::other("the command has no process ID")))?;
        Ok(Process {
            child,
            pid,
            start: Some(StartPipe(start_writer)),
        })
    }
}

async fn transformed(
    directory: Option<PathBuf>,
    argv: Vec<String>,
    permissions: &TaskPermissions,
    cwd: &Path,
    tetral: &Path,
    launcher_environment: HashMap<String, String>,
) -> Result<SandboxExecRequest, LaunchError> {
    let profile = permissions.profile().clone();
    let cwd = cwd.to_path_buf();
    let tetral = tetral.to_path_buf();
    let request = tokio::task::spawn_blocking(move || {
        transform(
            profile,
            &cwd,
            &tetral,
            directory,
            argv,
            launcher_environment,
        )
    })
    .await
    .map_err(|error| LaunchError::Spawn(io::Error::other(error)))??;
    #[cfg(target_os = "macos")]
    let request = {
        let mut request = request;
        macos::append_socket_rules(&mut request.command, permissions)
            .map_err(LaunchError::Spawn)?;
        request
    };
    Ok(request)
}

fn transform(
    profile: PermissionProfile,
    cwd: &Path,
    tetral: &Path,
    directory: Option<PathBuf>,
    argv: Vec<String>,
    launcher_environment: HashMap<String, String>,
) -> Result<SandboxExecRequest, LaunchError> {
    let manager = SandboxManager::new();
    #[cfg(target_os = "linux")]
    let profile = &linux::launch_profile(&profile);
    #[cfg(target_os = "macos")]
    let profile = &macos::launch_profile(&profile);
    let sandbox = manager.select_initial(
        profile,
        SandboxablePreference::Require,
        codex_sandboxing::SandboxType::None,
        false,
    );
    let cwd_uri = PathUri::from_host_native_path(cwd).map_err(LaunchError::Spawn)?;
    let start = match directory {
        Some(directory) => directory,
        None => std::env::current_dir().map_err(LaunchError::Spawn)?,
    };
    let start_uri = PathUri::from_host_native_path(&start).map_err(LaunchError::Spawn)?;
    let mut argv = argv.into_iter();
    let program = argv.next().unwrap_or_default();
    manager
        .transform(SandboxTransformRequest {
            command: SandboxCommand {
                program: program.into(),
                args: argv.collect(),
                cwd: start_uri,
                env: launcher_environment,
                managed_network: None,
                additional_permissions: None,
            },
            permissions: profile,
            sandbox,
            enforce_managed_network: false,
            environment_id: None,
            network: None,
            sandbox_policy_cwd: &cwd_uri,
            sandbox_exe: Some(tetral),
            use_legacy_landlock: false,
            windows_sandbox_level: WindowsSandboxLevel::Disabled,
        })
        .map_err(|_| {
            LaunchError::Rejected(PolicyRejection {
                code: RejectionCode::UnsupportedPolicy,
                message: "sandbox_policy cannot be enforced for this command".to_owned(),
            })
        })
}

fn prepare_child(
    passed: Option<RawFd>,
    environment: Option<RawFd>,
    start: RawFd,
    parent: libc::pid_t,
    no_new_privileges: bool,
) -> io::Result<()> {
    codex_utils_pty::process_group::detach_from_tty()?;
    #[cfg(not(target_os = "linux"))]
    if no_new_privileges {
        return Err(io::ErrorKind::Unsupported.into());
    }
    #[cfg(target_os = "linux")]
    if no_new_privileges && unsafe { libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) } != 0 {
        return Err(io::Error::last_os_error());
    }
    codex_utils_pty::process_group::set_parent_death_signal(parent)?;
    prepare_descriptors(passed, environment, Some(start))
}

fn prepare_descriptors(
    passed: Option<RawFd>,
    environment: Option<RawFd>,
    start: Option<RawFd>,
) -> io::Result<()> {
    close_on_exec_from(PASSED_DESCRIPTOR);
    for (source, destination) in [
        (passed, PASSED_DESCRIPTOR),
        (environment, ENVIRONMENT_DESCRIPTOR),
        (start, START_DESCRIPTOR),
    ] {
        if let Some(raw) = source {
            let placed = unsafe { libc::dup2(raw, destination) };
            if placed < 0 {
                return Err(io::Error::last_os_error());
            }
        }
    }
    Ok(())
}

fn close_on_exec_from(first: RawFd) {
    #[cfg(target_os = "linux")]
    {
        let marked = unsafe {
            libc::syscall(
                libc::SYS_close_range,
                first as libc::c_uint,
                libc::c_uint::MAX,
                libc::CLOSE_RANGE_CLOEXEC,
            )
        } == 0;
        if !marked {
            linux::mark_listed_close_on_exec(first);
        }
    }
    #[cfg(target_os = "macos")]
    {
        let _ = first;
        codex_utils_pty::pty::close_inherited_fds_except(&[]);
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd;
    use std::os::unix::process::CommandExt;
    use std::process::Command;

    use super::close_on_exec_from;

    #[cfg(target_os = "linux")]
    #[test]
    fn command_environment_is_data_until_the_final_exec() {
        let directory = tempfile::tempdir().unwrap();
        let requested = std::collections::BTreeMap::from([
            ("HANDOFF_VALUE".into(), "requested value".into()),
            ("TERM".into(), "xterm".into()),
            ("TETRAL_SECRET".into(), "excluded".into()),
        ]);
        let environment = crate::env::command_environment(
            [("PATH".into(), "/usr/bin:/bin".into())],
            Some(&requested),
            directory.path(),
            None,
        )
        .unwrap();
        let environment = crate::env::command_environment_file(&environment).unwrap();
        let status = std::fs::OpenOptions::new()
            .write(true)
            .open("/dev/null")
            .unwrap();
        let (start, mut start_writer) = std::io::pipe().unwrap();
        std::io::Write::write_all(&mut start_writer, &[0]).unwrap();
        let above = |fd: &dyn std::os::fd::AsFd| {
            rustix::io::fcntl_dupfd_cloexec(fd, super::START_DESCRIPTOR + 1).unwrap()
        };
        let (environment, status, start) = (above(&environment), above(&status), above(&start));
        let environment_raw = environment.as_raw_fd();
        let status_raw = status.as_raw_fd();
        let start_raw = start.as_raw_fd();
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args([
                "--exact",
                "isolation::tests::command_environment_child",
                "--nocapture",
            ])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("TETRAL_ENVIRONMENT_TEST_CHILD", "1")
            .env("LAUNCHER_ONLY", "launcher value")
            .current_dir(directory.path());
        unsafe {
            command.pre_exec(move || {
                super::prepare_descriptors(Some(status_raw), Some(environment_raw), Some(start_raw))
            });
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(String::from_utf8_lossy(&output.stdout).contains("environment handoff complete"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn command_environment_child() {
        if std::env::var_os("TETRAL_ENVIRONMENT_TEST_CHILD").is_none() {
            return;
        }
        assert!(std::env::var_os("HANDOFF_VALUE").is_none());
        assert_eq!(std::env::var("LAUNCHER_ONLY").unwrap(), "launcher value");
        let directory = std::env::current_dir().unwrap();
        let script = r#"
            test "$HANDOFF_VALUE" = 'requested value' &&
            test "$TERM:$NO_COLOR:$PAGER:$GIT_PAGER" = 'dumb:1:cat:cat' &&
            test "$TMPDIR" = "$PWD" &&
            test -z "${LAUNCHER_ONLY+x}" &&
            test -z "${TETRAL_SECRET+x}" &&
            test -z "${TETRAL_ENVIRONMENT_TEST_CHILD+x}" &&
            test ! -e /proc/self/fd/3 &&
            test ! -e /proc/self/fd/4 &&
            test ! -e /proc/self/fd/5 &&
            printf 'environment handoff complete\n'
        "#;
        let arguments = crate::child::exec::arguments(&directory, "/bin/sh", script);
        let result = crate::child::run(&arguments[1..]);
        panic!("the command entry returned {result:?}");
    }

    #[cfg(target_os = "linux")]
    fn refuse_close_range() -> std::io::Result<()> {
        let mut filter = [
            libc::sock_filter {
                code: (libc::BPF_LD | libc::BPF_W | libc::BPF_ABS) as u16,
                jt: 0,
                jf: 0,
                k: std::mem::offset_of!(libc::seccomp_data, nr) as u32,
            },
            libc::sock_filter {
                code: (libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K) as u16,
                jt: 0,
                jf: 1,
                k: libc::SYS_close_range as u32,
            },
            libc::sock_filter {
                code: (libc::BPF_RET | libc::BPF_K) as u16,
                jt: 0,
                jf: 0,
                k: libc::SECCOMP_RET_ERRNO | libc::EPERM as u32,
            },
            libc::sock_filter {
                code: (libc::BPF_RET | libc::BPF_K) as u16,
                jt: 0,
                jf: 0,
                k: libc::SECCOMP_RET_ALLOW,
            },
        ];
        let program = libc::sock_fprog {
            len: filter.len() as u16,
            filter: filter.as_mut_ptr(),
        };
        let installed = unsafe {
            libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0
                && libc::prctl(
                    libc::PR_SET_SECCOMP,
                    libc::SECCOMP_MODE_FILTER,
                    &raw const program,
                    0,
                    0,
                ) == 0
        };
        if installed {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    #[test]
    fn an_inherited_descriptor_is_closed_at_exec() {
        let (pipe, _writer) = std::io::pipe().unwrap();
        let inherited = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_DUPFD, 200) };
        assert!(inherited >= 200, "{}", std::io::Error::last_os_error());
        let seen = |prepare: Option<bool>| {
            let mut command = Command::new("/bin/sh");
            command.arg("-c").arg(format!(
                "[ -e /dev/fd/{inherited} ] && echo inherited || echo closed"
            ));
            if let Some(refused) = prepare {
                unsafe {
                    command.pre_exec(move || {
                        #[cfg(target_os = "linux")]
                        if refused {
                            refuse_close_range()?;
                        }
                        #[cfg(target_os = "macos")]
                        let _ = refused;
                        close_on_exec_from(3);
                        Ok(())
                    });
                }
            }
            let output = command.output().unwrap();
            assert!(
                output.status.success(),
                "sh {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            String::from_utf8(output.stdout).unwrap()
        };
        assert_eq!(seen(None), "inherited\n");
        assert_eq!(seen(Some(false)), "closed\n");
        #[cfg(target_os = "linux")]
        assert_eq!(seen(Some(true)), "closed\n");
        unsafe { libc::close(inherited) };
    }
}
