use std::io;
use std::path::{Path, PathBuf};
use std::process::Stdio;
#[cfg(target_os = "linux")]
use std::sync::Arc;

use tokio::process::{Child, Command};

use crate::host::LISTEN_ARGS;

pub const HOST_PROGRAM: &str = "codex-code-mode-host";

pub struct Launcher {
    program: PathBuf,
    #[cfg(target_os = "linux")]
    filter: Option<Arc<crate::seccomp::Filter>>,
}

impl Launcher {
    #[cfg(target_os = "linux")]
    pub fn isolated(program: PathBuf) -> Option<Launcher> {
        let filter = crate::seccomp::Filter::native()?;
        Some(Launcher {
            program,
            filter: Some(Arc::new(filter)),
        })
    }

    pub fn unisolated(program: PathBuf) -> Launcher {
        Launcher {
            program,
            #[cfg(target_os = "linux")]
            filter: None,
        }
    }

    pub fn program(&self) -> &Path {
        &self.program
    }

    pub fn spawn(&self) -> io::Result<Child> {
        let mut command = Command::new(&self.program);
        command
            .args(LISTEN_ARGS)
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        #[cfg(target_os = "linux")]
        if let Some(filter) = &self.filter {
            let filter = Arc::clone(filter);
            unsafe {
                command.pre_exec(move || filter.install());
            }
        }
        command.spawn()
    }
}
