use std::time::Duration;

use rustix::process::{Pid, Signal};

use crate::process::Tracking;

pub const GRACE: Duration = Duration::from_secs(2);

pub const KILL_WAIT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Steps {
    pub grace: Duration,
    pub kill_wait: Duration,
}

impl Default for Steps {
    fn default() -> Steps {
        Steps {
            grace: GRACE,
            kill_wait: KILL_WAIT,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Termination {
    pid: u32,
    tracking: Tracking,
    steps: Steps,
    killed: bool,
    due: Duration,
}

impl Termination {
    pub fn begin(pid: u32, tracking: Tracking, steps: Steps) -> Termination {
        signal_task(pid, tracking, Signal::TERM);
        Termination {
            pid,
            tracking,
            steps,
            killed: false,
            due: state::seams::now() + steps.grace,
        }
    }

    pub fn kill(pid: u32, tracking: Tracking, steps: Steps) -> Termination {
        kill_task(pid, tracking);
        Termination {
            pid,
            tracking,
            steps,
            killed: true,
            due: state::seams::now() + steps.kill_wait,
        }
    }

    pub fn due(&self) -> Duration {
        self.due
    }

    pub fn killed(&self) -> bool {
        self.killed
    }

    pub fn step(self) -> Option<Termination> {
        if self.killed {
            return None;
        }
        kill_task(self.pid, self.tracking);
        Some(Termination {
            killed: true,
            due: state::seams::now() + self.steps.kill_wait,
            ..self
        })
    }
}

pub fn interrupt(pid: u32, tracking: Tracking) {
    signal_task(pid, tracking, Signal::INT);
}

fn group(pid: u32) -> Option<Pid> {
    process_id(pid)
}

fn process_id(pid: u32) -> Option<Pid> {
    i32::try_from(pid).ok().and_then(Pid::from_raw)
}

#[cfg(target_os = "linux")]
fn leader(pid: u32, tracking: Tracking) -> Option<Pid> {
    match tracking {
        Tracking::Sandbox => crate::process::namespace_leader(pid).and_then(process_id),
        Tracking::Group { .. } => None,
    }
}

#[cfg(target_os = "linux")]
fn signal_task(pid: u32, tracking: Tracking, signal: Signal) {
    match leader(pid, tracking) {
        Some(leader) => {
            let _ = rustix::process::kill_process(leader, signal);
        }
        None => {
            if let Some(group) = group(pid) {
                let _ = rustix::process::kill_process_group(group, signal);
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn signal_task(pid: u32, _tracking: Tracking, signal: Signal) {
    if let Some(group) = group(pid) {
        let _ = rustix::process::kill_process_group(group, signal);
    }
}

fn kill_task(pid: u32, tracking: Tracking) {
    #[cfg(target_os = "linux")]
    let leader = leader(pid, tracking);
    #[cfg(not(target_os = "linux"))]
    let _ = tracking;
    if let Some(group) = group(pid) {
        let _ = rustix::process::kill_process_group(group, Signal::KILL);
    }
    #[cfg(target_os = "linux")]
    if let Some(leader) = leader {
        let _ = rustix::process::kill_process(leader, Signal::KILL);
    }
}
