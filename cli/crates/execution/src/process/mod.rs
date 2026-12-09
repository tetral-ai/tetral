//! A task's processes as the operating system shows them. On Linux they
//! are the processes of the task's PID namespace, whose first process the
//! task's record names by its ID and start time, so that no later process
//! with a reused ID is taken for it, and whose namespace is held open until
//! its processes are confirmed gone, so that no later namespace with a
//! reused inode is taken for it (`hold_namespace`). On macOS they are the
//! process group that the launched process leads, and the group's ID stands
//! where Linux has the namespace's inode (`macos.rs`). Where no isolation
//! runs a task, there are none. A process that has exited and waits to be
//! reaped is gone: no check here counts it, whoever its parent is.

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests;
#[cfg(target_os = "linux")]
pub use linux::{
    boot_id, hold_namespace, leader, namespace, namespace_empty, namespace_leader, start_time,
};
#[cfg(target_os = "macos")]
pub use macos::{
    boot_id, hold_namespace, leader, namespace, namespace_empty, namespace_leader, start_time,
};

/// The running system's boot ID, or the error that kept it from being read
/// as the `error.os_code` and the cause of the record that names it.
pub type BootId = Result<String, (i32, String)>;

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn unread_boot_id(error: &std::io::Error) -> (i32, String) {
    (
        error.raw_os_error().unwrap_or(0),
        format!("the boot ID could not be read: {error}"),
    )
}

/// The first of a task's processes inside its sandbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Leader {
    pub pid: u32,
    /// Its start time: clock ticks since the boot on Linux, microseconds
    /// since the epoch on macOS.
    pub start_time: u64,
    /// The inode of its PID namespace on Linux; its process group's ID on
    /// macOS.
    pub namespace: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tracking {
    Sandbox,
    Group { user: u32 },
}

impl Tracking {
    pub fn of_record(group_user: Option<u32>) -> Tracking {
        group_user.map_or(Tracking::Sandbox, |user| Tracking::Group { user })
    }

    pub fn record_user(self) -> Option<u32> {
        match self {
            Tracking::Sandbox => None,
            Tracking::Group { user } => Some(user),
        }
    }

    pub fn is_group(self) -> bool {
        cfg!(target_os = "macos") || matches!(self, Tracking::Group { .. })
    }

    pub fn leader(self, launched: u32) -> Option<Leader> {
        match self {
            #[cfg(target_os = "linux")]
            Tracking::Group { .. } => linux::group_leader(launched),
            _ => leader(launched),
        }
    }

    pub fn empty(self, id: u64) -> bool {
        match self {
            #[cfg(target_os = "linux")]
            Tracking::Group { .. } => linux::group_empty(id),
            _ => namespace_empty(id),
        }
    }

    pub fn of(self, process: u32) -> Option<u64> {
        match self {
            #[cfg(target_os = "linux")]
            Tracking::Group { .. } => linux::group(process),
            _ => namespace(process),
        }
    }

    pub fn hold(self, process: u32, id: u64) -> Option<std::fs::File> {
        match self {
            Tracking::Sandbox => hold_namespace(process, id),
            Tracking::Group { .. } => None,
        }
    }

    pub fn kill_recorded(self, leader: u32, id: u64) {
        let (target, group) = if self.is_group() {
            (id, true)
        } else {
            (u64::from(leader), false)
        };
        let Some(target) = i32::try_from(target)
            .ok()
            .and_then(rustix::process::Pid::from_raw)
        else {
            return;
        };
        let signal = rustix::process::Signal::KILL;
        let _ = if group {
            rustix::process::kill_process_group(target, signal)
        } else {
            rustix::process::kill_process(target, signal)
        };
    }

    pub fn not_the_tasks(self, leader: u32, recorded_start: u64, id: u64) -> bool {
        #[cfg(target_os = "macos")]
        {
            let _ = self;
            macos::start_time(leader).is_some_and(|start| start != recorded_start)
                || macos::group_has_another_user(id)
        }
        #[cfg(target_os = "linux")]
        {
            match self {
                Tracking::Sandbox => false,
                Tracking::Group { user } => {
                    let own = rustix::process::geteuid().as_raw();
                    linux::start_time(leader).is_some_and(|start| start != recorded_start)
                        || linux::group_has_another_user(id, &[user, own])
                }
            }
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            let _ = (self, leader, recorded_start, id);
            false
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod none {
    use super::Leader;

    pub fn namespace_leader(_launched: u32) -> Option<u32> {
        None
    }

    pub fn leader(_launched: u32) -> Option<Leader> {
        None
    }

    pub fn namespace_empty(_namespace: u64) -> bool {
        true
    }

    pub fn namespace(_process: u32) -> Option<u64> {
        None
    }

    pub fn hold_namespace(_process: u32, _namespace: u64) -> Option<std::fs::File> {
        None
    }

    pub fn start_time(_process: u32) -> Option<u64> {
        None
    }

    pub fn boot_id() -> super::BootId {
        Err((0, "no boot ID is read on this platform".to_owned()))
    }
}
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub use none::{
    boot_id, hold_namespace, leader, namespace, namespace_empty, namespace_leader, start_time,
};
