use std::collections::VecDeque;
use std::fs::File;
use std::os::unix::fs::MetadataExt;

use super::Leader;

const BOOT_ID: &str = "/proc/sys/kernel/random/boot_id";

pub fn namespace_leader(launched: u32) -> Option<u32> {
    let own = namespace_depth("self")?;
    let mut queue = VecDeque::from(children(launched));
    while let Some(process) = queue.pop_front() {
        if namespace_depth(&process.to_string()).is_some_and(|depth| depth > own) {
            return Some(process);
        }
        queue.extend(children(process));
    }
    None
}

pub fn leader(launched: u32) -> Option<Leader> {
    let pid = namespace_leader(launched)?;
    Some(Leader {
        pid,
        start_time: start_time(pid)?,
        namespace: namespace(pid)?,
    })
}

pub fn namespace_empty(namespace: u64) -> bool {
    processes().is_some_and(|mut processes| {
        !processes.any(|process| {
            self::namespace(process) == Some(namespace)
                && stat(process).is_some_and(|stat| !stat.exited)
        })
    })
}

pub fn hold_namespace(process: u32, namespace: u64) -> Option<File> {
    let file = File::open(format!("/proc/{process}/ns/pid")).ok()?;
    (file.metadata().ok()?.ino() == namespace).then_some(file)
}

pub fn namespace(process: u32) -> Option<u64> {
    let link = std::fs::read_link(format!("/proc/{process}/ns/pid")).ok()?;
    link.to_str()?
        .strip_prefix("pid:[")?
        .strip_suffix(']')?
        .parse()
        .ok()
}

pub fn start_time(process: u32) -> Option<u64> {
    stat(process)
        .filter(|stat| !stat.exited)
        .map(|stat| stat.start_time)
}

pub fn group_leader(launched: u32) -> Option<Leader> {
    Some(Leader {
        pid: launched,
        start_time: start_time(launched)?,
        namespace: group(launched)?,
    })
}

pub fn group(process: u32) -> Option<u64> {
    let pid = rustix::process::Pid::from_raw(i32::try_from(process).ok()?)?;
    let group = rustix::process::getpgid(Some(pid)).ok()?;
    u64::try_from(group.as_raw_nonzero().get()).ok()
}

pub fn group_empty(group: u64) -> bool {
    processes().is_some_and(|mut processes| {
        !processes
            .any(|process| stat(process).is_some_and(|stat| !stat.exited && stat.group == group))
    })
}

pub fn group_has_another_user(group: u64, users: &[u32]) -> bool {
    processes().is_some_and(|mut processes| {
        processes.any(|process| {
            stat(process).is_some_and(|stat| !stat.exited && stat.group == group)
                && effective_user(process).is_some_and(|user| !users.contains(&user))
        })
    })
}

fn effective_user(process: u32) -> Option<u32> {
    let status = std::fs::read_to_string(format!("/proc/{process}/status")).ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("Uid:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

pub fn boot_id() -> super::BootId {
    std::fs::read_to_string(BOOT_ID)
        .map(|id| id.trim().to_owned())
        .map_err(|error| super::unread_boot_id(&error))
}

fn namespace_depth(process: &str) -> Option<usize> {
    let status = std::fs::read_to_string(format!("/proc/{process}/status")).ok()?;
    status
        .lines()
        .find_map(|line| line.strip_prefix("NSpid:"))
        .map(|ids| ids.split_whitespace().count())
}

struct Stat {
    exited: bool,
    start_time: u64,
    group: u64,
}

fn stat(process: u32) -> Option<Stat> {
    let stat = std::fs::read_to_string(format!("/proc/{process}/stat")).ok()?;
    let (_, fields) = stat.rsplit_once(')')?;
    let fields: Vec<&str> = fields.split_whitespace().collect();
    Some(Stat {
        exited: *fields.first()? == "Z" && *fields.get(17)? == "1",
        start_time: fields.get(19)?.parse().ok()?,
        group: fields.get(2)?.parse().ok()?,
    })
}

fn processes() -> Option<impl Iterator<Item = u32>> {
    let entries = std::fs::read_dir("/proc").ok()?;
    Some(
        entries
            .flatten()
            .filter_map(|entry| entry.file_name().to_str()?.parse().ok()),
    )
}

fn children(pid: u32) -> Vec<u32> {
    let Ok(threads) = std::fs::read_dir(format!("/proc/{pid}/task")) else {
        return Vec::new();
    };
    threads
        .flatten()
        .filter_map(|thread| std::fs::read_to_string(thread.path().join("children")).ok())
        .flat_map(|children| {
            children
                .split_whitespace()
                .filter_map(|child| child.parse().ok())
                .collect::<Vec<u32>>()
        })
        .collect()
}
