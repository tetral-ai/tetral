use rustix::io::Errno;
use rustix::process::Pid;

use super::Leader;

pub fn namespace_leader(launched: u32) -> Option<u32> {
    Some(launched)
}

pub fn leader(launched: u32) -> Option<Leader> {
    Some(Leader {
        pid: launched,
        start_time: start_time(launched)?,
        namespace: u64::from(launched),
    })
}

pub fn namespace_empty(group: u64) -> bool {
    let Some(group) = pid(group) else {
        return true;
    };
    match rustix::process::test_kill_process_group(group) {
        Err(Errno::SRCH) => true,
        Err(Errno::PERM) => members(group)
            .into_iter()
            .all(|member| owner(member).is_none()),
        _ => false,
    }
}

pub fn namespace(process: u32) -> Option<u64> {
    let group = rustix::process::getpgid(Some(pid(u64::from(process))?)).ok()?;
    u64::try_from(group.as_raw_nonzero().get()).ok()
}

pub fn hold_namespace(_process: u32, _group: u64) -> Option<std::fs::File> {
    None
}

pub fn start_time(process: u32) -> Option<u64> {
    let pid = libc::c_int::try_from(process).ok()?;
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::zeroed();
    let size = libc::c_int::try_from(std::mem::size_of::<libc::proc_bsdinfo>()).ok()?;
    let written = unsafe {
        libc::proc_pidinfo(
            pid,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    if written != size {
        return None;
    }
    let info = unsafe { info.assume_init() };
    info.pbi_start_tvsec
        .checked_mul(1_000_000)?
        .checked_add(info.pbi_start_tvusec)
}

pub fn boot_id() -> super::BootId {
    let mut buffer = [0u8; 64];
    let mut length = buffer.len();
    let result = unsafe {
        libc::sysctlbyname(
            c"kern.bootsessionuuid".as_ptr(),
            buffer.as_mut_ptr().cast(),
            &raw mut length,
            std::ptr::null_mut(),
            0,
        )
    };
    if result != 0 {
        return Err(super::unread_boot_id(&std::io::Error::last_os_error()));
    }
    let text = buffer.get(..length).unwrap_or_default();
    let text = text.strip_suffix(b"\0").unwrap_or(text);
    match std::str::from_utf8(text).map(str::trim) {
        Ok(id) if !id.is_empty() => Ok(id.to_owned()),
        _ => Err((0, "the boot session UUID is not text".to_owned())),
    }
}

pub fn group_has_another_user(group: u64) -> bool {
    let Some(group) = pid(group) else {
        return false;
    };
    let user = rustix::process::geteuid().as_raw();
    members(group)
        .into_iter()
        .filter_map(owner)
        .any(|owner| owner != user)
}

fn members(group: Pid) -> Vec<libc::pid_t> {
    let group = group.as_raw_nonzero().get();
    let capacity = unsafe { libc::proc_listpgrppids(group, std::ptr::null_mut(), 0) };
    let Ok(capacity) = usize::try_from(capacity) else {
        return Vec::new();
    };
    let mut members: Vec<libc::pid_t> = vec![0; capacity];
    let Ok(size) = libc::c_int::try_from(std::mem::size_of_val(members.as_slice())) else {
        return Vec::new();
    };
    let listed = unsafe { libc::proc_listpgrppids(group, members.as_mut_ptr().cast(), size) };
    members.truncate(usize::try_from(listed).unwrap_or(0));
    members
}

fn owner(process: libc::pid_t) -> Option<libc::uid_t> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdshortinfo>::zeroed();
    let size = libc::c_int::try_from(std::mem::size_of::<libc::proc_bsdshortinfo>()).ok()?;
    let written = unsafe {
        libc::proc_pidinfo(
            process,
            libc::PROC_PIDT_SHORTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        )
    };
    (written == size).then(|| unsafe { info.assume_init() }.pbsi_uid)
}

fn pid(id: u64) -> Option<Pid> {
    i32::try_from(id).ok().and_then(Pid::from_raw)
}
