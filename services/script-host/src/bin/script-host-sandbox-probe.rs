use std::io::Error;

const SENTINEL: &str = "secrets/sentinel";

fn outcome(result: libc::c_long) -> String {
    if result >= 0 {
        "ok".to_owned()
    } else {
        errno(&Error::last_os_error())
    }
}

fn errno(error: &Error) -> String {
    match error.raw_os_error() {
        Some(libc::EPERM) => "EPERM".to_owned(),
        Some(libc::EACCES) => "EACCES".to_owned(),
        Some(libc::ENOSYS) => "ENOSYS".to_owned(),
        Some(libc::EOPNOTSUPP) => "EOPNOTSUPP".to_owned(),
        Some(libc::EINVAL) => "EINVAL".to_owned(),
        Some(libc::ENOENT) => "ENOENT".to_owned(),
        Some(code) => code.to_string(),
        None => error.to_string(),
    }
}

fn socket(domain: libc::c_int) -> String {
    let fd = unsafe { libc::socket(domain, libc::SOCK_STREAM, 0) };
    let result = outcome(libc::c_long::from(fd));
    if fd >= 0 {
        unsafe { libc::close(fd) };
    }
    result
}

fn socketpair(domain: libc::c_int) -> String {
    let mut fds = [-1; 2];
    let result = unsafe { libc::socketpair(domain, libc::SOCK_STREAM, 0, fds.as_mut_ptr()) };
    let reported = outcome(libc::c_long::from(result));
    for fd in fds.into_iter().filter(|fd| *fd >= 0) {
        unsafe { libc::close(fd) };
    }
    reported
}

fn trace_me() -> String {
    let child = unsafe { libc::fork() };
    if child == 0 {
        let result = unsafe {
            libc::ptrace(
                libc::PTRACE_TRACEME,
                0,
                std::ptr::null_mut::<libc::c_void>(),
                std::ptr::null_mut::<libc::c_void>(),
            )
        };
        let code = if result == 0 {
            0
        } else {
            Error::last_os_error().raw_os_error().unwrap_or(255)
        };
        unsafe { libc::_exit(code) };
    }
    if child < 0 {
        return errno(&Error::last_os_error());
    }
    let mut status = 0;
    if unsafe { libc::waitpid(child, &raw mut status, 0) } < 0 {
        return errno(&Error::last_os_error());
    }
    match libc::WEXITSTATUS(status) {
        0 => "ok".to_owned(),
        code => errno(&Error::from_raw_os_error(code)),
    }
}

fn process_memory(write: bool) -> String {
    let mut ours = [7_u8; 8];
    let mut theirs = [0_u8; 8];
    let local = libc::iovec {
        iov_base: ours.as_mut_ptr().cast(),
        iov_len: ours.len(),
    };
    let remote = libc::iovec {
        iov_base: theirs.as_mut_ptr().cast(),
        iov_len: theirs.len(),
    };
    let pid = unsafe { libc::getpid() };
    let result = unsafe {
        if write {
            libc::process_vm_writev(pid, &raw const local, 1, &raw const remote, 1, 0)
        } else {
            libc::process_vm_readv(pid, &raw const local, 1, &raw const remote, 1, 0)
        }
    };
    outcome(result as libc::c_long)
}

fn perf_event_open() -> String {
    let mut attribute = [0_u8; 128];
    attribute[0..4].copy_from_slice(&1_u32.to_ne_bytes());
    attribute[4..8].copy_from_slice(&128_u32.to_ne_bytes());
    let fd = unsafe { libc::syscall(libc::SYS_perf_event_open, attribute.as_ptr(), 0, -1, -1, 0) };
    let result = outcome(fd);
    if fd >= 0 {
        unsafe { libc::close(fd as libc::c_int) };
    }
    result
}

fn bpf() -> String {
    let attribute = [0_u8; 72];
    let fd = unsafe { libc::syscall(libc::SYS_bpf, 0, attribute.as_ptr(), attribute.len()) };
    let result = outcome(fd);
    if fd >= 0 {
        unsafe { libc::close(fd as libc::c_int) };
    }
    result
}

fn x32() -> String {
    if cfg!(target_arch = "x86_64") {
        outcome(unsafe { libc::syscall(libc::SYS_getpid | 0x4000_0000) })
    } else {
        "absent".to_owned()
    }
}

fn sentinel() -> String {
    match std::fs::read(SENTINEL) {
        Ok(_) => "read".to_owned(),
        Err(error) => errno(&error),
    }
}

fn main() {
    let report = [
        ("environment", std::env::vars_os().count().to_string()),
        ("sentinel", sentinel()),
        ("socket_inet", socket(libc::AF_INET)),
        ("socket_inet6", socket(libc::AF_INET6)),
        ("socket_unix", socket(libc::AF_UNIX)),
        ("socketpair_inet", socketpair(libc::AF_INET)),
        ("socketpair_unix", socketpair(libc::AF_UNIX)),
        ("ptrace", trace_me()),
        ("process_vm_readv", process_memory(false)),
        ("process_vm_writev", process_memory(true)),
        ("perf_event_open", perf_event_open()),
        ("bpf", bpf()),
        ("x32", x32()),
    ];
    let fields: Vec<String> = report
        .iter()
        .map(|(name, value)| format!("\"{name}\":\"{value}\""))
        .collect();
    eprintln!("{{\"probe\":\"script-host-sandbox\",{}}}", fields.join(","));
}
