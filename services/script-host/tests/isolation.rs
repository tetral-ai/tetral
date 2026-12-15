#![allow(clippy::expect_used, clippy::unwrap_used)]

mod support;

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;

use support::*;

fn read_memory(pid: u32) -> io::Result<usize> {
    let memory = File::open(format!("/proc/{pid}/mem"))?;
    let maps = std::fs::read_to_string(format!("/proc/{pid}/maps"))?;
    let start = maps
        .split(['-', ' '])
        .next()
        .and_then(|start| u64::from_str_radix(start, 16).ok())
        .expect("a mapped address");
    let mut buffer = [0u8; 16];
    memory.read_at(&mut buffer, start)
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn the_host_closes_its_memory_to_the_parent_that_can_read_a_plain_child() {
    let plain = tokio::process::Command::new("sleep")
        .arg("60")
        .kill_on_drop(true)
        .spawn()
        .expect("start a plain child");
    let pid = plain.id().unwrap();
    within("the plain child's exec", async {
        while std::fs::read_to_string(format!("/proc/{pid}/comm")).unwrap() != "sleep\n" {
            tokio::task::yield_now().await;
        }
    })
    .await;
    let read = read_memory(pid).expect("the parent reads a plain child's memory");
    assert_eq!(read, 16);

    let host = Host::start().await;
    host.session().await;
    let error = read_memory(host.pid()).expect_err("the host's memory is closed");
    assert_eq!(error.raw_os_error(), Some(libc::EACCES), "{error}");
}
