use std::time::Duration;

pub fn now() -> Duration {
    #[cfg(feature = "test-seams")]
    if let Some(harness) = harness::named() {
        return harness.clock();
    }
    system_clock()
}

fn system_clock() -> Duration {
    #[cfg(target_os = "linux")]
    let clock = rustix::time::ClockId::Boottime;
    #[cfg(target_os = "macos")]
    let clock = rustix::time::ClockId::Monotonic;
    let reading = rustix::time::clock_gettime(clock);
    Duration::new(
        reading.tv_sec.try_into().unwrap_or(0),
        reading.tv_nsec.try_into().unwrap_or(0),
    )
}

pub const RECHECK_INTERVAL: Duration = Duration::from_secs(1);

#[cfg(feature = "test-seams")]
pub const HARNESS_RECHECK_INTERVAL: Duration = Duration::from_millis(10);

pub async fn sleep_until(deadline: Duration) {
    wait_until(deadline, None).await;
}

pub async fn sleep_until_counted(deadline: Duration, counter: &'static str) {
    wait_until(deadline, Some(counter)).await;
}

async fn wait_until(deadline: Duration, counter: Option<&'static str>) {
    loop {
        let remaining = deadline.saturating_sub(now());
        if let Some(counter) = counter {
            count(counter);
        }
        if remaining.is_zero() {
            return;
        }
        tokio::time::sleep(remaining.min(recheck_interval())).await;
    }
}

pub fn recheck_interval() -> Duration {
    #[cfg(feature = "test-seams")]
    if harness::named().is_some() {
        return HARNESS_RECHECK_INTERVAL;
    }
    RECHECK_INTERVAL
}

pub fn check_harness() {
    #[cfg(feature = "test-seams")]
    harness::check();
}

pub fn harness_variable() -> Option<(&'static str, std::ffi::OsString)> {
    #[cfg(feature = "test-seams")]
    if let Some(harness) = harness::named() {
        return Some((harness::SOCKET_VARIABLE, harness.socket().into()));
    }
    None
}

pub async fn barrier(name: &'static str) {
    #[cfg(feature = "test-seams")]
    if let Some(harness) = harness::named() {
        let waited = tokio::task::spawn_blocking(move || harness.barrier(name)).await;
        waited.expect("the barrier's wait panicked");
    }
    #[cfg(not(feature = "test-seams"))]
    let _ = name;
}

pub fn barrier_blocking(name: &'static str) {
    #[cfg(feature = "test-seams")]
    if let Some(harness) = harness::named() {
        harness.barrier(name);
    }
    #[cfg(not(feature = "test-seams"))]
    let _ = name;
}

pub fn count(name: &'static str) {
    #[cfg(feature = "test-seams")]
    if let Some(harness) = harness::named() {
        harness.count(name);
    }
    #[cfg(not(feature = "test-seams"))]
    let _ = name;
}

#[cfg(feature = "test-seams")]
mod harness {
    use std::fs::File;
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::fs::FileExt;
    use std::os::unix::net::UnixStream;
    use std::path::PathBuf;
    use std::sync::{Mutex, OnceLock};
    use std::time::Duration;

    static IDLE: Mutex<Vec<BufReader<UnixStream>>> = Mutex::new(Vec::new());

    pub const PROTOCOL: &str = "TETRAL_TEST_SEAMS_V1";
    pub const SOCKET_VARIABLE: &str = "TETRAL_TEST_SEAMS";
    const CLOCK_EXTENSION: &str = "clock";

    #[derive(Debug)]
    pub struct Harness {
        socket: PathBuf,
        clock: Option<File>,
    }

    static HARNESS: OnceLock<Option<Harness>> = OnceLock::new();

    pub fn named() -> Option<&'static Harness> {
        HARNESS
            .get_or_init(|| {
                std::env::var_os(SOCKET_VARIABLE).map(|socket| {
                    let socket = PathBuf::from(socket);
                    let clock = File::open(socket.with_extension(CLOCK_EXTENSION)).ok();
                    Harness { socket, clock }
                })
            })
            .as_ref()
    }

    pub fn check() {
        if let Some(harness) = named() {
            harness.asked_clock();
        }
    }

    impl Harness {
        pub fn socket(&self) -> &std::path::Path {
            &self.socket
        }

        fn request(&self, operation: &str, name: Option<&str>) -> String {
            let mut line = format!("{PROTOCOL} {} {operation}", std::process::id());
            if let Some(name) = name {
                assert!(
                    !name.is_empty() && name.bytes().all(|byte| byte.is_ascii_graphic()),
                    "a seam name is one printable ASCII word"
                );
                line.push(' ');
                line.push_str(name);
            }
            line.push('\n');
            let socket = &self.socket;
            let idle = IDLE.lock().unwrap_or_else(|held| held.into_inner()).pop();
            let mut connection = idle.unwrap_or_else(|| {
                BufReader::new(UnixStream::connect(socket).unwrap_or_else(|error| {
                    panic!(
                        "the test harness at {} does not answer: {error}",
                        socket.display()
                    )
                }))
            });
            connection
                .get_mut()
                .write_all(line.as_bytes())
                .expect("the test harness takes the request");
            let mut answer = String::new();
            connection
                .read_line(&mut answer)
                .expect("the test harness answers");
            if answer.ends_with('\n') {
                IDLE.lock()
                    .unwrap_or_else(|held| held.into_inner())
                    .push(connection);
            }
            answer.trim_end().to_owned()
        }

        pub fn clock(&self) -> Duration {
            let Some(file) = &self.clock else {
                return self.asked_clock();
            };
            loop {
                let mut reading = [0; 16];
                file.read_exact_at(&mut reading, 0).unwrap_or_else(|error| {
                    panic!(
                        "the clock of the test harness at {}: {error}",
                        self.socket.display()
                    )
                });
                let (first, second) = reading.split_at(8);
                if first == second {
                    let nanoseconds = first.try_into().expect("eight bytes");
                    return Duration::from_nanos(u64::from_le_bytes(nanoseconds));
                }
            }
        }

        fn asked_clock(&self) -> Duration {
            let answer = self.request("clock", None);
            Duration::from_nanos(
                answer.parse().unwrap_or_else(|_| {
                    panic!("the test harness answered the clock with {answer:?}")
                }),
            )
        }

        pub fn barrier(&self, name: &str) {
            let answer = self.request("barrier", Some(name));
            assert_eq!(
                answer, "released",
                "the test harness answered barrier {name}"
            );
        }

        pub fn count(&self, name: &str) {
            let answer = self.request("count", Some(name));
            assert_eq!(answer, "ok", "the test harness answered counter {name}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn without_a_harness_a_wait_reads_the_clock_again_at_least_once_per_second() {
        assert_eq!(recheck_interval(), Duration::from_secs(1));
    }
}
