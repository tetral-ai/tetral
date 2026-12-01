use std::path::{Path, PathBuf};

use http_body_util::BodyExt;
use tetral_runtime_server::config::SessionCount;
use tetral_runtime_server::http_server::PodHttp;
use tetral_runtime_server::placement::{ContainerMemory, Placement, container_memory};
use tetral_runtime_server::state::{Readiness, pod_state};
use tetral_runtime_testkit::pod_harness::recorded_telemetry;
use tetral_runtime_testkit::{TestClock, run};

struct CgroupDirectory {
    path: PathBuf,
}

impl CgroupDirectory {
    fn new(name: &str, files: &[(&str, &str)]) -> CgroupDirectory {
        let path =
            std::env::temp_dir().join(format!("tetral-pod-http-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        for (file, content) in files {
            let file = path.join(file);
            std::fs::create_dir_all(file.parent().expect("a cgroup file has a directory"))
                .expect("the test's cgroup directory is created");
            std::fs::write(file, content).expect("the test's cgroup file is written");
        }
        std::fs::create_dir_all(&path).expect("the test's cgroup directory is created");
        CgroupDirectory { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for CgroupDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

async fn answers(http: &PodHttp) -> Vec<(&'static str, u16, String)> {
    let mut answers = Vec::new();
    for path in ["/health", "/ready", "/metrics/placement", "/other"] {
        let response = http.route(path).await;
        let status = response.status().as_u16();
        let body = response
            .into_body()
            .collect()
            .await
            .map(|collected| String::from_utf8_lossy(&collected.to_bytes()).into_owned())
            .unwrap_or_default();
        answers.push((path, status, body));
    }
    answers
}

fn placement(ready: u8, memory: &str) -> String {
    format!(
        "# HELP runtimepod_ready Runtime Pod readiness state.\n\
         # TYPE runtimepod_ready gauge\n\
         runtimepod_ready {ready}\n\
         # HELP runtimepod_accepting_commands Runtime Pod command admission state.\n\
         # TYPE runtimepod_accepting_commands gauge\n\
         runtimepod_accepting_commands {ready}\n\
         # HELP runtimepod_session_capacity Configured local Session capacity.\n\
         # TYPE runtimepod_session_capacity gauge\n\
         runtimepod_session_capacity 256\n\
         # HELP runtimepod_active_sessions Runtime Pod hot-state sessions currently resident.\n\
         # TYPE runtimepod_active_sessions gauge\n\
         runtimepod_active_sessions 0\n{memory}"
    )
}

const MEMORY: &str = "# HELP runtimepod_container_memory_usage_bytes Current container cgroup memory usage.\n\
                      # TYPE runtimepod_container_memory_usage_bytes gauge\n\
                      runtimepod_container_memory_usage_bytes 1048576\n\
                      # HELP runtimepod_container_memory_limit_bytes Finite container cgroup memory limit.\n\
                      # TYPE runtimepod_container_memory_limit_bytes gauge\n\
                      runtimepod_container_memory_limit_bytes 8589934592\n";

#[test]
fn the_http_server_answers_the_probes_and_the_placement_page_before_and_after_the_pod_is_ready() {
    let bounded = CgroupDirectory::new(
        "bounded",
        &[
            ("memory.current", "1048576\n"),
            ("memory.max", "8589934592\n"),
        ],
    );
    let unbounded = CgroupDirectory::new(
        "unbounded",
        &[("memory.current", "1048576\n"), ("memory.max", "max\n")],
    );
    run(TestClock::Paused, async {
        let mut got = Vec::new();
        for directory in [&bounded, &unbounded] {
            let recorded = recorded_telemetry();
            let metrics = recorded.telemetry.metrics();
            let (state, owner) = pod_state(&metrics, SessionCount(256));
            let http = PodHttp::new(state, Placement::new(directory.path().to_owned(), metrics));
            let before = answers(&http).await;
            owner.set(Readiness::Ready);
            got.push((before, answers(&http).await));
        }
        let expected = |ready: u8, memory: &str| {
            vec![
                ("/health", 200, r#"{"ok":true}"#.to_owned()),
                (
                    "/ready",
                    if ready == 1 { 200 } else { 503 },
                    format!(r#"{{"ready":{}}}"#, ready == 1),
                ),
                ("/metrics/placement", 200, placement(ready, memory)),
                ("/other", 404, "not found".to_owned()),
            ]
        };
        assert_eq!(
            got,
            vec![
                (expected(0, MEMORY), expected(1, MEMORY)),
                (expected(0, ""), expected(1, "")),
            ]
        );
    });
}

#[test]
fn the_memory_reading_takes_a_bounded_limit_from_cgroup_v2_and_falls_back_to_v1_only_when_v2_is_absent()
 {
    let largest = ((1_u64 << 53) - 1).to_string();
    let one_more = (1_u64 << 53).to_string();
    let unbounded = (1_u64 << 60).to_string();
    let cases: Vec<(&str, Vec<(&str, &str)>)> = vec![
        (
            "v2",
            vec![("memory.current", "10\n"), ("memory.max", "20\n")],
        ),
        (
            "v2 unlimited beside v1",
            vec![
                ("memory.current", "10\n"),
                ("memory.max", "max\n"),
                ("memory/memory.usage_in_bytes", "30\n"),
                ("memory/memory.limit_in_bytes", "40\n"),
            ],
        ),
        (
            "v1 alone",
            vec![
                ("memory/memory.usage_in_bytes", "30\n"),
                ("memory/memory.limit_in_bytes", "40\n"),
            ],
        ),
        (
            "limit zero",
            vec![("memory.current", "10\n"), ("memory.max", "0\n")],
        ),
        (
            "usage not a number",
            vec![("memory.current", "1a\n"), ("memory.max", "20\n")],
        ),
        (
            "largest exact limit",
            vec![("memory.current", "10\n"), ("memory.max", &largest)],
        ),
        (
            "one byte more",
            vec![("memory.current", "10\n"), ("memory.max", &one_more)],
        ),
        (
            "2^60",
            vec![("memory.current", "10\n"), ("memory.max", &unbounded)],
        ),
        ("none", vec![]),
    ];
    let directories: Vec<(&str, CgroupDirectory)> = cases
        .iter()
        .enumerate()
        .map(|(index, (name, files))| {
            (*name, CgroupDirectory::new(&format!("case-{index}"), files))
        })
        .collect();
    run(TestClock::Paused, async {
        let mut got = Vec::new();
        for (name, directory) in &directories {
            got.push((*name, container_memory(directory.path()).await));
        }
        let reading = |usage_bytes, limit_bytes| {
            Some(ContainerMemory {
                usage_bytes,
                limit_bytes,
            })
        };
        assert_eq!(
            got,
            vec![
                ("v2", reading(10, 20)),
                ("v2 unlimited beside v1", None),
                ("v1 alone", reading(30, 40)),
                ("limit zero", None),
                ("usage not a number", None),
                ("largest exact limit", reading(10, (1 << 53) - 1)),
                ("one byte more", None),
                ("2^60", None),
                ("none", None),
            ]
        );
    });
}
