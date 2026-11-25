use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::SystemTime;

const PROBE_FILE: &str = "lint_probes.rs";
const PROBE_HEADER: &str = "pub async fn probe_future() {}\n";

struct Probe {
    listed: Option<&'static str>,
    code: &'static str,
    source: &'static str,
}

const LISTED_PROBES: &[Probe] = &[
    Probe {
        listed: Some("std::thread::spawn"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_spawn() { let _ = std::thread::spawn(|| ()); }",
    },
    Probe {
        listed: Some("std::thread::Builder::spawn"),
        code: "clippy::disallowed_methods",
        source: "pub fn builder_spawn() { let _ = std::thread::Builder::new().spawn(|| ()); }",
    },
    Probe {
        listed: Some("std::thread::Builder::spawn_scoped"),
        code: "clippy::disallowed_methods",
        source: "pub fn builder_spawn_scoped<'s, 'e>(scope: &'s std::thread::Scope<'s, 'e>) { let _ = std::thread::Builder::new().spawn_scoped(scope, || ()); }",
    },
    Probe {
        listed: Some("std::thread::scope"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_scope() { std::thread::scope(|_| ()); }",
    },
    Probe {
        listed: Some("std::thread::sleep"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_sleep() { std::thread::sleep(std::time::Duration::ZERO); }",
    },
    Probe {
        listed: Some("std::thread::park"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_park() { std::thread::park(); }",
    },
    Probe {
        listed: Some("std::thread::park_timeout"),
        code: "clippy::disallowed_methods",
        source: "pub fn thread_park_timeout() { std::thread::park_timeout(std::time::Duration::ZERO); }",
    },
    Probe {
        listed: Some("std::thread::JoinHandle::join"),
        code: "clippy::disallowed_methods",
        source: "pub fn join_handle_join(handle: std::thread::JoinHandle<()>) { let _ = handle.join(); }",
    },
    Probe {
        listed: Some("std::thread::ScopedJoinHandle::join"),
        code: "clippy::disallowed_methods",
        source: "pub fn scoped_join_handle_join(handle: std::thread::ScopedJoinHandle<'_, ()>) { let _ = handle.join(); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::channel"),
        code: "clippy::disallowed_methods",
        source: "pub fn mpsc_channel() { let _ = std::sync::mpsc::channel::<()>(); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::sync_channel"),
        code: "clippy::disallowed_methods",
        source: "pub fn mpsc_sync_channel() { let _ = std::sync::mpsc::sync_channel::<()>(1); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::Receiver::recv"),
        code: "clippy::disallowed_methods",
        source: "pub fn receiver_recv(receiver: &std::sync::mpsc::Receiver<()>) { let _ = receiver.recv(); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::Receiver::recv_timeout"),
        code: "clippy::disallowed_methods",
        source: "pub fn receiver_recv_timeout(receiver: &std::sync::mpsc::Receiver<()>) { let _ = receiver.recv_timeout(std::time::Duration::ZERO); }",
    },
    Probe {
        listed: Some("std::time::Instant::now"),
        code: "clippy::disallowed_methods",
        source: "pub fn instant_now() { let _ = std::time::Instant::now(); }",
    },
    Probe {
        listed: Some("std::time::SystemTime::now"),
        code: "clippy::disallowed_methods",
        source: "pub fn system_time_now() { let _ = std::time::SystemTime::now(); }",
    },
    Probe {
        listed: Some("std::process::exit"),
        code: "clippy::disallowed_methods",
        source: "pub fn process_exit() -> ! { std::process::exit(0) }",
    },
    Probe {
        listed: Some("std::process::abort"),
        code: "clippy::disallowed_methods",
        source: "pub fn process_abort() -> ! { std::process::abort() }",
    },
    Probe {
        listed: Some("std::sync::Mutex"),
        code: "clippy::disallowed_types",
        source: "pub fn mutex(_: &std::sync::Mutex<()>) {}",
    },
    Probe {
        listed: Some("std::sync::RwLock"),
        code: "clippy::disallowed_types",
        source: "pub fn rw_lock(_: &std::sync::RwLock<()>) {}",
    },
    Probe {
        listed: Some("std::sync::Condvar"),
        code: "clippy::disallowed_types",
        source: "pub fn condvar(_: &std::sync::Condvar) {}",
    },
    Probe {
        listed: Some("std::sync::Barrier"),
        code: "clippy::disallowed_types",
        source: "pub fn barrier(_: &std::sync::Barrier) {}",
    },
    Probe {
        listed: Some("std::sync::mpsc::Receiver::iter"),
        code: "clippy::disallowed_methods",
        source: "pub fn receiver_iter(receiver: &std::sync::mpsc::Receiver<()>) { let _ = receiver.iter().next(); }",
    },
    Probe {
        listed: Some("std::sync::mpsc::SyncSender::send"),
        code: "clippy::disallowed_methods",
        source: "pub fn sync_sender_send(sender: &std::sync::mpsc::SyncSender<()>) { let _ = sender.send(()); }",
    },
    Probe {
        listed: Some("std::time::Instant::elapsed"),
        code: "clippy::disallowed_methods",
        source: "pub fn instant_elapsed(start: std::time::Instant) -> std::time::Duration { start.elapsed() }",
    },
    Probe {
        listed: Some("std::time::SystemTime::elapsed"),
        code: "clippy::disallowed_methods",
        source: "pub fn system_time_elapsed(start: std::time::SystemTime) { let _ = start.elapsed(); }",
    },
    Probe {
        listed: Some("std::process::Command::spawn"),
        code: "clippy::disallowed_methods",
        source: "pub fn command_spawn(command: &mut std::process::Command) { let _ = command.spawn(); }",
    },
    Probe {
        listed: Some("std::process::Command::output"),
        code: "clippy::disallowed_methods",
        source: "pub fn command_output(command: &mut std::process::Command) { let _ = command.output(); }",
    },
    Probe {
        listed: Some("std::process::Command::status"),
        code: "clippy::disallowed_methods",
        source: "pub fn command_status(command: &mut std::process::Command) { let _ = command.status(); }",
    },
    Probe {
        listed: Some("std::process::Child::wait"),
        code: "clippy::disallowed_methods",
        source: "pub fn child_wait(child: &mut std::process::Child) { let _ = child.wait(); }",
    },
    Probe {
        listed: Some("std::process::Child::wait_with_output"),
        code: "clippy::disallowed_methods",
        source: "pub fn child_wait_with_output(child: std::process::Child) { let _ = child.wait_with_output(); }",
    },
    Probe {
        listed: Some("std::io::stdin"),
        code: "clippy::disallowed_methods",
        source: "pub fn stdin() { let _ = std::io::stdin(); }",
    },
    Probe {
        listed: Some("std::io::stdout"),
        code: "clippy::disallowed_methods",
        source: "pub fn stdout() { let _ = std::io::stdout(); }",
    },
    Probe {
        listed: Some("std::io::stderr"),
        code: "clippy::disallowed_methods",
        source: "pub fn stderr() { let _ = std::io::stderr(); }",
    },
    Probe {
        listed: Some("std::sync::Once"),
        code: "clippy::disallowed_types",
        source: "pub fn once(_: &std::sync::Once) {}",
    },
    Probe {
        listed: Some("std::sync::OnceLock"),
        code: "clippy::disallowed_types",
        source: "pub fn once_lock(_: &std::sync::OnceLock<()>) {}",
    },
    Probe {
        listed: Some("std::sync::LazyLock"),
        code: "clippy::disallowed_types",
        source: "pub fn lazy_lock(_: &std::sync::LazyLock<()>) {}",
    },
    Probe {
        listed: Some("std::sync::mpsc::Sender"),
        code: "clippy::disallowed_types",
        source: "pub fn sender(_: &std::sync::mpsc::Sender<()>) {}",
    },
    Probe {
        listed: Some("std::sync::mpsc::SyncSender"),
        code: "clippy::disallowed_types",
        source: "pub fn sync_sender(_: &std::sync::mpsc::SyncSender<()>) {}",
    },
    Probe {
        listed: Some("std::sync::mpsc::Receiver"),
        code: "clippy::disallowed_types",
        source: "pub fn receiver(_: &std::sync::mpsc::Receiver<()>) {}",
    },
];

const LATE_PROBES: &[Probe] = &[
    Probe {
        listed: None,
        code: "clippy::unwrap_used",
        source: "pub fn unwrap(value: Option<u8>) -> u8 { value.unwrap() }",
    },
    Probe {
        listed: None,
        code: "clippy::expect_used",
        source: "pub fn expect(value: Option<u8>) -> u8 { value.expect(\"present\") }",
    },
    Probe {
        listed: None,
        code: "clippy::print_stdout",
        source: "pub fn print_stdout() { println!(\"out\"); }",
    },
    Probe {
        listed: None,
        code: "clippy::print_stderr",
        source: "pub fn print_stderr() { eprintln!(\"err\"); }",
    },
    Probe {
        listed: None,
        code: "clippy::dbg_macro",
        source: "pub fn dbg_macro(value: u8) -> u8 { dbg!(value) }",
    },
    Probe {
        listed: None,
        code: "unused_must_use",
        source: "pub fn unawaited_future() { probe_future(); }",
    },
    Probe {
        listed: None,
        code: "clippy::let_underscore_future",
        source: "pub fn dropped_future() { let _ = probe_future(); }",
    },
];

const EARLY_PROBES: &[Probe] = &[Probe {
    listed: None,
    code: "unsafe_code",
    source: "pub fn unsafe_block() -> u8 { unsafe { std::mem::zeroed() } }",
}];

const FORBIDDEN_LINTS: &[&str] = &[
    "unsafe_code",
    "unused_must_use",
    "clippy::unwrap_used",
    "clippy::expect_used",
    "clippy::print_stdout",
    "clippy::print_stderr",
    "clippy::dbg_macro",
    "clippy::let_underscore_future",
    "clippy::disallowed_methods",
    "clippy::disallowed_macros",
    "clippy::disallowed_types",
];

const LOWERED_LINT_CODE: &str = "E0453";

struct ProbedCrate {
    package: &'static str,
    directory: &'static str,
    root_file: &'static str,
    listed: bool,
}

const PROBED_CRATES: &[ProbedCrate] = &[
    ProbedCrate {
        package: "tetral-observability",
        directory: "internal/rs-observability",
        root_file: "lib.rs",
        listed: false,
    },
    ProbedCrate {
        package: "tetral-runtime-kernel",
        directory: "services/agent-runtime/crates/kernel",
        root_file: "lib.rs",
        listed: false,
    },
    ProbedCrate {
        package: "tetral-runtime-core",
        directory: "services/agent-runtime/crates/core",
        root_file: "lib.rs",
        listed: true,
    },
    ProbedCrate {
        package: "tetral-runtime-ports",
        directory: "services/agent-runtime/crates/ports",
        root_file: "lib.rs",
        listed: true,
    },
    ProbedCrate {
        package: "tetral-runtime-pod",
        directory: "services/agent-runtime/crates/pod",
        root_file: "lib.rs",
        listed: true,
    },
];

struct ProbeLine {
    listed: Option<&'static str>,
    code: &'static str,
    source: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Refusal {
    package: &'static str,
    line: u64,
    code: String,
}

type Refusals = BTreeSet<Refusal>;

struct Diagnostics {
    refused: Refusals,
    elsewhere: Vec<String>,
}

#[test]
fn every_listed_item_has_a_probe() {
    let clippy = fs::read_to_string(workspace().join("clippy.toml"))
        .expect("the workspace clippy.toml is readable");
    let listed: BTreeSet<String> = clippy
        .lines()
        .filter_map(|line| {
            line.split_once("path = \"")
                .and_then(|(_, rest)| rest.split_once('"'))
                .map(|(path, _)| path.to_owned())
        })
        .collect();
    let probed: BTreeSet<String> = LISTED_PROBES
        .iter()
        .filter_map(|probe| probe.listed)
        .map(str::to_owned)
        .collect();
    assert_eq!(
        listed, probed,
        "each item of clippy.toml's lists needs one probe here"
    );
}

#[test]
fn the_lints_refuse_each_forbidden_item_by_name() {
    let copy = ProbeCopy::new();
    copy.assert_clean();
    let late: Vec<ProbeLine> = LATE_PROBES
        .iter()
        .chain(LISTED_PROBES)
        .map(|probe| ProbeLine {
            listed: probe.listed,
            code: probe.code,
            source: probe.source.to_owned(),
        })
        .collect();
    let early: Vec<ProbeLine> = EARLY_PROBES
        .iter()
        .map(|probe| ProbeLine {
            listed: probe.listed,
            code: probe.code,
            source: probe.source.to_owned(),
        })
        .chain(
            FORBIDDEN_LINTS
                .iter()
                .enumerate()
                .map(|(index, lint)| ProbeLine {
                    listed: None,
                    code: LOWERED_LINT_CODE,
                    source: format!("#[allow({lint})] pub fn lowered_{index}() {{}}"),
                }),
        )
        .collect();
    let mut failures = Vec::new();
    for probed in PROBED_CRATES {
        for (pass, probes) in [("late", &late), ("early", &early)] {
            let (expected, accepted) = expectations(probed, probes);
            let diagnostics = copy.probe(probed, probes);
            let missing: Vec<&Refusal> = expected.difference(&diagnostics.refused).collect();
            if !missing.is_empty() {
                failures.push(format!(
                    "{} ({pass} pass) did not refuse these probes by name: {missing:#?}",
                    probed.package
                ));
            }
            let wrongly: Vec<&Refusal> = accepted.intersection(&diagnostics.refused).collect();
            if !wrongly.is_empty() {
                failures.push(format!(
                    "a list refused an item in {}, which it does not govern ({pass} pass): {wrongly:#?}",
                    probed.package
                ));
            }
            if !diagnostics.elsewhere.is_empty() {
                failures.push(format!(
                    "{} ({pass} pass) reported errors outside its probe module, so its dependencies did not compile: {:#?}",
                    probed.package, diagnostics.elsewhere
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn expectations(probed: &ProbedCrate, probes: &[ProbeLine]) -> (Refusals, Refusals) {
    let mut expected = BTreeSet::new();
    let mut accepted = BTreeSet::new();
    for (index, probe) in probes.iter().enumerate() {
        let refusal = Refusal {
            package: probed.package,
            line: index as u64 + 2,
            code: probe.code.to_owned(),
        };
        if probed.listed || probe.listed.is_none() {
            expected.insert(refusal);
        } else {
            accepted.insert(refusal);
        }
    }
    (expected, accepted)
}

struct ProbeCopy {
    root: PathBuf,
    target: PathBuf,
    pristine: SystemTime,
}

impl ProbeCopy {
    fn new() -> ProbeCopy {
        let tmp = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
        let root = tmp.join("lint-probes").join("workspace");
        if root.exists() {
            fs::remove_dir_all(&root).expect("the previous probe copy is removed");
        }
        let repository = workspace().join("../..");
        let runtime = repository.join("services/agent-runtime");
        fs::create_dir_all(root.join("services/agent-runtime"))
            .expect("the probe directory is created");
        for file in [
            "Cargo.toml",
            "Cargo.lock",
            "clippy.toml",
            "rust-toolchain.toml",
        ] {
            fs::copy(
                runtime.join(file),
                root.join("services/agent-runtime").join(file),
            )
            .expect("the workspace file is copied");
        }
        copy_tree(
            &runtime.join("crates"),
            &root.join("services/agent-runtime/crates"),
        );
        copy_tree(
            &repository.join("internal/rs-observability"),
            &root.join("internal/rs-observability"),
        );
        fs::create_dir_all(root.join("internal/ts-observability/src"))
            .expect("the probe directory is created");
        fs::copy(
            repository.join("internal/ts-observability/src/fields.json"),
            root.join("internal/ts-observability/src/fields.json"),
        )
        .expect("the shared field table is copied");
        for probed in PROBED_CRATES {
            let source = root.join(probed.directory).join("src");
            fs::write(source.join(PROBE_FILE), "").expect("the probe module is written");
            let root_file = source.join(probed.root_file);
            let mut text = fs::read_to_string(&root_file).expect("the crate root is readable");
            text.push_str("\nmod lint_probes;\n");
            fs::write(&root_file, text).expect("the crate root names the probe module");
        }
        let pristine = fs::metadata(
            root.join(PROBED_CRATES[0].directory)
                .join("src")
                .join(PROBE_FILE),
        )
        .and_then(|metadata| metadata.modified())
        .expect("the probe module's time is readable");
        ProbeCopy {
            root,
            target: tmp.join("lint-probes-target"),
            pristine,
        }
    }

    fn assert_clean(&self) {
        let output = self.clippy(&["--workspace"]);
        let diagnostics = diagnostics(&output.stdout, None);
        assert!(
            output.status.success() && diagnostics.elsewhere.is_empty(),
            "the probe copy does not pass clippy before any probe is written: {:#?}\n{}",
            diagnostics.elsewhere,
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn probe(&self, probed: &ProbedCrate, probes: &[ProbeLine]) -> Diagnostics {
        let module = self
            .root
            .join(probed.directory)
            .join("src")
            .join(PROBE_FILE);
        let mut source = String::from(PROBE_HEADER);
        for probe in probes {
            source.push_str(&probe.source);
            source.push('\n');
        }
        fs::write(&module, source).expect("the probe module is written");
        let output = self.clippy(&["--package", probed.package]);
        fs::write(&module, "").expect("the probe module is emptied");
        fs::File::options()
            .write(true)
            .open(&module)
            .and_then(|file| file.set_modified(self.pristine))
            .expect("the probe module gets back its time");
        assert!(
            !output.status.success(),
            "cargo clippy accepted every probe in {}",
            probed.package
        );
        diagnostics(&output.stdout, Some(probed))
    }

    fn clippy(&self, selection: &[&str]) -> std::process::Output {
        Command::new(std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into()))
            .current_dir(self.root.join("services/agent-runtime"))
            .env("CARGO_TARGET_DIR", &self.target)
            .args(["clippy", "--locked", "--offline", "--message-format=json"])
            .args(selection)
            .output()
            .expect("cargo clippy starts")
    }
}

fn workspace() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn diagnostics(stdout: &[u8], probed: Option<&ProbedCrate>) -> Diagnostics {
    let mut refused = BTreeSet::new();
    let mut elsewhere = Vec::new();
    for line in String::from_utf8_lossy(stdout).lines() {
        let Ok(record) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if record["reason"] != "compiler-message" || record["message"]["level"] != "error" {
            continue;
        }
        let spans = record["message"]["spans"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let primary: Vec<&serde_json::Value> = spans
            .iter()
            .filter(|span| span["is_primary"] == true)
            .collect();
        if primary.is_empty() {
            continue;
        }
        let code = record["message"]["code"]["code"].as_str();
        for span in primary {
            let file = span["file_name"].as_str().unwrap_or_default();
            match (probed, code, span["line_start"].as_u64()) {
                (Some(probed), Some(code), Some(line))
                    if file.ends_with(&probe_suffix(probed.directory)) =>
                {
                    refused.insert(Refusal {
                        package: probed.package,
                        line,
                        code: code.to_owned(),
                    });
                }
                _ => elsewhere.push(format!(
                    "{file}: {}",
                    record["message"]["message"].as_str().unwrap_or_default()
                )),
            }
        }
    }
    Diagnostics { refused, elsewhere }
}

fn probe_suffix(directory: &str) -> String {
    let name = directory.rsplit('/').next().unwrap_or(directory);
    format!("/{name}/src/{PROBE_FILE}")
}

fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).expect("the probe directory is created");
    for entry in fs::read_dir(from).expect("the source directory is readable") {
        let entry = entry.expect("the directory entry is readable");
        let name = entry.file_name();
        if name == "target" || name == "node_modules" {
            continue;
        }
        let kind = entry.file_type().expect("the entry type is readable");
        if kind.is_dir() {
            copy_tree(&entry.path(), &to.join(&name));
        } else if kind.is_file() {
            fs::copy(entry.path(), to.join(&name)).expect("the file is copied");
        }
    }
}
