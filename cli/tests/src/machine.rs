use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};

use crate::app_server::{AppServer, wait_until};
use crate::binaries;
use crate::record::Case;
use crate::reference::ReferenceServer;
use crate::run::Tetral;
use crate::seams::Seams;

pub const INSTANCE: &str = "inst_one";
pub const CREDENTIAL: &str = "ccred_one";
pub const KEY: &str = "tetral_ck_connection_one";
pub const EXPIRES_AT: &str = "2099-01-01T00:00:00Z";
pub const ENGINE_START: &str = "2030-01-01T00:00:00Z";
pub const CLI_START: Duration = Duration::from_secs(1_000);
pub const FIRST_CONNECTION: &str = "conn_1";

pub const TOOL_EXECUTION_VARIABLE: &str = "TETRAL_TEST_TOOL_EXECUTION";

pub const SYSTEM_PATH: &str = "/usr/bin:/bin";

pub fn tool_execution_fragment() -> String {
    let path = crate::repository_root().join("protocol/tool-execution-v1.fixtures.json");
    let fixtures: Vec<Value> =
        serde_json::from_slice(&std::fs::read(&path).expect("the tool fixtures")).unwrap();
    let ready = fixtures
        .iter()
        .find(|fixture| fixture["name"] == "ready_direct_and_disabled")
        .expect("the fixture ready_direct_and_disabled");
    ready["value"]["tool_execution"].to_string()
}

pub fn seconds(value: f64) -> Duration {
    Duration::from_secs_f64(value)
}

pub fn credential(instance: &str, credential: &str, key: &str, state: &str) -> Value {
    json!({
        "instance_id": instance,
        "credential_id": credential,
        "connection_key": key,
        "expires_at": EXPIRES_AT,
        "state": state,
    })
}

pub fn engine(credentials: &[Value], more: Value) -> ReferenceServer {
    let mut input = json!({ "credentials": credentials, "clock_start": ENGINE_START });
    if let (Some(input), Value::Object(more)) = (input.as_object_mut(), more) {
        input.extend(more);
    }
    ReferenceServer::start(&input)
}

pub fn one_credential_engine() -> ReferenceServer {
    engine(
        &[credential(INSTANCE, CREDENTIAL, KEY, "active")],
        json!({}),
    )
}

pub fn bootstrap(server_url: &str, instance: &str, credential: &str, key: &str) -> Value {
    json!({
        "server_url": server_url,
        "instance_id": instance,
        "credential_id": credential,
        "connection_key": key,
        "expires_at": EXPIRES_AT,
    })
}

pub struct Machine {
    pub app_server: AppServer,
    pub seams: Seams,
    pub root: PathBuf,
}

impl Machine {
    pub fn start(case: &mut Case, directory: &Path, bootstrap: &Value) -> Machine {
        Machine::start_in(
            case,
            directory,
            bootstrap,
            &crate::workspace_dir().join("tests"),
        )
    }

    pub fn start_with_tools(case: &mut Case, directory: &Path, bootstrap: &Value) -> Machine {
        Machine::start_with(
            case,
            directory,
            bootstrap,
            &crate::workspace_dir().join("tests"),
            &tool_environment(),
        )
    }

    pub fn start_with_tools_and(
        case: &mut Case,
        directory: &Path,
        bootstrap: &Value,
        arguments: &[&str],
    ) -> Machine {
        let mut command_line = vec!["run"];
        command_line.extend_from_slice(arguments);
        let mut server_run =
            Tetral::new(command_line).current_dir(&crate::workspace_dir().join("tests"));
        for (name, value) in tool_environment() {
            server_run = server_run.env(name, value);
        }
        Machine::start_as(case, directory, bootstrap, server_run)
    }

    pub fn start_with_tools_from(
        case: &mut Case,
        directory: &Path,
        bootstrap: &Value,
        tetral: &Path,
        path: &str,
    ) -> Machine {
        let server_run = Tetral::at(tetral, ["run"])
            .current_dir(&crate::workspace_dir().join("tests"))
            .env(TOOL_EXECUTION_VARIABLE, tool_execution_fragment())
            .env("PATH", path);
        Machine::start_as(case, directory, bootstrap, server_run)
    }

    pub fn start_in(
        case: &mut Case,
        directory: &Path,
        bootstrap: &Value,
        working_directory: &Path,
    ) -> Machine {
        Machine::start_with(case, directory, bootstrap, working_directory, &[])
    }

    pub fn start_under(
        case: &mut Case,
        directory: &Path,
        bootstrap: &Value,
        program: &str,
        arguments: &[OsString],
    ) -> Machine {
        let mut command_line = arguments.to_vec();
        command_line.push(binaries::tetral().into());
        command_line.push(OsString::from("run"));
        Machine::start_as(
            case,
            directory,
            bootstrap,
            Tetral::at(Path::new(program), command_line),
        )
    }

    pub fn start_with(
        case: &mut Case,
        directory: &Path,
        bootstrap: &Value,
        working_directory: &Path,
        environment: &[(&str, String)],
    ) -> Machine {
        let mut server_run = Tetral::new(["run"]).current_dir(working_directory);
        for (name, value) in environment {
            server_run = server_run.env(name, value);
        }
        Machine::start_as(case, directory, bootstrap, server_run)
    }

    pub fn start_as(
        case: &mut Case,
        directory: &Path,
        bootstrap: &Value,
        server_run: Tetral,
    ) -> Machine {
        Machine::start_prepared(case, directory, bootstrap, server_run, |_| {})
    }

    pub fn start_prepared(
        case: &mut Case,
        directory: &Path,
        bootstrap: &Value,
        server_run: Tetral,
        prepare: impl FnOnce(&Path),
    ) -> Machine {
        std::fs::create_dir_all(directory).unwrap();
        let root = directory.join("root");
        let run = Tetral::new(["configure", "--from-stdin"])
            .home(&root)
            .stdin(serde_json::to_vec(bootstrap).unwrap())
            .run();
        case.command("tetral configure --from-stdin", &run.exit());
        assert_eq!(run.object(), json!({}));
        prepare(&root);
        let seams = Seams::serve(directory, CLI_START);
        let app_server = AppServer::start(server_run.home(&root).seams(&seams), &root);
        case.command("tetral run", "running");
        Machine {
            app_server,
            seams,
            root,
        }
    }

    pub fn run(root: &Path, seams: &Seams) -> AppServer {
        let server_run = Tetral::new(["run"]).home(root).seams(seams);
        AppServer::start(server_run, root)
    }

    pub fn run_with_tools(root: &Path, seams: &Seams) -> AppServer {
        let mut server_run = Tetral::new(["run"])
            .home(root)
            .seams(seams)
            .current_dir(&crate::workspace_dir().join("tests"));
        for (name, value) in tool_environment() {
            server_run = server_run.env(name, value);
        }
        AppServer::start(server_run, root)
    }

    pub fn status(&self) -> Value {
        self.app_server.status()
    }

    pub fn wait_for(&self, state: &str) -> Value {
        let mut seen = Value::Null;
        wait_until(&format!("connection_state {state}"), || {
            seen = self.status();
            seen["connection_state"] == state
        });
        seen
    }

    pub fn settle(&self) {
        let start = self.seams.count("connection.checked");
        wait_until("two checks of the Connection owner", || {
            self.status();
            self.seams.count("connection.checked") >= start + 2
        });
    }

    pub fn advance(&self, step: Duration) {
        self.seams.advance(step);
        self.settle();
    }

    pub fn attempts(&self) -> u64 {
        self.seams.count("connection.attempt")
    }

    pub fn routed(&self) -> u64 {
        self.seams.count("route.session")
    }

    pub fn state(&self) -> Value {
        self.status()["connection_state"].clone()
    }
}

pub fn tool_environment() -> [(&'static str, String); 2] {
    [
        (TOOL_EXECUTION_VARIABLE, tool_execution_fragment()),
        ("PATH", SYSTEM_PATH.to_owned()),
    ]
}

pub const TASK_PARENTS_VARIABLE: &str = "TETRAL_TESTS_TASK_PARENTS";

pub fn list_task_parent(root: &Path) {
    let Some(list) = std::env::var_os(TASK_PARENTS_VARIABLE) else {
        return;
    };
    let line = format!("{}\n", task_parent(root).display());
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&list)
        .and_then(|mut file| std::io::Write::write_all(&mut file, line.as_bytes()))
        .unwrap_or_else(|error| panic!("cannot add to {}: {error}", Path::new(&list).display()));
}

pub fn task_parent(root: &Path) -> PathBuf {
    use sha2::{Digest, Sha256};
    let canonical = root.canonicalize().unwrap_or_else(|_| {
        let existing = root
            .ancestors()
            .find(|each| each.canonicalize().is_ok())
            .expect("an absolute state root");
        existing
            .canonicalize()
            .unwrap()
            .join(root.strip_prefix(existing).unwrap())
    });
    let digest = Sha256::digest(canonical.as_os_str().as_encoded_bytes());
    let hex: String = digest[..4]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    Path::new("/tmp")
        .canonicalize()
        .expect("/tmp exists")
        .join(format!("tetral-{hex}"))
}

pub fn wait_for_requests(engine: &ReferenceServer, endpoint: &str, count: usize) -> Vec<Value> {
    let mut seen = Vec::new();
    wait_until(&format!("{count} {endpoint} requests"), || {
        seen = engine.requests(endpoint);
        seen.len() >= count
    });
    seen
}

pub fn wait_for_received(engine: &ReferenceServer, endpoint: &str, count: usize) -> Vec<Value> {
    let mut seen = Vec::new();
    wait_until(&format!("{count} accepted {endpoint} messages"), || {
        seen = engine.received(endpoint);
        seen.len() >= count
    });
    seen
}

pub fn send(engine: &ReferenceServer, event: Value) {
    engine.control("send", json!({ "instance_id": INSTANCE, "event": event }));
}

pub fn send_data(engine: &ReferenceServer, data: &str) {
    engine.control("send", json!({ "instance_id": INSTANCE, "data": data }));
}

pub fn send_invalid(engine: &ReferenceServer, data: &str) {
    engine.outside_contract(|| send_data(engine, data));
}

pub fn answer_fault(engine: &ReferenceServer, fault: Value) {
    engine.control("answer", fault);
}
