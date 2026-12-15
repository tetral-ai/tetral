use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

use serde_json::{Value, json};

use crate::app_server::wait_until;
use crate::machine::{CREDENTIAL, INSTANCE, KEY, Machine, bootstrap, one_credential_engine};
use crate::record::Case;
use crate::reference::ReferenceServer;
use crate::run::{Run, Tetral};

pub const SERVER: &str = "files";

pub struct TestServer {
    directory: PathBuf,
    pub program: PathBuf,
    http: Option<(Child, String)>,
}

impl TestServer {
    pub fn new(directory: &Path, binary: &Path, scenario: Value) -> TestServer {
        std::fs::create_dir_all(directory).unwrap();
        std::fs::write(
            directory.join("scenario.json"),
            serde_json::to_vec(&scenario).unwrap(),
        )
        .unwrap();
        TestServer {
            directory: directory.to_owned(),
            program: binary.to_owned(),
            http: None,
        }
    }

    pub fn ignoring_sigterm(directory: &Path, binary: &Path, scenario: Value) -> TestServer {
        let mut server = TestServer::new(directory, binary, scenario);
        let script = directory.join("server-ignoring-sigterm");
        std::fs::write(
            &script,
            format!(
                "#!/bin/sh\ntrap '' TERM\nexec '{}' \"$@\"\n",
                binary.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
        server.program = script;
        server
    }

    pub fn http(directory: &Path, binary: &Path, scenario: Value) -> TestServer {
        let mut server = TestServer::new(directory, binary, scenario);
        let child = Command::new(binary)
            .arg("--http")
            .arg(server.scenario())
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let port_file = directory.join("port");
        let mut port = None;
        wait_until("the HTTP test server's port", || {
            port = std::fs::read_to_string(&port_file).ok();
            port.is_some()
        });
        let url = format!("http://127.0.0.1:{}/mcp", port.unwrap().trim());
        server.http = Some((child, url));
        server
    }

    fn scenario(&self) -> PathBuf {
        self.directory.join("scenario.json")
    }

    pub fn url(&self) -> Option<&str> {
        self.http.as_ref().map(|(_, url)| url.as_str())
    }

    pub fn add_arguments(&self, name: &str) -> Vec<String> {
        let mut arguments = vec!["mcp".to_owned(), "add".to_owned(), name.to_owned()];
        match self.url() {
            Some(url) => arguments.extend(["--url".to_owned(), url.to_owned()]),
            None => arguments.extend([
                "--".to_owned(),
                self.program.display().to_string(),
                self.scenario().display().to_string(),
            ]),
        }
        arguments
    }

    pub fn add(&self, root: &Path, name: &str) {
        let run = Tetral::new(self.add_arguments(name)).home(root).run();
        assert_eq!(run.status.code(), Some(0), "{}", run.exit());
    }

    pub fn set_scenario(&self, scenario: Value) {
        std::fs::write(self.scenario(), serde_json::to_vec(&scenario).unwrap()).unwrap();
    }

    pub fn effects(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.directory)
            .unwrap()
            .flatten()
            .filter_map(|entry| entry.file_name().into_string().ok())
            .filter(|name| name.starts_with("effect-"))
            .collect();
        names.sort();
        names
    }

    pub fn processes(&self) -> Vec<u32> {
        std::fs::read_to_string(self.directory.join("processes"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| line.parse().ok())
            .collect()
    }

    pub fn wait_for_processes(&self, count: usize) -> Vec<u32> {
        let mut seen = Vec::new();
        wait_until(&format!("{count} test server processes"), || {
            seen = self.processes();
            seen.len() >= count
        });
        seen
    }

    pub fn started(&self, pid: u32) -> Value {
        self.record(pid)
            .into_iter()
            .find_map(|entry| entry.get("started").cloned())
            .expect("a started entry")
    }

    pub fn entries(&self, pid: u32) -> Vec<Value> {
        self.record(pid)
    }

    pub fn messages(&self, pid: u32) -> Vec<Value> {
        self.record(pid)
            .into_iter()
            .filter_map(|entry| entry.get("message").cloned())
            .collect()
    }

    pub fn received(&self, pid: u32, method: &str) -> Vec<Value> {
        self.messages(pid)
            .into_iter()
            .filter(|message| message["method"] == method)
            .collect()
    }

    pub fn received_at(&self, pid: u32, method: &str) -> Vec<(u64, Value)> {
        self.record(pid)
            .into_iter()
            .filter(|entry| entry["message"]["method"] == method)
            .map(|entry| (entry["at_ms"].as_u64().unwrap(), entry["message"].clone()))
            .collect()
    }

    pub fn answered(&self, pid: u32) -> Vec<Value> {
        self.record(pid)
            .into_iter()
            .filter_map(|entry| entry.get("answered").cloned())
            .collect()
    }

    pub fn wait_for_received(&self, pid: u32, method: &str, count: usize) -> Vec<Value> {
        let mut seen = Vec::new();
        wait_until(&format!("{count} {method} messages"), || {
            seen = self.received(pid, method);
            seen.len() >= count
        });
        seen
    }

    fn record(&self, pid: u32) -> Vec<Value> {
        let text = std::fs::read_to_string(self.directory.join(format!("{pid}.jsonl")))
            .unwrap_or_default();
        text.lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }

    pub fn control(&self, pid: u32, command: Value) {
        let mut stream = UnixStream::connect(self.directory.join(format!("{pid}.sock")))
            .unwrap_or_else(|error| panic!("the control socket of {pid}: {error}"));
        let mut line = serde_json::to_vec(&command).unwrap();
        line.push(b'\n');
        stream.write_all(&line).unwrap();
        let mut answer = String::new();
        let _ = BufReader::new(&stream).read_line(&mut answer);
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        if let Some((child, _)) = self.http.as_mut() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

pub fn alive(pid: u32) -> bool {
    let pid = rustix::process::Pid::from_raw(pid as i32).expect("a positive process ID");
    rustix::process::test_kill_process(pid).is_ok()
}

pub fn group_alive(pid: u32) -> bool {
    let pid = rustix::process::Pid::from_raw(pid as i32).expect("a positive process ID");
    rustix::process::test_kill_process_group(pid).is_ok()
}

pub fn tool(name: &str) -> Value {
    json!({ "name": name, "inputSchema": { "type": "object" } })
}

pub fn page(cursor: Option<&str>, tools: Vec<Value>, next_cursor: Option<&str>) -> Value {
    let mut result = json!({ "tools": tools });
    if let Some(next) = next_cursor {
        result["nextCursor"] = json!(next);
    }
    json!({ "cursor": cursor, "result": result })
}

pub struct Setup {
    pub engine: ReferenceServer,
    pub machine: Machine,
    pub server: TestServer,
    pub directory: tempfile::TempDir,
}

pub fn online_with(
    case: &mut Case,
    test_server: &Path,
    scenario: Value,
    prepare: impl FnOnce(&Path, &TestServer),
) -> Setup {
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let server = TestServer::new(&directory.path().join("server"), test_server, scenario);
    let server_run = Tetral::new(["run"])
        .current_dir(directory.path())
        .inherit_descriptor(crate::run::INHERITED_DESCRIPTOR);
    let machine = Machine::start_prepared(
        case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
        server_run,
        |root| {
            server.add(root, SERVER);
            prepare(root, &server);
        },
    );
    machine.wait_for("online");
    Setup {
        engine,
        machine,
        server,
        directory,
    }
}

pub fn remove(root: &Path, name: &str) -> Run {
    Tetral::new(["mcp", "remove", name]).home(root).run()
}

pub fn reports_of(engine: &ReferenceServer, server: &str) -> Vec<Value> {
    engine
        .received("mcp-tools")
        .into_iter()
        .map(|message| message["body"].clone())
        .filter(|body| body["server"] == server)
        .collect()
}

pub fn reports(engine: &ReferenceServer) -> Vec<Value> {
    reports_of(engine, SERVER)
}

pub fn wait_for_reports(engine: &ReferenceServer, count: usize) -> Vec<Value> {
    wait_for_reports_of(engine, SERVER, count)
}

pub fn wait_for_reports_of(engine: &ReferenceServer, server: &str, count: usize) -> Vec<Value> {
    let mut seen = Vec::new();
    wait_until(&format!("{count} tool-list reports of {server}"), || {
        seen = reports_of(engine, server);
        seen.len() >= count
    });
    seen
}

pub fn names(report: &Value) -> Vec<String> {
    report["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap().to_owned())
        .collect()
}
