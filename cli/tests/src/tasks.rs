use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::app_server::AppServer;
use crate::app_server::{wait_until, wait_until_within};
use crate::machine::{
    APP, CLI_START, CREDENTIAL, INSTANCE, KEY, Machine, SYSTEM_PATH, answer_fault, bootstrap,
    credential, engine, send, task_parent, tool_environment, wait_for_received, wait_for_requests,
};
use crate::record::Case;
use crate::reference::ReferenceServer;
use crate::run::{Run, Tetral};
use crate::seams::Seams;

pub const SANDBOX_EXEC_VARIABLE: &str = "TETRAL_TEST_SANDBOX_EXEC";

pub const SESSION: &str = "sess_1";
pub const BINDING: &str = "bind_1";

pub const MAXIMUM_STREAM_AGE: Duration = Duration::from_secs(30 * 60);

pub const WAIT_CHECKED: &str = "task.wait_checked";

pub const LAUNCH: &str = "task.launch";

pub const REPLY_WAITING: &str = "task.reply_waiting";

pub const REPLY_CHECKED: &str = "task.reply_checked";

pub const OUTPUT_READ: &str = "task.output_read";

pub const WRITE_STARTED: &str = "task.write_started";

pub const GONE_CHECKED: &str = "task.gone_checked";

pub const GONE_CHECK_INTERVAL: Duration = Duration::from_secs(1);

pub const ENDING_CHECKED: &str = "task.ending_checked";

pub const EXIT_OBSERVED: &str = "task.exit_observed";

pub const OUTPUT_ENDED: &str = "task.output_ended";

pub const LAUNCH_STATUS: &str = "task.launch_status";

pub const RECORD: &str = "task.record";

pub const AVAILABILITY_CHECK: &str = "task.availability_check";

pub const UNBOUND_ADMISSION: &str = "session.unbound_admission";

pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

const PAST_LEASE: Duration = Duration::from_secs(46);

pub struct TaskMachine {
    pub engine: ReferenceServer,
    machine: Option<Machine>,
    pub root: PathBuf,
    pub project: PathBuf,
    controls: AtomicU64,
    lead_ms: AtomicI64,
    container: Option<ContainerRun>,
}

#[derive(Clone)]
pub struct ContainerRun {
    pub arguments: Vec<String>,
    pub environment: Vec<(String, String)>,
    pub bootstrap: Vec<u8>,
}

impl ContainerRun {
    pub fn new(arguments: &[&str], environment: &[(&str, String)]) -> ContainerRun {
        ContainerRun {
            arguments: arguments
                .iter()
                .map(|argument| (*argument).to_owned())
                .collect(),
            environment: environment
                .iter()
                .map(|(name, value)| ((*name).to_owned(), value.clone()))
                .collect(),
            bootstrap: Vec::new(),
        }
    }

    pub fn serves_local_api(&self) -> bool {
        !self
            .arguments
            .iter()
            .any(|argument| argument == "--no-local-api")
    }

    pub fn start(&self, root: &Path, seams: &Seams, engine: &ReferenceServer) -> AppServer {
        let mut command_line = vec![
            "server",
            "run",
            "--app",
            APP,
            "--container",
            "--credentials-from-stdin",
        ];
        command_line.extend(self.arguments.iter().map(String::as_str));
        let mut server_run = Tetral::new(command_line)
            .current_dir(&crate::workspace_dir().join("tests"))
            .env("PATH", SYSTEM_PATH)
            .stdin(self.bootstrap.clone())
            .inherit_descriptor(crate::run::INHERITED_DESCRIPTOR)
            .home(root)
            .seams(seams);
        for (name, value) in &self.environment {
            server_run = server_run.env(name, value);
        }
        if self.serves_local_api() {
            use std::os::unix::fs::DirBuilderExt;
            let _ = std::fs::DirBuilder::new().mode(0o700).create(root);
            AppServer::start(server_run, root)
        } else {
            let before = engine.received("ready").len();
            AppServer::start_without_local_api(server_run, root, "a new ready", || {
                engine.received("ready").len() > before
            })
        }
    }
}

impl TaskMachine {
    pub fn start(case: &mut Case, directory: &Path) -> TaskMachine {
        let engine = task_engine();
        let machine = Machine::start_with_tools(
            case,
            directory,
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
        );
        TaskMachine::prepared(engine, machine, directory)
    }

    pub fn start_with(case: &mut Case, directory: &Path, arguments: &[&str]) -> TaskMachine {
        let engine = task_engine();
        let machine = Machine::start_with_tools_and(
            case,
            directory,
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
            arguments,
        );
        TaskMachine::prepared(engine, machine, directory)
    }

    pub fn start_with_environment(
        case: &mut Case,
        directory: &Path,
        environment: &[(&str, String)],
    ) -> TaskMachine {
        TaskMachine::start_prepared_with_environment(case, directory, environment, &[], |_| {})
    }

    pub fn start_prepared_with_environment(
        case: &mut Case,
        directory: &Path,
        environment: &[(&str, String)],
        arguments: &[&str],
        prepare: impl FnOnce(&Path),
    ) -> TaskMachine {
        let engine = task_engine();
        let mut command_line = vec!["server", "run", "--app", APP];
        command_line.extend_from_slice(arguments);
        let mut server_run =
            Tetral::new(command_line).current_dir(&crate::workspace_dir().join("tests"));
        for (name, value) in tool_environment().iter().chain(environment) {
            server_run = server_run.env(name, value);
        }
        let machine = Machine::start_prepared(
            case,
            directory,
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
            server_run,
            prepare,
        );
        TaskMachine::prepared(engine, machine, directory)
    }

    pub fn start_from(case: &mut Case, directory: &Path, tetral: &Path, path: &str) -> TaskMachine {
        let engine = task_engine();
        let machine = Machine::start_with_tools_from(
            case,
            directory,
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
            tetral,
            path,
        );
        TaskMachine::prepared(engine, machine, directory)
    }

    pub fn start_without_isolation(case: &mut Case, directory: &Path) -> TaskMachine {
        let unusable = directory.join("unusable");
        std::fs::create_dir(&unusable).unwrap();
        if cfg!(target_os = "macos") {
            use std::os::unix::fs::PermissionsExt;
            let sandbox_exec = unusable.join("sandbox-exec");
            std::fs::write(&sandbox_exec, "#!/bin/sh\nexit 71\n").unwrap();
            std::fs::set_permissions(&sandbox_exec, std::fs::Permissions::from_mode(0o755))
                .unwrap();
            let program = sandbox_exec.to_str().unwrap().to_owned();
            TaskMachine::start_with_environment(
                case,
                directory,
                &[(SANDBOX_EXEC_VARIABLE, program)],
            )
        } else {
            TaskMachine::start_from(
                case,
                directory,
                crate::binaries::tetral(),
                unusable.to_str().unwrap(),
            )
        }
    }

    pub fn start_container(
        case: &mut Case,
        directory: &Path,
        container: ContainerRun,
        drives: &[(&str, &str)],
        seed: impl FnOnce(&ReferenceServer),
    ) -> TaskMachine {
        let engine = task_engine();
        seed(&engine);
        let container = ContainerRun {
            bootstrap: serde_json::to_vec(&bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY))
                .unwrap(),
            ..container
        };
        std::fs::create_dir_all(directory).unwrap();
        let root = directory.join("root");
        let seams = Seams::serve(directory, CLI_START);
        let app_server = container.start(&root, &seams, &engine);
        case.command(
            &format!(
                "tetral server run --app app_one --container --credentials-from-stdin {}",
                container.arguments.join(" ")
            ),
            "running",
        );
        let machine = Machine {
            app_server,
            seams,
            root,
        };
        let mut tasks = TaskMachine::prepared_with(engine, machine, directory, drives, &[]);
        tasks.container = Some(container);
        tasks
    }

    pub fn container(&self) -> Option<&ContainerRun> {
        self.container.as_ref()
    }

    pub fn default_policy(&self) -> Value {
        match self.container {
            Some(_) => open_policy(),
            None => policy(&self.project, "disabled"),
        }
    }

    pub fn start_with_drives(
        case: &mut Case,
        directory: &Path,
        arguments: &[&str],
        drives: &[(&str, &str)],
        exclude: &[(&str, &[&str])],
        seed: impl FnOnce(&ReferenceServer),
    ) -> TaskMachine {
        let engine = task_engine();
        seed(&engine);
        let mut command_line = vec!["server", "run", "--app", APP];
        command_line.extend_from_slice(arguments);
        let mut server_run =
            Tetral::new(command_line).current_dir(&crate::workspace_dir().join("tests"));
        for (name, value) in tool_environment() {
            server_run = server_run.env(name, value);
        }
        let machine = Machine::start_prepared(
            case,
            directory,
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
            server_run,
            |root| {
                if cfg!(target_os = "macos") {
                    let run = Tetral::new(["drives", "enable", "--app", APP])
                        .home(root)
                        .run();
                    assert_eq!(run.status.code(), Some(0), "{}", run.exit());
                }
            },
        );
        TaskMachine::prepared_with(engine, machine, directory, drives, exclude)
    }

    fn prepared(engine: ReferenceServer, machine: Machine, directory: &Path) -> TaskMachine {
        TaskMachine::prepared_with(engine, machine, directory, &[], &[])
    }

    fn prepared_with(
        engine: ReferenceServer,
        machine: Machine,
        directory: &Path,
        drives: &[(&str, &str)],
        exclude: &[(&str, &[&str])],
    ) -> TaskMachine {
        if machine.app_server.serves_local_api() {
            machine.wait_for("online");
        }
        let project = directory.join("project");
        std::fs::create_dir_all(&project).unwrap();
        let tasks = TaskMachine {
            engine,
            root: machine.root.canonicalize().unwrap(),
            machine: Some(machine),
            project: project.canonicalize().unwrap(),
            controls: AtomicU64::new(0),
            lead_ms: AtomicI64::new(0),
            container: None,
        };
        let issued = tasks.prepare_with(SESSION, BINDING, &tasks.project, drives, exclude);
        tasks.wait_prepared(&issued);
        tasks.answers_settled();
        tasks
    }

    pub fn machine(&self) -> &Machine {
        self.machine.as_ref().expect("the machine runs")
    }

    fn connection_began(&self) {
        let ahead = signed_ms(self.engine.advanced()) - signed_ms(self.machine().seams.advanced());
        self.lead_ms.store(ahead, Ordering::SeqCst);
    }

    pub fn kill_and_restart(&mut self, between: impl FnOnce(&TaskMachine)) {
        self.kill_and_restart_until("online", between);
    }

    pub fn kill_and_restart_until(&mut self, state: &str, between: impl FnOnce(&TaskMachine)) {
        let Machine {
            app_server,
            seams,
            root,
        } = self.machine.take().expect("the machine runs");
        app_server.kill();
        between(self);
        self.restart(seams, root, state);
    }

    pub fn stop_and_restart(&mut self) {
        let Machine {
            app_server,
            seams,
            root,
        } = self.machine.take().expect("the machine runs");
        let pid = rustix::process::Pid::from_raw(app_server.pid() as i32).expect("a process id");
        rustix::process::kill_process(pid, rustix::process::Signal::TERM)
            .expect("SIGTERM reaches the process");
        let (run, _) = app_server.exited();
        assert_eq!(run.status.code(), Some(0), "{}", run.exit());
        self.restart(seams, root, "online");
    }

    fn restart(&mut self, seams: Seams, root: PathBuf, state: &str) {
        self.engine.advance(PAST_LEASE);
        let app_server = match &self.container {
            Some(container) => container.start(&root, &seams, &self.engine),
            None => Machine::run_with_tools(&root, &seams),
        };
        let machine = Machine {
            app_server,
            seams,
            root,
        };
        if machine.app_server.serves_local_api() {
            machine.wait_for(state);
        }
        self.machine = Some(machine);
        self.connection_began();
    }

    pub fn start_again(&mut self) {
        assert!(self.machine.is_none(), "an App Server still runs");
        self.engine.advance(PAST_LEASE);
        let directory = self.project.parent().expect("the machine's directory");
        let _ = std::fs::remove_file(directory.join("seams.sock"));
        let seams = Seams::serve(directory, CLI_START);
        let app_server = Machine::run_with_tools(&self.root, &seams);
        let machine = Machine {
            app_server,
            seams,
            root: self.root.clone(),
        };
        machine.wait_for("online");
        self.machine = Some(machine);
        self.connection_began();
    }

    pub fn exited(&mut self) -> (Run, Duration) {
        let Machine {
            app_server,
            seams,
            root: _,
        } = self.machine.take().expect("the machine runs");
        let exited = app_server.exited();
        drop(seams);
        exited
    }

    pub fn records(&self, event: &str) -> Vec<Value> {
        let log = std::fs::read_to_string(self.root.join("logs/tetral.log")).unwrap_or_default();
        log.lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|record| record["event"] == event)
            .collect()
    }

    pub fn prepare(
        &self,
        session: &str,
        binding: &str,
        cwd: &Path,
        traceparent: Option<&str>,
    ) -> String {
        let mut control = json!({
            "instance_id": INSTANCE,
            "payload": {
                "session_id": session, "binding_id": binding, "cwd": cwd,
                "drives": [], "drive_exclude": [],
            },
        });
        if let Some(traceparent) = traceparent {
            control["traceparent"] = json!(traceparent);
        }
        let issued = self.engine.control("prepare", control);
        issued["message_id"].as_str().unwrap().to_owned()
    }

    pub fn prepare_with(
        &self,
        session: &str,
        binding: &str,
        cwd: &Path,
        drives: &[(&str, &str)],
        exclude: &[(&str, &[&str])],
    ) -> String {
        let drives: Vec<Value> = drives
            .iter()
            .map(|(drive, access)| json!({ "drive_id": drive, "access": access }))
            .collect();
        let exclude: Vec<Value> = exclude
            .iter()
            .map(|(drive, paths)| json!({ "drive_id": drive, "paths": paths }))
            .collect();
        let issued = self.engine.control(
            "prepare",
            json!({
                "instance_id": INSTANCE,
                "payload": {
                    "session_id": session, "binding_id": binding, "cwd": cwd,
                    "drives": drives, "drive_exclude": exclude,
                },
            }),
        );
        issued["message_id"].as_str().unwrap().to_owned()
    }

    pub fn change_drives(&self, session: &str, binding: &str, drives: &[(&str, &str)]) -> String {
        let drives: Vec<Value> = drives
            .iter()
            .map(|(drive, access)| json!({ "drive_id": drive, "access": access }))
            .collect();
        let issued = self.engine.control(
            "drives",
            json!({
                "instance_id": INSTANCE,
                "payload": { "session_id": session, "binding_id": binding, "drives": drives },
            }),
        );
        issued["message_id"].as_str().unwrap().to_owned()
    }

    pub fn session_report(&self, message_id: &str) -> Value {
        let mut found = Value::Null;
        wait_until(
            &format!("the Session report answering {message_id}"),
            || match self
                .engine
                .received("session-status")
                .into_iter()
                .find(|report| report["body"]["request_message_id"] == message_id)
            {
                Some(report) => {
                    found = report["body"].clone();
                    true
                }
                None => false,
            },
        );
        found
    }

    pub fn answers_settled(&self) -> u64 {
        let seams = &self.machine().seams;
        let requests = ["tool-status", "session-status"]
            .iter()
            .map(|endpoint| self.engine.requests(endpoint).len() as u64)
            .sum();
        seams.wait_for_count("outbox.answered", requests);
        seams.count("outbox.answered")
    }

    pub fn wait_prepared(&self, message_id: &str) {
        wait_until(&format!("the prepared report of {message_id}"), || {
            self.engine.received("session-status").iter().any(|report| {
                report["body"]["request_message_id"] == message_id
                    && report["body"]["status"] == "prepared"
            })
        });
    }

    pub fn execute(&self, task_id: &str, input: Value, policy: Value) -> String {
        self.execute_with(SESSION, BINDING, task_id, input, policy, None)
    }

    pub fn execute_with(
        &self,
        session: &str,
        binding: &str,
        task_id: &str,
        input: Value,
        policy: Value,
        traceparent: Option<&str>,
    ) -> String {
        let mut control = json!({
            "instance_id": INSTANCE,
            "payload": {
                "session_id": session, "binding_id": binding,
                "tool_use_event_id": format!("call_{task_id}"), "task_id": task_id,
                "tool": "exec_command", "input": input, "sandbox_policy": policy,
            },
        });
        if let Some(traceparent) = traceparent {
            control["traceparent"] = json!(traceparent);
        }
        let issued = self.engine.control("execute", control);
        issued["message_id"].as_str().unwrap().to_owned()
    }

    pub fn mcp_call(&self, task_id: &str, tool: &str, arguments: Value) -> String {
        self.mcp_call_with(
            SESSION,
            BINDING,
            task_id,
            json!({"server": "cua", "tool": tool, "arguments": arguments}),
        )
    }

    pub fn mcp_call_with(
        &self,
        session: &str,
        binding: &str,
        task_id: &str,
        members: Value,
    ) -> String {
        let mut payload = json!({
            "session_id": session, "binding_id": binding,
            "tool_use_event_id": format!("call_{task_id}"), "task_id": task_id,
        });
        payload
            .as_object_mut()
            .unwrap()
            .extend(members.as_object().cloned().unwrap_or_default());
        let issued = self.engine.control(
            "mcp_call",
            json!({"instance_id": INSTANCE, "payload": payload}),
        );
        issued["message_id"].as_str().unwrap().to_owned()
    }

    pub fn stdin(&self, task_id: &str, members: Value) -> String {
        self.issue_control("stdin", task_id, members)
    }

    pub fn cancel(&self, task_id: &str, members: Value) -> String {
        self.issue_control("cancel", task_id, members)
    }

    fn issue_control(&self, kind: &str, task_id: &str, members: Value) -> String {
        let number = self.controls.fetch_add(1, Ordering::SeqCst);
        let mut payload = json!({
            "session_id": SESSION, "binding_id": BINDING,
            "tool_use_event_id": format!("call_{kind}_{number}"), "task_id": task_id,
        });
        payload
            .as_object_mut()
            .unwrap()
            .extend(members.as_object().cloned().unwrap_or_default());
        let issued = self
            .engine
            .control(kind, json!({"instance_id": INSTANCE, "payload": payload}));
        issued["message_id"].as_str().unwrap().to_owned()
    }

    pub fn accepted_reply(&self, message_id: &str) -> Option<Value> {
        self.engine
            .received("tool-status")
            .into_iter()
            .map(|received| received["body"].clone())
            .find(|body| body["kind"] == "control" && body["request_message_id"] == message_id)
    }

    pub fn reply(&self, message_id: &str) -> Value {
        let mut found = Value::Null;
        wait_until(&format!("the reply to {message_id}"), || {
            match self.accepted_reply(message_id) {
                Some(reply) => {
                    found = reply;
                    true
                }
                None => false,
            }
        });
        found
    }

    pub fn reports(&self, task_id: &str) -> Vec<Value> {
        self.engine
            .received("tool-status")
            .into_iter()
            .map(|received| received["body"].clone())
            .filter(|body| body["task_id"] == task_id && body["kind"] == "execution")
            .collect()
    }

    pub fn report(&self, task_id: &str, phase: &str) -> Value {
        self.report_within(crate::seams::WAIT_LIMIT, task_id, phase)
    }

    pub fn report_within(&self, limit: Duration, task_id: &str, phase: &str) -> Value {
        let mut found = Value::Null;
        wait_until_within(
            limit,
            &format!("the {phase} report of {task_id}"),
            || match self
                .reports(task_id)
                .into_iter()
                .find(|report| report["phase"] == phase)
            {
                Some(report) => {
                    found = report;
                    true
                }
                None => false,
            },
        );
        found
    }

    pub fn terminal(&self, task_id: &str) -> Value {
        self.report(task_id, "terminal")
    }

    pub fn wait_for_start(&self, checked: u64) {
        self.machine()
            .seams
            .wait_for_count(WAIT_CHECKED, checked + 1);
    }

    pub fn advance(&self, step: Duration) {
        let seams = &self.machine().seams;
        let mut left = step;
        while left >= HEARTBEAT_INTERVAL {
            let heartbeats = self.engine.received("heartbeat").len();
            let grants = seams.count("connection.granted");
            self.engine.advance(HEARTBEAT_INTERVAL);
            wait_for_received(&self.engine, "heartbeat", heartbeats + 1);
            seams.wait_for_count("connection.granted", grants + 1);
            seams.advance(HEARTBEAT_INTERVAL);
            left -= HEARTBEAT_INTERVAL;
        }
        seams.advance(left);
    }

    pub fn step(&self, step: Duration) {
        let seams = &self.machine().seams;
        assert!(step < HEARTBEAT_INTERVAL, "a step of {step:?}");
        let lead = self.lead_ms.load(Ordering::SeqCst);
        if signed_ms(seams.advanced() + step) + lead
            >= signed_ms(self.engine.advanced() + HEARTBEAT_INTERVAL)
        {
            let heartbeats = self.engine.received("heartbeat").len();
            let grants = seams.count("connection.granted");
            self.engine.advance(HEARTBEAT_INTERVAL);
            wait_for_received(&self.engine, "heartbeat", heartbeats + 1);
            seams.wait_for_count("connection.granted", grants + 1);
        }
        seams.advance(step);
    }

    pub fn step_together(&self, step: Duration) {
        let seams = &self.machine().seams;
        assert!(step < HEARTBEAT_INTERVAL, "a step of {step:?}");
        let sent = || -> i64 {
            self.engine.state()["connections"]
                .as_array()
                .expect("connections")
                .iter()
                .map(|connection| connection["heartbeat_seq"].as_i64().expect("a seq"))
                .sum()
        };
        let before = sent();
        let heartbeats = self.engine.received("heartbeat").len();
        let grants = seams.count("connection.granted");
        self.engine.advance(step);
        let due = usize::try_from(sent() - before).expect("heartbeats sent");
        if due > 0 {
            wait_for_received(&self.engine, "heartbeat", heartbeats + due);
            seams.wait_for_count("connection.granted", grants + due as u64);
        }
        seams.advance(step);
    }

    pub fn advance_until(
        &self,
        what: &str,
        step: Duration,
        limit: Duration,
        mut done: impl FnMut() -> bool,
    ) {
        let mut moved = Duration::ZERO;
        loop {
            let paused = Instant::now();
            while paused.elapsed() < Duration::from_millis(300) {
                if done() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(
                moved < limit,
                "{what} did not happen within {limit:?} of the App Server's clock"
            );
            self.step(step);
            moved += step;
        }
    }

    pub fn advance_wait(&self, step: Duration) {
        let seams = &self.machine().seams;
        self.advance(step);
        let checked = seams.count(WAIT_CHECKED);
        seams.wait_for_count(WAIT_CHECKED, checked + 2);
    }

    pub fn wait_files_removed(&self, session: &str) {
        let seams = &self.machine().seams;
        let records = self.root.join("execution");
        loop {
            let checked = seams.count(GONE_CHECKED);
            if listing(&records).is_empty() {
                break;
            }
            self.advance(GONE_CHECK_INTERVAL);
            wait_until("the next check of an ended task's processes", || {
                seams.count(GONE_CHECKED) > checked || listing(&records).is_empty()
            });
        }
        wait_until(&format!("the files of {session}'s tasks removed"), || {
            self.task_directories(session).is_empty() && self.temporary_directories().is_empty()
        });
    }

    pub fn task_directories(&self, session: &str) -> Vec<PathBuf> {
        listing(&self.root.join("sessions").join(session).join("tasks"))
    }

    pub fn temporary_directories(&self) -> Vec<PathBuf> {
        listing(&task_parent(&self.root))
    }
}

pub const LEDGER_ROOM: usize = 4_032;

pub const LEDGER_RESERVE: usize = 64;

impl TaskMachine {
    pub fn answer_to(&self, message_id: &str) -> Value {
        let mut found = Value::Null;
        wait_until(&format!("the report answering {message_id}"), || match self
            .engine
            .received("tool-status")
            .into_iter()
            .find(|report| report["body"]["request_message_id"] == message_id)
        {
            Some(report) => {
                found = report["body"].clone();
                true
            }
            None => false,
        });
        found
    }

    pub fn handled(&self, session: &str, binding: &str) {
        let issued = self.engine.control(
            "stdin",
            json!({"instance_id": INSTANCE, "payload": {
                "session_id": session, "binding_id": binding,
                "tool_use_event_id": "call_absent", "task_id": "task_absent", "chars": "",
            }}),
        );
        let reply = self.answer_to(issued["message_id"].as_str().unwrap());
        assert_eq!(reply["error"]["code"], "task_not_found");
    }

    pub fn prepare_pending(&self, session: &str, binding: &str) {
        answer_fault(
            &self.engine,
            json!({"endpoint": "session-status", "action": "withhold"}),
        );
        let issued = self.prepare(session, binding, &self.project, None);
        self.wait_prepared(&issued);
    }

    pub fn release_answers(&self) {
        answer_fault(&self.engine, json!({"action": "release"}));
    }

    pub fn fill_ledger(&self, closes: usize) {
        const CHUNK: usize = 500;
        let seams = &self.machine().seams;
        let connection_id = self.machine().status()["connection_id"].clone();
        let routed = seams.count("route.session");
        for index in 0..closes {
            send(
                &self.engine,
                json!({
                    "protocol_version": 1,
                    "connection_id": connection_id,
                    "message_id": format!("msg_fill_{index}"),
                    "type": "session.close",
                    "payload": { "session_id": format!("sess_fill_{index}"), "binding_id": "bind_1" },
                }),
            );
            if (index + 1) % CHUNK == 0 || index + 1 == closes {
                seams.wait_for_count("route.session", routed + index as u64 + 1);
            }
        }
    }

    pub fn end_connection(&self) {
        let machine = self.machine();
        let connection = machine.status()["connection_id"].clone();
        send(
            &self.engine,
            json!({
                "protocol_version": 1,
                "connection_id": connection,
                "message_id": format!("msg_end_{}", connection.as_str().unwrap()),
                "type": "disconnect",
                "payload": { "scope": "connection", "retryable": true, "code": "stale_connection" },
            }),
        );
        machine.wait_for("disconnected");
    }

    pub fn reconnect(&self, backoff: Duration) -> Value {
        self.engine.advance(PAST_LEASE);
        self.machine().seams.advance(backoff);
        let connection = self.machine().wait_for("online")["connection_id"].clone();
        self.connection_began();
        connection
    }

    pub fn resume(&self) {
        let streams = self.engine.requests("events").len();
        send(
            &self.engine,
            json!({
                "protocol_version": 1,
                "connection_id": self.machine().status()["connection_id"],
                "message_id": format!("msg_disconnect_{streams}"),
                "type": "disconnect",
                "payload": { "scope": "stream" },
            }),
        );
        let events = wait_for_requests(&self.engine, "events", streams + 1);
        assert_eq!(events[streams]["query"]["resume"], "true");
    }
}

fn signed_ms(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).expect("a clock within the test's time")
}

fn task_engine() -> ReferenceServer {
    engine(
        &[credential(INSTANCE, CREDENTIAL, KEY, "active")],
        json!({ "max_stream_age_ms": MAXIMUM_STREAM_AGE.as_millis() as u64 }),
    )
}

impl Drop for TaskMachine {
    fn drop(&mut self) {
        drop(self.machine.take());
        let _ = std::fs::remove_dir_all(task_parent(&self.root));
    }
}

fn listing(directory: &Path) -> Vec<PathBuf> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(directory)
        .map(|entries| entries.flatten().map(|entry| entry.path()).collect())
        .unwrap_or_default();
    entries.sort();
    entries
}

pub fn policy(project: &Path, network: &str) -> Value {
    json!({
        "schema_version": 1,
        "filesystem": {"rules": [
            {"path": "/", "access": "read"},
            {"path": project, "access": "read_write"},
        ]},
        "network": {"mode": network},
    })
}

pub fn open_policy() -> Value {
    json!({
        "schema_version": 1,
        "filesystem": {"rules": [{"path": "/", "access": "read_write"}]},
        "network": {"mode": "direct"},
    })
}

pub fn setsid_sleep(seconds: u32, pid_file: &str) -> String {
    if cfg!(target_os = "macos") {
        format!(
            "python3 -c 'import os; os.setsid(); open(\"{pid_file}\", \"w\").write(str(os.getpid())); os.execvp(\"sleep\", [\"sleep\", \"{seconds}\"])'"
        )
    } else {
        format!("setsid sh -c 'echo $$ > {pid_file}; exec sleep {seconds}'")
    }
}

pub struct LeftTheTask(pub u32);

impl Drop for LeftTheTask {
    fn drop(&mut self) {
        if let Some(pid) = i32::try_from(self.0)
            .ok()
            .and_then(rustix::process::Pid::from_raw)
        {
            let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
        }
    }
}

pub fn millis(value: u64) -> Duration {
    Duration::from_millis(value)
}

#[cfg(target_os = "linux")]
pub fn recorded_processes_remain(recorded: u64) -> bool {
    let wanted = std::path::PathBuf::from(format!("pid:[{recorded}]"));
    processes()
        .any(|process| std::fs::read_link(process.join("ns/pid")).is_ok_and(|link| link == wanted))
}

#[cfg(target_os = "macos")]
pub fn recorded_processes_remain(recorded: u64) -> bool {
    ps("pgid=")
        .iter()
        .any(|group| group.trim().parse() == Ok(recorded))
}

#[cfg(target_os = "linux")]
pub fn process_running(argv: &[&str]) -> bool {
    let wanted: Vec<u8> = argv
        .iter()
        .flat_map(|argument| [argument.as_bytes(), b"\0"].concat())
        .collect();
    processes().any(|process| {
        std::fs::read(process.join("cmdline")).is_ok_and(|cmdline| cmdline == wanted)
    })
}

#[cfg(target_os = "macos")]
pub fn process_running(argv: &[&str]) -> bool {
    let wanted = argv.join(" ");
    ps("args=")
        .iter()
        .any(|arguments| arguments.trim() == wanted)
}

#[cfg(target_os = "linux")]
pub fn entry_running(cmd: &str) -> bool {
    processes().any(|process| {
        std::fs::read(process.join("cmdline")).is_ok_and(|cmdline| {
            let arguments: Vec<&[u8]> = cmdline.split(|byte| *byte == 0).collect();
            matches!(
                arguments.as_slice(),
                [_, b"__tetral-task", b"exec", _, _, b"-c", command, b""] if *command == cmd.as_bytes()
            )
        })
    })
}

#[cfg(target_os = "macos")]
pub fn entry_running(cmd: &str) -> bool {
    let tail = format!(" -c {cmd}");
    ps("args=").iter().any(|arguments| {
        let arguments = arguments.trim();
        arguments.split(' ').nth(1) == Some("__tetral-task")
            && arguments.split(' ').nth(2) == Some("exec")
            && arguments.ends_with(&tail)
    })
}

#[cfg(target_os = "linux")]
fn processes() -> impl Iterator<Item = PathBuf> {
    std::fs::read_dir("/proc")
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .bytes()
                .all(|byte| byte.is_ascii_digit())
        })
        .map(|entry| entry.path())
}

#[cfg(target_os = "macos")]
fn ps(column: &str) -> Vec<String> {
    let output = std::process::Command::new("/bin/ps")
        .args(["-A", "-ww", "-o", column])
        .output()
        .unwrap();
    assert!(output.status.success(), "ps -o {column} failed");
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::to_owned)
        .collect()
}
