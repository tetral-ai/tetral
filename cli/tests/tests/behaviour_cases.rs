use std::io::Write;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use base64::Engine;
use serde_json::{Value, json};
use tetral_tests::app_server::{PAUSE, wait_until};
use tetral_tests::cases::{self, Bound};
use tetral_tests::drives::{self, DriveMachine, commit, in_drive, write};
use tetral_tests::machine::{
    CREDENTIAL, INSTANCE, KEY, Machine, answer_fault, bootstrap, one_credential_engine,
    wait_for_received,
};
use tetral_tests::record::Case;
use tetral_tests::reference::ReferenceServer;
use tetral_tests::seams::WAIT_LIMIT;
use tetral_tests::socket_directory;
use tetral_tests::tasks::{
    BINDING, HEARTBEAT_INTERVAL, REPLY_WAITING, SESSION, TaskMachine, WAIT_CHECKED, WRITE_STARTED,
    policy,
};

const TASK: &str = "task_case";
const COMMAND_STARTED: &str = "process.spawn";
const WAIT: Duration = Duration::from_millis(250);
const KILL_AFTER_CANCEL: Duration = Duration::from_secs(2);
const ONE_PIXEL: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

enum Subject {
    Offline {
        engine: ReferenceServer,
        machine: Option<Machine>,
    },
    Online {
        engine: ReferenceServer,
        _machine: Machine,
    },
    Prepared(TaskMachine),
    Mounting(DriveMachine),
}

impl Subject {
    fn engine(&self) -> &ReferenceServer {
        match self {
            Subject::Offline { engine, .. } | Subject::Online { engine, .. } => engine,
            Subject::Prepared(tasks) => &tasks.engine,
            Subject::Mounting(machine) => &machine.engine,
        }
    }

    fn tasks(&self) -> Option<&TaskMachine> {
        match self {
            Subject::Prepared(tasks) => Some(tasks),
            Subject::Mounting(machine) => Some(machine),
            _ => None,
        }
    }

    fn machine(&self) -> Option<&Machine> {
        match self {
            Subject::Offline { machine, .. } => machine.as_ref(),
            Subject::Online { _machine, .. } => Some(_machine),
            Subject::Prepared(tasks) => Some(tasks.machine()),
            Subject::Mounting(machine) => Some(machine.machine()),
        }
    }
}

#[derive(Default)]
struct Given {
    instance: String,
    live: bool,
    mount: bool,
    without_isolation: bool,
    prepared: Option<GivenBinding>,
}

struct GivenBinding {
    session: String,
    binding: String,
    drives: Vec<(String, String)>,
}

fn text<'a>(with: &'a Value, member: &str) -> &'a str {
    with[member]
        .as_str()
        .unwrap_or_else(|| panic!("{member} of {with} is no string"))
}

fn given(case: &Value) -> Given {
    let mut given = Given::default();
    for (index, state) in case["given"].as_array().unwrap().iter().enumerate() {
        let with = &state["with"];
        let members: Vec<&str> = with
            .as_object()
            .map(|members| members.keys().map(String::as_str).collect())
            .unwrap_or_default();
        match text(state, "state") {
            "instance" if index == 0 && members == ["instance"] => {
                given.instance = text(with, "instance").to_owned();
            }
            "live_connection" if !given.live => {
                assert!(
                    members
                        .iter()
                        .all(|member| ["instance", "isolation", "mount", "tools"].contains(member))
                        && with["instance"] == given.instance.as_str()
                        && with["mount"].is_boolean()
                        && [Value::Null, Value::Bool(true)].contains(&with["tools"])
                        && [Value::Null, Value::Bool(false)].contains(&with["isolation"]),
                    "live_connection with {with} is not implemented"
                );
                given.live = true;
                given.mount = with["mount"] == true;
                given.without_isolation = with["isolation"] == false;
            }
            "prepared_binding" if given.live && given.prepared.is_none() => {
                assert!(
                    members == ["binding", "drives", "session"],
                    "prepared_binding with {with} is not implemented"
                );
                let drives = with["drives"]
                    .as_array()
                    .expect("drives of a prepared binding")
                    .iter()
                    .map(|drive| {
                        (
                            text(drive, "drive").to_owned(),
                            text(drive, "access").to_owned(),
                        )
                    })
                    .collect();
                given.prepared = Some(GivenBinding {
                    session: text(with, "session").to_owned(),
                    binding: text(with, "binding").to_owned(),
                    drives,
                });
            }
            other => panic!("the state {other} with {with} at {index} is not implemented"),
        }
    }
    given
}

fn drive_of(symbol: &str) -> String {
    format!("drive_{}", symbol.to_lowercase())
}

#[derive(Default)]
struct Plan {
    tool: String,
    reports_running: bool,
    is_cancelled: bool,
    writes_a_drive_file: bool,
    upload_is_refused: bool,
    preparation_fails: bool,
    last_write_is_taken_in_part: bool,
}

fn plan(case: &Value) -> Plan {
    let mut plan = Plan::default();
    for step in case["steps"].as_array().unwrap() {
        let event = &step["expect"]["event"];
        let body = &step["expect"]["request"]["body"];
        if event["type"] == "tool.execute" && plan.tool.is_empty() {
            plan.tool = text(&event["payload"], "tool").to_owned();
        }
        plan.is_cancelled |= event["type"] == "tool.cancel";
        plan.reports_running |= body["phase"] == "running";
        plan.writes_a_drive_file |= !body["result"]["drive_sync"].is_null();
        plan.upload_is_refused |= !body["result"]["drive_sync"]["not_synced"].is_null();
        plan.last_write_is_taken_in_part |= body["error"]["code"] == "stdin_closed";
        plan.preparation_fails |= body["status"] == "failed";
    }
    plan
}

struct Run {
    subject: Subject,
    bound: Bound,
    directory: PathBuf,
    drives: Vec<(String, String)>,
    plan: Plan,
    events: usize,
    received: usize,
    launches: u64,
    wait_checks: u64,
    routed: u64,
    writes: u64,
    instruction: String,
}

fn start(record: &mut Case, case: &Value, directory: PathBuf) -> Run {
    let given = given(case);
    let mut bound = Bound::default();
    bound.bind("instance", &given.instance, INSTANCE);
    let mut drives = Vec::new();
    let subject = match (given.live, given.prepared) {
        (false, _) => Subject::Offline {
            engine: one_credential_engine(),
            machine: None,
        },
        (true, None) if !given.mount => {
            let engine = one_credential_engine();
            let machine = Machine::start_with_tools(
                record,
                &directory,
                &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
            );
            machine.wait_for("online");
            Subject::Online {
                engine,
                _machine: machine,
            }
        }
        (true, None) => panic!("a mounting connection without a binding is not implemented"),
        (true, Some(prepared)) => {
            bound.bind("session", &prepared.session, SESSION);
            bound.bind("binding", &prepared.binding, BINDING);
            for (symbol, access) in prepared.drives {
                bound.bind("drive", &symbol, &drive_of(&symbol));
                drives.push((drive_of(&symbol), access));
            }
            if given.mount {
                let set: Vec<(&str, &str)> = drives
                    .iter()
                    .map(|(drive, access)| (drive.as_str(), access.as_str()))
                    .collect();
                Subject::Mounting(DriveMachine::start(record, &set))
            } else {
                assert!(
                    drives.is_empty(),
                    "drives without mounting are not implemented"
                );
                Subject::Prepared(if given.without_isolation {
                    TaskMachine::start_without_isolation(record, &directory)
                } else {
                    TaskMachine::start(record, &directory)
                })
            }
        }
    };
    let mut run = Run {
        subject,
        bound,
        directory,
        drives,
        plan: plan(case),
        events: 0,
        received: 0,
        launches: 0,
        wait_checks: 0,
        routed: 0,
        writes: 0,
        instruction: String::new(),
    };
    if given.live {
        let state = run.subject.engine().state();
        let live = state["connections"]
            .as_array()
            .and_then(|connections| connections.iter().find(|conn| conn["live"] == true))
            .expect("the given connection is live");
        run.bound.connection = Some(text(live, "connection_id").to_owned());
        run.events = state["events"].as_array().map_or(0, Vec::len);
        run.received = state["received"].as_array().map_or(0, Vec::len);
    }
    if let Some(machine) = run.subject.machine() {
        run.launches = machine.seams.count(COMMAND_STARTED);
    }
    run
}

fn pipe_holds() -> usize {
    let (_reader, mut writer) = std::io::pipe().unwrap();
    let flags = rustix::fs::fcntl_getfl(&writer).unwrap();
    rustix::fs::fcntl_setfl(&writer, flags | rustix::fs::OFlags::NONBLOCK).unwrap();
    let mut held = 0;
    loop {
        match writer.write(&[0; 32_768]) {
            Ok(written) => held += written,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => return held,
            Err(error) => panic!("fill a pipe: {error}"),
        }
    }
}

fn is_heartbeat(message: &Value) -> bool {
    message["endpoint"] == "heartbeat"
}

fn is_a_message(received: &Value) -> bool {
    !is_heartbeat(received)
        && received["message_id"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
}

impl Run {
    fn project(&self) -> PathBuf {
        match self.subject.tasks() {
            Some(tasks) => tasks.project.clone(),
            None => {
                let project = self.directory.join("project");
                std::fs::create_dir_all(&project).unwrap();
                project.canonicalize().unwrap()
            }
        }
    }

    fn drive(&self) -> &str {
        let (drive, _) = self
            .drives
            .first()
            .expect("a case about a drive file has a drive");
        drive
    }

    fn uploads_refused(&self) -> usize {
        drives::requests(self.subject.engine(), "upload_content", self.drive()).len()
    }

    fn command(&self) -> Value {
        let project = self.project();
        if self.plan.is_cancelled {
            let wait_ms = if self.plan.reports_running {
                250
            } else {
                50_000
            };
            return json!({"cmd": "echo run >> runs; trap '' TERM; cat > sink", "wait_ms": wait_ms, "on_wait_expiry": "detach"});
        }
        if self.plan.reports_running {
            return json!({
                "cmd": format!("echo run >> runs; while [ ! -e '{}' ]; do sleep 0.01; done", project.join("ended").display()),
                "wait_ms": 250, "on_wait_expiry": "detach",
            });
        }
        if self.plan.writes_a_drive_file {
            let wait_ms = if self.plan.upload_is_refused {
                50_000
            } else {
                0
            };
            return json!({
                "cmd": format!("echo run >> runs; printf machine > {}", in_drive(self.drive(), "written.txt")),
                "wait_ms": wait_ms,
            });
        }
        json!({"cmd": "echo run >> runs"})
    }

    fn input(&self) -> Value {
        let project = self.project();
        match self.plan.tool.as_str() {
            "exec_command" => self.command(),
            "edit" => {
                std::fs::write(project.join("file"), "before").unwrap();
                json!({"path": "file", "old_string": "before", "new_string": "after"})
            }
            "view_image" => {
                let image = base64::engine::general_purpose::STANDARD
                    .decode(ONE_PIXEL)
                    .unwrap();
                std::fs::write(project.join("image.png"), image).unwrap();
                json!({"path": "image.png"})
            }
            other => panic!("the tool {other} is not implemented"),
        }
    }

    fn execute(&mut self) {
        let payload = |session: &str, binding: &str, input: Value, project: &PathBuf| {
            json!({
                "instance_id": INSTANCE,
                "payload": {
                    "session_id": session, "binding_id": binding,
                    "tool_use_event_id": format!("call_{TASK}"), "task_id": TASK,
                    "tool": self.plan.tool, "input": input,
                    "sandbox_policy": policy(project, "disabled"),
                },
            })
        };
        let project = self.project();
        let (engine, control) = match &self.subject {
            Subject::Online { engine, .. } => (
                engine,
                payload("sess_unprepared", "bind_unprepared", self.input(), &project),
            ),
            subject => {
                let tasks = subject
                    .tasks()
                    .expect("a tool.execute needs a live connection");
                let seams = &tasks.machine().seams;
                self.wait_checks = seams.count(WAIT_CHECKED);
                self.routed = tasks.machine().routed();
                (
                    &tasks.engine,
                    payload(SESSION, BINDING, self.input(), &project),
                )
            }
        };
        if self.plan.upload_is_refused {
            answer_fault(
                engine,
                json!({
                    "endpoint": "upload_content", "action": "error",
                    "code": "unavailable", "status": 503, "count": 10_000,
                }),
            );
        }
        let issued = engine.control("execute", control);
        self.instruction = text(&issued, "message_id").to_owned();
    }

    fn deliver_again(&mut self) {
        let tasks = self
            .subject
            .tasks()
            .expect("an instruction is delivered again to a prepared binding");
        let machine = tasks.machine();
        let events = || tasks.engine.state()["events"].clone();
        let connection = || tasks.engine.state()["connections"][0].clone();
        let streams = connection()["streams"].clone();
        tasks
            .engine
            .control("break_stream", json!({"instance_id": INSTANCE}));
        machine.wait_for("resuming");
        machine.seams.advance(Duration::from_millis(1_200));
        wait_until("the stream resumed", || {
            connection()["streams"] != streams && connection()["stream_open"] == true
        });
        machine.wait_for("online");
        let resumed = events();
        assert!(
            resumed[self.events]["type"] == "connected",
            "the resumed stream began with {}",
            resumed[self.events]
        );
        self.events += 1;
        wait_until("the instruction delivered again", || {
            events().as_array().is_some_and(|events| {
                events[self.events..]
                    .iter()
                    .any(|event| event["message_id"] == self.instruction.as_str())
            })
        });
        let written = events().as_array().map_or(0, Vec::len);
        tasks.engine.advance(HEARTBEAT_INTERVAL);
        let beat = events()[written].clone();
        assert!(
            beat["type"] == "heartbeat",
            "after the delivery the server wrote {beat}"
        );
        wait_until("the answer to the heartbeat after the delivery", || {
            tasks
                .engine
                .received("heartbeat")
                .iter()
                .any(|answer| answer["body"]["request_message_id"] == beat["message_id"])
        });
        assert_eq!(
            machine.routed(),
            self.routed + 1,
            "the instruction delivered again was routed again"
        );
    }

    fn cause(&mut self, record: &mut Case, event: &Value) {
        let kind = text(event, "type");
        let again = event["message_id"].is_string();
        if let Subject::Offline { engine, machine } = &mut self.subject {
            assert!(
                kind == "connected" && machine.is_none(),
                "the event {kind} of an instance without a connection is not implemented"
            );
            let started = Machine::start_with_tools(
                record,
                &self.directory,
                &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
            );
            started.wait_for("online");
            *machine = Some(started);
            return;
        }
        match (kind, self.subject.tasks()) {
            ("heartbeat", _) => self.subject.engine().advance(HEARTBEAT_INTERVAL),
            ("session.prepare", None) => {
                let project = self.project();
                let cwd = if self.plan.preparation_fails {
                    project.join("missing")
                } else {
                    project
                };
                self.subject.engine().control(
                    "prepare",
                    json!({
                        "instance_id": INSTANCE,
                        "payload": {
                            "session_id": "sess_case", "binding_id": "bind_case",
                            "cwd": cwd, "drives": [], "drive_exclude": [],
                        },
                    }),
                );
            }
            ("session.close", Some(tasks)) => {
                tasks.engine.control(
                    "close",
                    json!({
                        "instance_id": INSTANCE,
                        "payload": { "session_id": SESSION, "binding_id": BINDING },
                    }),
                );
            }
            ("session.drives", Some(tasks)) => {
                let (_, access) = self
                    .drives
                    .first_mut()
                    .expect("a session.drives changes a binding that has a drive");
                *access = if access == "read_write" {
                    "read_only"
                } else {
                    "read_write"
                }
                .to_owned();
                let set: Vec<(&str, &str)> = self
                    .drives
                    .iter()
                    .map(|(drive, access)| (drive.as_str(), access.as_str()))
                    .collect();
                tasks.change_drives(SESSION, BINDING, &set);
            }
            ("tool.execute", _) if again => self.deliver_again(),
            ("tool.execute", _) => self.execute(),
            ("tool.stdin", Some(tasks)) if event["payload"]["chars"] == "" => {
                tasks.stdin(TASK, json!({"chars": "", "wait_ms": 0}));
            }
            ("tool.stdin", Some(tasks)) => {
                let seams = &tasks.machine().seams;
                self.writes += 1;
                let (chars, taken) = match (self.plan.last_write_is_taken_in_part, self.writes) {
                    (false, _) => ("x".to_owned(), REPLY_WAITING),
                    (true, 1) => ("a".repeat(pipe_holds() / 2), REPLY_WAITING),
                    (true, 2) => ("b".repeat(pipe_holds() / 4), REPLY_WAITING),
                    (true, 3) => ("c".repeat(32_768), WRITE_STARTED),
                    (true, more) => {
                        panic!("a write {more} after the one taken in part is not implemented")
                    }
                };
                let before = seams.count(taken);
                tasks.stdin(TASK, json!({"chars": chars, "write_seq": self.writes}));
                seams.wait_for_count(taken, before + 1);
            }
            ("tool.cancel", Some(tasks)) => {
                if !self.plan.reports_running {
                    tasks.wait_for_start(self.wait_checks);
                }
                let runs = tasks.project.join("runs");
                wait_until("the command wrote its start marker", || {
                    std::fs::read_to_string(&runs).is_ok_and(|text| !text.is_empty())
                });
                tasks.cancel(TASK, json!({}));
            }
            _ => panic!("the event {kind} in this state is not implemented"),
        }
    }

    fn event(&mut self, record: &mut Case, at: &str, event: &Value) -> Value {
        let kind = text(event, "type");
        self.cause(record, event);
        let engine = self.subject.engine();
        let state = engine.state();
        let events = state["events"].as_array().expect("the server's events");
        let index = (self.events..events.len())
            .find(|index| kind == "heartbeat" || events[*index]["type"] != "heartbeat")
            .unwrap_or_else(|| panic!("{at}: the server wrote no {kind}: {events:?}"));
        assert!(
            events[index]["type"] == kind,
            "{at}: the server's next event is {}, not the {kind} of the step",
            events[index]
        );
        self.events = index + 1;
        let sent = engine.control("sent_event", json!({ "index": index }));
        let sent: Value = serde_json::from_str(text(&sent, "data")).expect("an event is JSON");
        if let Err(difference) = self.bound.matches("event", event, &sent) {
            panic!("{at}: {difference}\nin {sent}");
        }
        if kind == "connected" {
            self.bound.connection = Some(text(&sent, "connection_id").to_owned());
        }
        sent
    }

    fn bring_about(&mut self, body: &Value) {
        let Some(tasks) = self.subject.tasks() else {
            return;
        };
        let seams = &tasks.machine().seams;
        if body["phase"] == "terminal" && self.plan.upload_is_refused {
            wait_until("the first refused upload", || self.uploads_refused() > 0);
            for _ in 0..30 {
                tasks.step(Duration::from_secs(1));
            }
        } else if !body["drive_sync"].is_null() {
            answer_fault(&tasks.engine, json!({"action": "clear"}));
            commit(
                &tasks.engine,
                self.drive(),
                &[write("written.txt", "developer")],
            );
        } else if body["kind"] == "execution" && body["phase"] == "running" {
            tasks.wait_for_start(self.wait_checks);
            seams.advance(WAIT);
        } else if body["kind"] == "control" && body["result"]["tool"] == "stdin" {
            seams.advance(WAIT);
        } else if body["phase"] == "terminal" && self.plan.is_cancelled {
            tasks.advance(KILL_AFTER_CANCEL);
        } else if body["phase"] == "terminal" && self.plan.reports_running {
            std::fs::write(tasks.project.join("ended"), "").unwrap();
        }
    }

    fn next_message(&mut self) -> Option<Value> {
        let state = self.subject.engine().state();
        let received = state["received"].as_array().expect("the server's messages");
        let index =
            (self.received..received.len()).find(|index| is_a_message(&received[*index]))?;
        self.received = index + 1;
        Some(received[index].clone())
    }

    fn request(&mut self, at: &str, request: &Value) -> Value {
        let path = text(request, "path");
        let endpoint = path
            .strip_prefix("/v1/client/")
            .unwrap_or_else(|| panic!("{path} is no upstream endpoint"));
        if endpoint == "heartbeat" {
            let state = self.subject.engine().state();
            let received = state["received"].as_array().expect("the server's messages");
            let passed = received[..self.received]
                .iter()
                .filter(|message| is_heartbeat(message))
                .count();
            let answers = wait_for_received(self.subject.engine(), "heartbeat", passed + 1);
            return answers[passed]["body"].clone();
        }
        self.bring_about(&request["body"]);
        let waited = Instant::now();
        let message = loop {
            if let Some(message) = self.next_message() {
                break message;
            }
            assert!(
                waited.elapsed() < WAIT_LIMIT,
                "{at}: tetral sent no request to {path}"
            );
            match &self.subject {
                Subject::Mounting(machine) if endpoint == "drive-sync" => {
                    machine.step(Duration::from_secs(5));
                }
                _ => std::thread::sleep(Duration::from_millis(10)),
            }
        };
        assert!(
            message["endpoint"] == endpoint,
            "{at}: tetral's next request is {message}, not one to {path}"
        );
        message["body"].clone()
    }

    fn end(&mut self, name: &str) {
        std::thread::sleep(PAUSE);
        if let Some(message) = self.next_message() {
            panic!("{name}: tetral sent {message}, which the case does not state");
        }
        let mut rejected = false;
        if let Some(tasks) = self.subject.tasks()
            && !self.plan.tool.is_empty()
        {
            let phases: Vec<Value> = tasks
                .reports(TASK)
                .iter()
                .map(|report| report["phase"].clone())
                .collect();
            rejected = phases.last().is_some_and(|last| last == "rejected");
            assert!(
                rejected || phases.last().is_some_and(|last| last == "terminal"),
                "{name}: the case ends with its call still open, after the reports {phases:?}"
            );
        }
        let Some(machine) = self.subject.machine() else {
            return;
        };
        if self.plan.tool != "exec_command" || matches!(self.subject, Subject::Online { .. }) {
            return;
        }
        if rejected {
            assert_eq!(
                machine.seams.count(COMMAND_STARTED),
                self.launches,
                "{name}: a rejected command was started"
            );
            assert!(
                !self.project().join("runs").exists(),
                "{name}: a rejected command ran"
            );
            return;
        }
        assert_eq!(
            machine.seams.count(COMMAND_STARTED),
            self.launches + 1,
            "{name}: the command was started other than once"
        );
        assert_eq!(
            std::fs::read_to_string(self.project().join("runs")).unwrap(),
            "run\n",
            "{name}: the command ran other than once"
        );
    }
}

#[test]
fn every_cli_direction_case_holds_for_tetral() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let cli_cases = cases::of_direction("cli");
    assert!(
        !cli_cases.is_empty(),
        "the case file has CLI-direction cases"
    );
    for case in &cli_cases {
        let name = text(case, "name");
        let mut record = record.case(name);
        let directory = tempfile::tempdir().unwrap();
        let mut run = start(&mut record, case, directory.path().to_owned());
        let mut requests = 0;
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let at = format!("{name}, step {}", index + 1);
            let expect = step["expect"]
                .as_object()
                .filter(|expect| {
                    step.as_object().is_some_and(|step| step.len() == 1) && expect.len() == 1
                })
                .unwrap_or_else(|| panic!("{at}: {step} is not implemented"));
            if let Some(event) = expect.get("event") {
                let sent = run.event(&mut record, &at, event);
                record.observe(format!("the server sent {sent}"));
            } else if let Some(request) = expect.get("request") {
                assert!(
                    request.as_object().is_some_and(|request| request
                        .keys()
                        .all(|member| { member == "path" || member == "body" })),
                    "{at}: {request} is not implemented"
                );
                let path = text(request, "path");
                requests += 1;
                let body = run.request(&at, request);
                if let Err(difference) = run.bound.holds("body", &request["body"], &body) {
                    panic!("{at}: {difference}\nin {body}");
                }
                record.observe(format!("tetral sent to {path}: {body}"));
            } else {
                panic!("{at}: {step} is not implemented");
            }
        }
        assert!(
            requests > 0,
            "{name}: a case without a request is not implemented"
        );
        run.end(name);
        record.pass();
    }
}
