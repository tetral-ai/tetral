use std::path::Path;

use serde_json::{Value, json};
use tetral_tests::app_server::wait_until;
use tetral_tests::machine::{
    CREDENTIAL, INSTANCE, KEY, Machine, bootstrap, one_credential_engine, seconds,
};
use tetral_tests::mcp::{TestServer, alive, page, reports_of, tool, wait_for_reports_of};
use tetral_tests::record::Case;
use tetral_tests::reference::ReferenceServer;
use tetral_tests::run::Tetral;
use tetral_tests::socket_directory;
use tetral_tests::tasks::{BINDING, SESSION, TaskMachine};

const TEST_SERVER: &str = env!("CARGO_BIN_EXE_mcp-test-server");
const FILES: &str = "files";
const NOTES: &str = "notes";

fn scenario(calls: Value) -> Value {
    json!({ "pages": [page(None, vec![tool("work")], None)], "calls": calls })
}

struct Servers {
    tasks: TaskMachine,
    files: TestServer,
    notes: TestServer,
    _directory: tempfile::TempDir,
}

impl Servers {
    fn start(case: &mut Case, files_calls: Value, notes_calls: Value) -> Servers {
        let directory = tempfile::tempdir().unwrap();
        let files = TestServer::new(
            &directory.path().join(FILES),
            Path::new(TEST_SERVER),
            scenario(files_calls),
        );
        let notes = TestServer::http(
            &directory.path().join(NOTES),
            Path::new(TEST_SERVER),
            scenario(notes_calls),
        );
        let tasks = TaskMachine::start_prepared_with_environment(
            case,
            directory.path(),
            &[("TETRAL_DRIVES", "/inherited/drives".to_owned())],
            &[],
            |root| {
                files.add(root, FILES);
                notes.add(root, NOTES);
            },
        );
        wait_for_reports_of(&tasks.engine, FILES, 1);
        wait_for_reports_of(&tasks.engine, NOTES, 1);
        Servers {
            tasks,
            files,
            notes,
            _directory: directory,
        }
    }

    fn call(&self, session: &str, binding: &str, task_id: &str, server: &str) {
        self.call_tool(session, binding, task_id, server, "work");
    }

    fn call_tool(&self, session: &str, binding: &str, task_id: &str, server: &str, tool: &str) {
        self.tasks.mcp_call_with(
            session,
            binding,
            task_id,
            json!({"server": server, "tool": tool, "arguments": {"task": task_id}}),
        );
    }
}

fn ended(report: &Value) -> Value {
    json!([report["result"]["status"], report["result"]["error"]])
}

fn texts(report: &Value) -> Value {
    report["result"]["result"]["content"].clone()
}

fn readies(engine: &ReferenceServer) -> Vec<Value> {
    engine
        .received("ready")
        .into_iter()
        .map(|received| received["body"].clone())
        .collect()
}

fn local_mcp(ready: &Value) -> Value {
    ready["capabilities"]["local_mcp"].clone()
}

fn rows(engine: &ReferenceServer) -> Vec<String> {
    engine.state()["tool_lists"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|row| row["instance_id"] == INSTANCE)
        .map(|row| row["server"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn every_session_shares_one_connection_to_a_stdio_and_to_an_http_server() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case(
        "a stdio server and a loopback HTTP server; two bindings each call both while every call is held, then the calls are released",
    );
    let held = |barrier: &str| json!({"work": {"result": {"content": [{"type": "text", "text": barrier}]}, "hold": barrier}});
    let servers = Servers::start(&mut case, held("files"), held("notes"));
    let tasks = &servers.tasks;
    let prepared = tasks.prepare("sess_b", "bind_b", &tasks.project, None);
    tasks.wait_prepared(&prepared);
    servers.call(SESSION, BINDING, "task_files_a", FILES);
    servers.call(SESSION, BINDING, "task_notes_a", NOTES);
    servers.call("sess_b", "bind_b", "task_files_b", FILES);
    servers.call("sess_b", "bind_b", "task_notes_b", NOTES);
    let files = servers.files.wait_for_processes(1)[0];
    let notes = servers.notes.wait_for_processes(1)[0];
    servers.files.wait_for_received(files, "tools/call", 2);
    servers.notes.wait_for_received(notes, "tools/call", 2);
    servers.files.control(files, json!({"release": "files"}));
    servers.notes.control(notes, json!({"release": "notes"}));
    for (task_id, text) in [
        ("task_files_a", "files"),
        ("task_files_b", "files"),
        ("task_notes_a", "notes"),
        ("task_notes_b", "notes"),
    ] {
        let terminal = tasks.terminal(task_id);
        assert_eq!(terminal["result"]["status"], "success", "{terminal}");
        assert_eq!(texts(&terminal), json!([{"type": "text", "text": text}]));
    }
    assert_eq!(servers.files.processes(), [files]);
    assert_eq!(servers.files.received(files, "initialize").len(), 1);
    assert_eq!(servers.notes.received(notes, "initialize").len(), 1);
    let arguments: Vec<Value> = servers
        .notes
        .received(notes, "tools/call")
        .iter()
        .map(|call| call["params"]["arguments"]["task"].clone())
        .collect();
    assert_eq!(arguments.len(), 2);
    assert!(arguments.contains(&json!("task_notes_a")), "{arguments:?}");
    assert!(arguments.contains(&json!("task_notes_b")), "{arguments:?}");
    case.observe("both calls of each server were in the server at once and all four succeeded; the stdio server ran one process with one initialize, the HTTP server got one initialize");
    case.pass();

    let mut case = record.case("the HTTP server's record of the requests after its initialize");
    let entries = servers.notes.entries(notes);
    let posted: Vec<&Value> = entries
        .iter()
        .filter(|entry| entry.get("message").is_some())
        .collect();
    assert_eq!(posted[0]["message"]["method"], "initialize");
    assert_eq!(
        json!([posted[0]["session"], posted[0]["protocol_version"]]),
        json!([null, null])
    );
    for entry in &posted[1..] {
        assert_eq!(
            json!([entry["session"], entry["protocol_version"]]),
            json!(["mcp-test-session", "2025-06-18"]),
            "{entry}"
        );
    }
    assert_eq!(
        entries
            .iter()
            .filter_map(|entry| entry.get("stream"))
            .collect::<Vec<_>>(),
        [&json!("mcp-test-session")]
    );
    case.observe("every POST after initialize carried Mcp-Session-Id mcp-test-session and MCP-Protocol-Version 2025-06-18, and one GET stream was opened with the session");
    case.pass();

    let mut case = record.case("the started record of the stdio server");
    assert_eq!(servers.files.started(files)["tetral_variables"], json!([]));
    case.observe("the stdio server's environment held no TETRAL_ variable although the App Server's held TETRAL_HOME, TETRAL_DRIVES and the test seams");
    case.pass();
}

#[test]
fn a_cancel_reaches_an_http_server_as_a_cancelled_notification() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("a call the HTTP server holds; tool.cancel of it");
    let servers = Servers::start(
        &mut case,
        json!({}),
        json!({"work": {"result": {"content": []}, "hold": "late"}}),
    );
    let tasks = &servers.tasks;
    servers.call(SESSION, BINDING, "task_notes", NOTES);
    let notes = servers.notes.wait_for_processes(1)[0];
    let sent = servers.notes.wait_for_received(notes, "tools/call", 1)[0].clone();
    tasks.cancel("task_notes", json!({}));
    let notification = servers
        .notes
        .wait_for_received(notes, "notifications/cancelled", 1)[0]
        .clone();
    assert_eq!(
        notification["params"],
        json!({"requestId": sent["id"], "reason": "cancelled by Engine"})
    );
    assert_eq!(
        ended(&tasks.terminal("task_notes")),
        json!(["error", {"kind": "cancelled", "message": "cancelled after the call was sent", "detail": {"sent": true}}])
    );
    servers.call(SESSION, BINDING, "task_after", NOTES);
    servers.notes.control(notes, json!({"release": "late"}));
    assert_eq!(tasks.terminal("task_after")["result"]["status"], "success");
    assert_eq!(tasks.reports("task_notes").len(), 1);
    case.observe("notifications/cancelled with the call's requestId reached the HTTP server, the call ended cancelled with sent true, and the same connection answered the next call");
    case.pass();
}

#[test]
fn a_crash_or_a_timeout_of_one_server_leaves_the_other_serving() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case(
        "the HTTP server never answers a call; at 300 seconds it times out; the stdio server answers a call meanwhile",
    );
    let calls = json!({
        "work": {"result": {"content": [{"type": "text", "text": "done"}]}},
        "hang": {"never": true},
    });
    let servers = Servers::start(&mut case, calls.clone(), calls);
    let tasks = &servers.tasks;
    let seams = &tasks.machine().seams;
    servers.call_tool(SESSION, BINDING, "task_silent", NOTES, "hang");
    let notes = servers.notes.wait_for_processes(1)[0];
    let sent = servers.notes.wait_for_received(notes, "tools/call", 1)[0].clone();
    servers.call(SESSION, BINDING, "task_quick", FILES);
    assert_eq!(tasks.terminal("task_quick")["result"]["status"], "success");
    tasks.advance(seconds(299.0));
    seams.advance_within(seconds(0.999), "mcp.call_checked");
    assert!(tasks.reports("task_silent").is_empty());
    seams.advance(seconds(0.001));
    assert_eq!(
        ended(&tasks.terminal("task_silent")),
        json!(["error", {"kind": "mcp_timeout", "message": "no answer within 300 seconds"}])
    );
    let notification = servers
        .notes
        .wait_for_received(notes, "notifications/cancelled", 1)[0]
        .clone();
    assert_eq!(
        notification["params"],
        json!({"requestId": sent["id"], "reason": "request timeout"})
    );
    servers.call(SESSION, BINDING, "task_files_after", FILES);
    assert_eq!(
        tasks.terminal("task_files_after")["result"]["status"],
        "success"
    );
    case.observe("the HTTP call ended mcp_timeout at 300 seconds with notifications/cancelled reason request timeout, while the stdio server answered before and after");
    case.pass();

    let mut case =
        record.case("the stdio server exits during a call; then a call to the HTTP server");
    servers.call_tool(SESSION, BINDING, "task_crash", FILES, "hang");
    let files = servers.files.wait_for_processes(1)[0];
    servers.files.wait_for_received(files, "tools/call", 3);
    servers.files.control(files, json!({"exit": 3}));
    assert_eq!(
        ended(&tasks.terminal("task_crash")),
        json!(["error", {"kind": "mcp_server_exited", "message": "the MCP connection ended before the answer"}])
    );
    let exited = wait_for_reports_of(&tasks.engine, FILES, 2)[1].clone();
    assert_eq!(
        json!([exited["tools"], exited["error"]["code"]]),
        json!([[], "mcp_server_exited"])
    );
    servers.call(SESSION, BINDING, "task_notes_after", NOTES);
    assert_eq!(
        tasks.terminal("task_notes_after")["result"]["status"],
        "success"
    );
    assert!(alive(notes));
    assert_eq!(servers.notes.received(notes, "initialize").len(), 1);
    assert_eq!(reports_of(&tasks.engine, NOTES).len(), 1);
    case.observe("the stdio call ended mcp_server_exited and its server was reported with tools [] and mcp_server_exited; the HTTP server answered the next call on its first connection and was not reported again");
    case.pass();
}

#[test]
fn each_ready_names_the_configured_servers_and_the_engine_keeps_only_their_tool_lists() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record
        .case("a stdio server, an HTTP server and a server whose program is missing; tetral run");
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let pages = json!({ "pages": [page(None, vec![tool("work")], None)] });
    let files = TestServer::new(
        &directory.path().join(FILES),
        Path::new(TEST_SERVER),
        pages.clone(),
    );
    let notes = TestServer::http(&directory.path().join(NOTES), Path::new(TEST_SERVER), pages);
    let machine = Machine::start_prepared(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
        Tetral::new(["run"]),
        |root| {
            files.add(root, FILES);
            notes.add(root, NOTES);
            let run = Tetral::new(["mcp", "add", "broken", "--", "/nonexistent/server"])
                .home(root)
                .run();
            assert_eq!(run.status.code(), Some(0), "{}", run.exit());
        },
    );
    machine.wait_for("online");
    wait_for_reports_of(&engine, FILES, 1);
    wait_for_reports_of(&engine, NOTES, 1);
    let broken = wait_for_reports_of(&engine, "broken", 1)[0].clone();
    assert_eq!(
        json!([broken["tools"], broken["error"]["code"]]),
        json!([[], "mcp_start_failed"])
    );
    assert_eq!(
        local_mcp(&readies(&engine)[0]),
        json!({"schema_version": 1, "servers": ["broken", "files", "notes"]})
    );
    assert_eq!(rows(&engine), ["broken", "files", "notes"]);
    case.observe("the ready named broken, files and notes; broken was reported with tools [] and mcp_start_failed and kept its name in servers");
    case.pass();

    let mut case = record.case("tetral stop; tetral mcp remove notes and broken; tetral run");
    let root = machine.root.clone();
    let stop = Tetral::new(["stop"]).home(&root).run();
    assert_eq!(stop.status.code(), Some(0), "{}", stop.exit());
    let (run, _) = machine.app_server.exited();
    assert!(run.status.success(), "{}", run.exit());
    for name in [NOTES, "broken"] {
        let removed = Tetral::new(["mcp", "remove", name]).home(&root).run();
        assert_eq!(removed.status.code(), Some(0), "{}", removed.exit());
    }
    let again = Machine {
        app_server: Machine::run(&root, &machine.seams),
        seams: machine.seams,
        root: root.clone(),
    };
    case.command("tetral run", "running");
    again.wait_for("online");
    wait_until("the second ready", || readies(&engine).len() == 2);
    assert_eq!(
        local_mcp(&readies(&engine)[1]),
        json!({"schema_version": 1, "servers": ["files"]})
    );
    wait_for_reports_of(&engine, FILES, 2);
    assert_eq!(rows(&engine), ["files"]);
    case.observe("the next ready named only files and the Engine kept only the files row");
    case.pass();

    let mut case = record.case("tetral stop; tetral mcp remove files; tetral run");
    let stop = Tetral::new(["stop"]).home(&root).run();
    assert_eq!(stop.status.code(), Some(0), "{}", stop.exit());
    let (run, _) = again.app_server.exited();
    assert!(run.status.success(), "{}", run.exit());
    let removed = Tetral::new(["mcp", "remove", FILES]).home(&root).run();
    assert_eq!(removed.status.code(), Some(0), "{}", removed.exit());
    let last = Machine {
        app_server: Machine::run(&root, &again.seams),
        seams: again.seams,
        root,
    };
    case.command("tetral run", "running");
    last.wait_for("online");
    wait_until("the third ready", || readies(&engine).len() == 3);
    assert_eq!(
        local_mcp(&readies(&engine)[2]),
        json!({"schema_version": 1, "servers": []})
    );
    assert_eq!(rows(&engine), Vec::<String>::new());
    for ready in readies(&engine) {
        let controls = &ready["capabilities"]["tool_execution"]["controls"];
        assert!(
            controls.as_array().unwrap().contains(&json!("cancel")),
            "{controls}"
        );
    }
    case.observe("the ready after the last removal sent servers [] and the Engine kept no row; every ready declared the cancel control");
    case.pass();
}
