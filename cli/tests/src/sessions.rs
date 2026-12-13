use std::fs;
use std::path::Path;

use serde_json::{Value, json};

use crate::app_server::{request, wait_until};
use crate::machine::{CREDENTIAL, INSTANCE, KEY, Machine, bootstrap, seconds, send};
use crate::record::Case;
use crate::reference::ReferenceServer;

pub fn online_machine(case: &mut Case, engine: &ReferenceServer, directory: &Path) -> Machine {
    let machine = Machine::start(
        case,
        directory,
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    machine
}

pub fn prepare_on(engine: &ReferenceServer, instance: &str, payload: &Value) -> String {
    let issued = engine.control(
        "prepare",
        json!({ "instance_id": instance, "payload": payload }),
    );
    issued["message_id"].as_str().unwrap().to_owned()
}

pub fn prepare(engine: &ReferenceServer, payload: &Value) -> String {
    prepare_on(engine, INSTANCE, payload)
}

pub fn reports_for(engine: &ReferenceServer, message_id: &str) -> Vec<Value> {
    engine
        .received("session-status")
        .into_iter()
        .map(|received| received["body"].clone())
        .filter(|body| body["request_message_id"] == message_id)
        .collect()
}

pub fn outcome(engine: &ReferenceServer, message_id: &str) -> (String, String) {
    let mut reports = Vec::new();
    wait_until(&format!("the report answering {message_id}"), || {
        reports = reports_for(engine, message_id);
        !reports.is_empty()
    });
    let report = &reports[0];
    let status = report["status"].as_str().unwrap().to_owned();
    let detail = match status.as_str() {
        "prepared" => report["cwd"].as_str().unwrap().to_owned(),
        "failed" => report["error"]["code"].as_str().unwrap().to_owned(),
        _ => String::new(),
    };
    (status, detail)
}

pub fn prepared(cwd: &Path) -> (String, String) {
    (
        "prepared".to_owned(),
        cwd.canonicalize().unwrap().to_str().unwrap().to_owned(),
    )
}

pub fn failed(code: &str) -> (String, String) {
    ("failed".to_owned(), code.to_owned())
}

pub fn closed() -> (String, String) {
    ("closed".to_owned(), String::new())
}

pub fn sessions(machine: &Machine) -> Vec<Value> {
    let response = request(&machine.app_server.socket, "GET", "/v1/sessions").unwrap();
    assert_eq!(response.status, 200);
    response.json()["sessions"].as_array().unwrap().clone()
}

pub fn entries(machine: &Machine, session: &str) -> Vec<Value> {
    sessions(machine)
        .into_iter()
        .filter(|entry| entry["session_id"] == session)
        .collect()
}

pub fn state_of(machine: &Machine, session: &str) -> String {
    let entries = entries(machine, session);
    assert_eq!(entries.len(), 1, "{entries:?}");
    entries[0]["state"].as_str().unwrap().to_owned()
}

pub fn quiesce(machine: &Machine, routed: u64) {
    machine.seams.wait_for_count("route.session", routed);
    sessions(machine);
    sessions(machine);
}

pub fn new_connection(engine: &ReferenceServer, machine: &Machine) {
    new_connection_after(engine, machine, 1.2);
}

pub fn new_connection_after(engine: &ReferenceServer, machine: &Machine, backoff: f64) {
    let old = machine.status()["connection_id"].clone();
    send(
        engine,
        json!({
            "protocol_version": 1,
            "connection_id": old,
            "message_id": format!("msg_disconnect_{}", old.as_str().unwrap()),
            "type": "disconnect",
            "payload": { "scope": "connection", "retryable": true, "code": "stale_connection" },
        }),
    );
    machine.wait_for("disconnected");
    engine.advance(seconds(46.0));
    machine.seams.advance(seconds(backoff));
    let status = machine.wait_for("online");
    assert_ne!(status["connection_id"], old);
}

pub fn records(root: &Path, event: &str) -> Vec<Value> {
    let log = fs::read_to_string(root.join("logs/tetral.log")).unwrap_or_default();
    log.lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|record| record["event"] == event)
        .collect()
}
