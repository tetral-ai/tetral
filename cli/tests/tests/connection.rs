use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tetral_tests::app_server::{request, wait_until};
use tetral_tests::machine::{
    CLI_START, CREDENTIAL, FIRST_CONNECTION, INSTANCE, KEY, Machine, answer_fault, bootstrap,
    credential, engine, one_credential_engine, seconds, send, wait_for_received, wait_for_requests,
};
use tetral_tests::record::Case;
use tetral_tests::reference::ReferenceServer;
use tetral_tests::run::Tetral;
use tetral_tests::seams::Seams;
use tetral_tests::socket_directory;

const CONNECTION_MESSAGE: &str = "connection.message";

fn prepare(index: usize) -> Value {
    json!({
        "session_id": format!("sess_{index}"),
        "binding_id": format!("bind_{index}"),
        "cwd": "/tmp",
        "drives": [],
        "drive_exclude": [],
    })
}

fn session_close(message_id: &str, protocol_version: i64) -> Value {
    json!({
        "protocol_version": protocol_version,
        "connection_id": FIRST_CONNECTION,
        "message_id": message_id,
        "type": "session.close",
        "payload": { "session_id": "sess_closed", "binding_id": "bind_closed" },
    })
}

#[test]
fn a_refused_credential_blocks_before_ready_and_no_attempt_follows() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let engine = engine(
        &[
            credential(INSTANCE, CREDENTIAL, KEY, "active"),
            credential("inst_two", "ccred_two", "tetral_ck_instance_two", "active"),
            credential(INSTANCE, "ccred_revoked", "tetral_ck_revoked", "revoked"),
            credential(INSTANCE, "ccred_expired", "tetral_ck_expired", "expired"),
        ],
        json!({}),
    );
    for (name, credential_id, key, code) in [
        (
            "a key for another instance",
            "ccred_two",
            "tetral_ck_instance_two",
            "credential_invalid",
        ),
        (
            "a key for another credential ID",
            "ccred_other",
            KEY,
            "credential_invalid",
        ),
        (
            "an invalid key",
            CREDENTIAL,
            "tetral_ck_unknown",
            "credential_invalid",
        ),
        (
            "a revoked key",
            "ccred_revoked",
            "tetral_ck_revoked",
            "credential_revoked",
        ),
        (
            "an expired key",
            "ccred_expired",
            "tetral_ck_expired",
            "credential_expired",
        ),
    ] {
        let mut case = record.case(&format!("{name}: 401 {code}, blocked"));
        let directory = tempfile::tempdir().unwrap();
        let before = engine.requests("events").len();
        let machine = Machine::start(
            &mut case,
            directory.path(),
            &bootstrap(&engine.url, INSTANCE, credential_id, key),
        );
        let status = machine.wait_for("blocked");
        assert_eq!(status["last_error"]["code"], code);
        assert_eq!(status["connection_id"], Value::Null);
        machine.advance(seconds(120.0));
        let events = engine.requests("events");
        assert_eq!(events.len(), before + 1, "{events:?}");
        assert_eq!(events[before]["status"], 401);
        assert_eq!(events[before]["code"], code);
        assert_eq!(machine.attempts(), 1);
        assert_eq!(machine.state(), "blocked");
        case.observe(format!(
            "one events request answered 401 {code}; blocked with that last_error; still one attempt 120 seconds later"
        ));
        case.pass();
    }
    assert!(engine.requests("ready").is_empty());
}

#[test]
fn an_online_connection_refused_for_its_credential_or_instance_blocks_and_no_attempt_follows() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let disconnect = |code: &str| {
        json!({
            "protocol_version": 1,
            "connection_id": FIRST_CONNECTION,
            "message_id": "msg_refused",
            "type": "disconnect",
            "payload": { "scope": "connection", "retryable": false, "code": code },
        })
    };
    for (name, control, input, heartbeat, code) in [
        (
            "the credential of an online App Server revoked at the server",
            "credential",
            json!({ "action": "revoke", "credential_id": CREDENTIAL }),
            Some(401),
            "credential_revoked",
        ),
        (
            "the instance of an online App Server deregistered at the server",
            "answer",
            json!({
                "endpoint": "heartbeat", "action": "error",
                "code": "instance_unavailable", "status": 403,
            }),
            Some(403),
            "instance_unavailable",
        ),
        (
            "a disconnect of the connection, not retryable, with credential_revoked",
            "send",
            json!({ "instance_id": INSTANCE, "event": disconnect("credential_revoked") }),
            None,
            "credential_revoked",
        ),
        (
            "a disconnect of the connection, not retryable, with instance_unavailable",
            "send",
            json!({ "instance_id": INSTANCE, "event": disconnect("instance_unavailable") }),
            None,
            "instance_unavailable",
        ),
    ] {
        let mut case = record.case(name);
        let engine = one_credential_engine();
        let directory = tempfile::tempdir().unwrap();
        let machine = Machine::start(
            &mut case,
            directory.path(),
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
        );
        machine.wait_for("online");
        let attempts = engine.requests("events").len();
        engine.control(control, input);
        if let Some(status) = heartbeat {
            engine.advance(seconds(15.0));
            let heartbeats = wait_for_requests(&engine, "heartbeat", 1);
            assert_eq!(
                (&heartbeats[0]["status"], &heartbeats[0]["code"]),
                (&json!(status), &json!(code)),
                "{}",
                heartbeats[0]
            );
        }
        let blocked = machine.wait_for("blocked");
        assert_eq!(blocked["last_error"]["code"], code);
        let heartbeats = engine.requests("heartbeat").len();
        machine.advance(seconds(120.0));
        assert_eq!(
            (
                engine.requests("events").len(),
                engine.requests("heartbeat").len()
            ),
            (attempts, heartbeats)
        );
        assert_eq!(machine.state(), "blocked");
        case.observe(format!(
            "blocked with last_error {code}{}; no events request and no heartbeat in the 120 seconds after",
            heartbeat.map_or(String::new(), |status| format!(
                ", learnt from the next heartbeat's answer {status}"
            ))
        ));
        case.pass();
    }
}

#[test]
fn a_credential_expired_before_start_blocks_and_sends_no_request() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("credentials.json with an expires_at before this machine's time");
    let engine = one_credential_engine();
    let mut expired = bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY);
    expired["expires_at"] = json!("2000-01-01T00:00:00Z");
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(&mut case, directory.path(), &expired);
    let status = machine.wait_for("blocked");
    assert_eq!(status["last_error"]["code"], "credential_expired");
    machine.advance(seconds(120.0));
    assert_eq!(machine.attempts(), 0);
    assert_eq!(engine.state()["requests"].as_array().map_or(0, Vec::len), 0);
    case.observe("blocked with last_error credential_expired; no attempt and no request recorded by the reference server 120 seconds later");
    case.pass();
}

#[test]
fn a_grant_capped_at_the_credential_expiry_ends_the_connection_there() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("a credential expiring 10 seconds after the grant starts");
    let mut expiring = credential(INSTANCE, CREDENTIAL, KEY, "active");
    expiring["expires_at"] = json!("2030-01-01T00:00:10Z");
    let engine = engine(&[expiring], json!({}));
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    machine.advance(seconds(9.999));
    assert_eq!(machine.state(), "online");
    machine.advance(seconds(0.001));
    assert_eq!(machine.state(), "disconnected");
    case.observe(
        "online 9.999 seconds after the ready's first send; at 10 seconds the connection ended",
    );

    engine.advance(seconds(10.0));
    machine.advance(seconds(1.2));
    let status = machine.wait_for("blocked");
    assert_eq!(status["last_error"]["code"], "credential_expired");
    let events = engine.requests("events");
    assert_eq!(events.last().unwrap()["code"], "credential_expired");
    case.observe(
        "after the expiry the next attempt got 401 credential_expired and the CLI is blocked",
    );
    case.pass();
}

#[test]
fn a_non_connected_sse_event_does_not_restart_the_attempt_deadline() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("a heartbeat data event at five seconds before any connected event");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (send_event, receive_event) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap() > 2 {
            line.clear();
        }
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            )
            .unwrap();
        receive_event.recv().unwrap();
        socket.write_all(b"data: {\"protocol_version\":1,\"connection_id\":\"conn_1\",\"message_id\":\"msg_heartbeat\",\"type\":\"heartbeat\",\"payload\":{\"seq\":1}}\n\n").unwrap();
        socket.set_read_timeout(Some(seconds(5.0))).unwrap();
        line.clear();
        assert_eq!(
            reader.read_line(&mut line).unwrap(),
            0,
            "timed-out attempt closes its HTTP stream"
        );
    });
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("connecting");
    machine.seams.advance(seconds(5.0));
    machine.seams.hold(CONNECTION_MESSAGE);
    send_event.send(()).unwrap();
    machine.seams.wait_until_waiting(CONNECTION_MESSAGE, 1);
    machine.seams.release(CONNECTION_MESSAGE);
    machine.settle();
    assert_eq!(machine.state(), "connecting");
    machine.advance(seconds(4.999));
    assert_eq!(machine.state(), "connecting");
    machine.advance(seconds(0.001));
    assert_eq!(machine.state(), "disconnected");
    assert_eq!(machine.attempts(), 1);
    server.join().unwrap();
    case.observe("the real heartbeat data event was consumed at five seconds; the first attempt remained active at 9.999 seconds and closed at its original ten-second deadline");
    case.pass();
}

#[test]
fn failed_attempts_end_at_ten_seconds_and_wait_by_the_backoff() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case(
        "seven failed attempts, then three recovered streams with their own confirmed heartbeats",
    );
    let engine = one_credential_engine();
    let modes = [
        "hold_headers",
        "headers_only",
        "comments_only",
        "hold_headers",
        "headers_only",
        "comments_only",
        "hold_headers",
    ];
    for mode in modes {
        engine.control("events", json!({ "mode": mode, "count": 1 }));
    }
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    let bases = [1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0];
    for (index, (mode, base)) in modes.iter().zip(bases).enumerate() {
        let attempt = index as u64 + 1;
        machine.seams.wait_for_count("connection.attempt", attempt);
        wait_for_requests(&engine, "events", index + 1);
        engine.advance(seconds(1.0));
        machine.advance(seconds(9.999));
        assert_eq!(machine.state(), "connecting", "attempt {attempt}, {mode}");
        machine.advance(seconds(0.001));
        assert_eq!(machine.state(), "disconnected", "attempt {attempt}, {mode}");
        machine.advance(seconds(base - 0.001));
        assert_eq!(
            machine.attempts(),
            attempt,
            "the wait after attempt {attempt}"
        );
        machine.seams.advance(seconds(base * 0.2 + 0.001));
        machine
            .seams
            .wait_for_count("connection.attempt", attempt + 1);
        case.observe(format!(
            "attempt {attempt} ({mode}) connecting at 9.999 seconds and failed at 10; the next began after at least {base} and at most {} seconds",
            base * 1.2
        ));
    }
    machine.wait_for("online");
    engine.control("break_stream", json!({ "instance_id": INSTANCE }));
    machine.wait_for("resuming");
    machine.advance(seconds(29.999));
    assert_eq!(machine.attempts(), 8);
    machine.seams.advance(seconds(6.002));
    machine.seams.wait_for_count("connection.attempt", 9);
    let events = wait_for_requests(&engine, "events", 9);
    assert_eq!(events[8]["query"]["resume"], "true");
    machine.wait_for("online");
    case.observe("online; the stream broken before any heartbeat ACK was resumed after at least 30 and at most 36 seconds, the ready ACK resetting no backoff");

    for recovered in 0..3 {
        machine.wait_for("online");
        let grants = machine.seams.count("connection.granted");
        engine.advance(seconds(15.0));
        machine
            .seams
            .wait_for_count("connection.granted", grants + 1);
        engine.control("break_stream", json!({ "instance_id": INSTANCE }));
        machine.wait_for("resuming");
        machine.advance(seconds(0.999));
        assert_eq!(machine.attempts(), 9 + recovered);
        machine.seams.advance(seconds(0.201));
        machine
            .seams
            .wait_for_count("connection.attempt", 10 + recovered);
        let events = wait_for_requests(&engine, "events", (10 + recovered) as usize);
        assert_eq!(events[(9 + recovered) as usize]["query"]["resume"], "true");
        case.observe(format!(
            "recovered stream {} acknowledged its own heartbeat; its next recovery began after at least 1 and at most 1.2 seconds",
            recovered + 1,
        ));
    }
    case.pass();
}

#[test]
fn session_instructions_wait_for_the_ready_ack() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("staged until the matching ready ACK");
    let engine = one_credential_engine();
    answer_fault(
        &engine,
        json!({ "endpoint": "ready", "action": "wrong_identity" }),
    );
    answer_fault(
        &engine,
        json!({ "endpoint": "ready", "action": "withhold" }),
    );
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    wait_for_received(&engine, "ready", 1);

    send(
        &engine,
        json!({
            "protocol_version": 1,
            "connection_id": FIRST_CONNECTION,
            "message_id": "msg_stream_disconnect",
            "type": "disconnect",
            "payload": { "scope": "stream" },
        }),
    );
    let events = wait_for_requests(&engine, "events", 2);
    assert_eq!(events[1]["query"]["resume"], "true");
    assert_eq!(events[1]["connection_id"], FIRST_CONNECTION);
    machine.wait_for("registering");
    wait_for_received(&engine, "heartbeat", 1);
    case.observe("while staging, a stream-only disconnect resumed the connection at once and the resumed stream's heartbeat was answered");

    let mut repeated = prepare(1);
    repeated["cwd"] = json!("/");
    let issued: Vec<Value> = [prepare(0), prepare(1), repeated]
        .into_iter()
        .map(|payload| {
            engine.control(
                "prepare",
                json!({ "instance_id": INSTANCE, "payload": payload }),
            )["message_id"]
                .clone()
        })
        .collect();
    engine.advance(seconds(15.0));
    wait_for_received(&engine, "heartbeat", 2);
    assert_eq!(machine.routed(), 0);
    case.observe("three session.prepare, the last two for one binding with different cwd, and a later heartbeat arrived; the heartbeat was answered and no instruction was routed");

    machine.seams.advance(seconds(1.2));
    let readies = wait_for_requests(&engine, "ready", 2);
    assert_eq!(readies[0]["message_id"], readies[1]["message_id"]);
    assert_eq!(machine.routed(), 0);
    assert_eq!(machine.state(), "registering");
    case.observe(
        "the ACK with a wrong identity released nothing; ready was sent again with its message_id",
    );

    answer_fault(&engine, json!({ "action": "release" }));
    machine.seams.wait_for_count("route.session", 3);
    machine.wait_for("online");
    machine.settle();
    assert_eq!(machine.routed(), 3);
    let answered = |message_id: &Value| {
        let mut report = Value::Null;
        wait_until(&format!("the report answering {message_id}"), || {
            report = engine
                .received("session-status")
                .into_iter()
                .map(|received| received["body"].clone())
                .find(|body| body["request_message_id"] == *message_id)
                .unwrap_or(Value::Null);
            !report.is_null()
        });
        (report["status"].clone(), report["error"]["code"].clone())
    };
    assert_eq!(answered(&issued[1]), (json!("prepared"), Value::Null));
    assert_eq!(
        answered(&issued[2]),
        (json!("failed"), json!("binding_conflict"))
    );
    case.observe("after the matching ACK the three staged instructions were routed in arrival order: of the two for one binding the first prepared and the second got binding_conflict; the connection is online");
    case.pass();
}

#[test]
fn a_stream_lost_before_the_ready_ack_resumes_the_connection_without_a_second_ready() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("the stream ends after connected and before the ready is answered");
    let engine = one_credential_engine();
    answer_fault(
        &engine,
        json!({ "endpoint": "ready", "action": "withhold" }),
    );
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    wait_for_received(&engine, "ready", 1);
    engine.control("break_stream", json!({ "instance_id": INSTANCE }));
    machine.wait_for("resuming");
    machine.seams.advance(seconds(1.2));
    let events = wait_for_requests(&engine, "events", 2);
    assert_eq!(events[1]["query"]["resume"], "true");
    assert_eq!(
        events[1]["query"]["previous_connection_id"],
        FIRST_CONNECTION
    );
    assert_eq!(events[1]["connection_id"], FIRST_CONNECTION);
    machine.wait_for("registering");
    case.observe(
        "the next attempt resumed the same connection with resume=true, which is registering again",
    );

    answer_fault(&engine, json!({ "action": "release" }));
    machine.wait_for("online");
    machine.settle();
    assert_eq!(engine.requests("ready").len(), 1);
    case.observe("the first ready's ACK brought online and no second ready was sent");
    case.pass();
}

#[test]
fn sixty_four_staged_instructions_are_kept_and_one_more_abandons_the_connection() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    for (count, abandoned) in [(64, false), (65, true)] {
        let mut case = record.case(&format!(
            "{count} Session instructions before the ready ACK"
        ));
        let engine = one_credential_engine();
        let instructions: Vec<Value> = (0..count)
            .map(|index| json!({ "type": "session.prepare", "payload": prepare(index) }))
            .collect();
        engine.control(
            "dispatch_before_ready_ack",
            json!({ "instance_id": INSTANCE, "instructions": instructions }),
        );
        answer_fault(
            &engine,
            json!({ "endpoint": "ready", "action": "withhold" }),
        );
        let directory = tempfile::tempdir().unwrap();
        let machine = Machine::start(
            &mut case,
            directory.path(),
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
        );
        wait_for_received(&engine, "ready", 1);
        if !abandoned {
            engine.advance(seconds(15.0));
            wait_for_received(&engine, "heartbeat", 1);
            machine.advance(seconds(8.0));
            assert_eq!(machine.state(), "registering");
            answer_fault(&engine, json!({ "action": "release" }));
            machine.seams.wait_for_count("route.session", 64);
            let status = machine.wait_for("online");
            assert_eq!(status["connection_id"], FIRST_CONNECTION);
            machine.settle();
            assert_eq!(machine.routed(), 64);
            assert_eq!(engine.requests("ready").len(), 1);
            for index in 64..70 {
                engine.control(
                    "prepare",
                    json!({ "instance_id": INSTANCE, "payload": prepare(index) }),
                );
            }
            wait_until("a prepared report for each of the 70", || {
                let reports = engine.received("session-status");
                reports.len() == 70
                    && reports
                        .iter()
                        .all(|report| report["body"]["status"] == "prepared")
            });
            assert_eq!(engine.requests("events").len(), 1);
            case.observe(
                "64 staged instructions were all routed after the ACK, which came a heartbeat and 8 seconds of the App Server's clock later to the one ready request; with six more sent then, 70 preparations were reported prepared on the one connection",
            );
            case.pass();
            continue;
        }
        machine.wait_for("disconnected");
        assert_eq!(machine.routed(), 0);
        machine.advance(seconds(1.2));
        let events = wait_for_requests(&engine, "events", 2);
        assert_eq!(
            events[1]["query"]["previous_connection_id"],
            FIRST_CONNECTION
        );
        assert_eq!(events[1]["query"]["resume"], "false");
        assert_eq!(events[1]["code"], "previous_connection_active");
        machine.wait_for("disconnected");
        case.observe("the 65th abandoned the connection unrouted; the next attempt named it with resume=false and got 409 previous_connection_active");

        engine.advance(seconds(45.0));
        machine.advance(seconds(45.0));
        let status = machine.wait_for("online");
        assert_ne!(status["connection_id"], FIRST_CONNECTION);
        assert_eq!(machine.routed(), 0);
        case.observe("after the abandoned connection's lease, a new connection is online");
        case.pass();
    }
}

#[test]
fn a_stream_ended_at_its_maximum_age_is_resumed_on_the_same_connection() {
    use tetral_tests::tasks::{MAXIMUM_STREAM_AGE, TaskMachine};

    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case(
        "a server that ends each stream with a stream-only disconnect once it is 30 minutes old",
    );
    let directory = tempfile::tempdir().unwrap();
    let tasks = TaskMachine::start(&mut case, directory.path());
    let machine = tasks.machine();
    let connection = machine.status()["connection_id"].clone();
    let streams = tasks.engine.requests("events").len();
    tasks.advance(MAXIMUM_STREAM_AGE);
    let events = wait_for_requests(&tasks.engine, "events", streams + 1);
    assert_eq!(
        (
            &events[streams]["query"]["resume"],
            &events[streams]["connection_id"],
            &events[streams]["status"],
        ),
        (&json!("true"), &connection, &json!(200)),
        "{}",
        events[streams]
    );
    let heartbeats = tasks.engine.received("heartbeat").len();
    tasks.advance(seconds(15.0));
    wait_for_received(&tasks.engine, "heartbeat", heartbeats + 1);
    let status = machine.wait_for("online");
    assert_eq!(status["connection_id"], connection);
    assert_eq!(tasks.engine.requests("events").len(), streams + 1);
    case.observe("at the stream's 30th minute the CLI asked for the events again with resume=true and was answered 200 on the same connection; the next heartbeat was answered and the status reads online with that connection");
    case.pass();
}

#[test]
fn a_replayed_ack_grants_from_the_first_send() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    for (name, fault) in [
        (
            "a dropped ready ACK, replayed",
            json!({ "endpoint": "ready", "action": "drop" }),
        ),
        (
            "a ready ACK with valid_for_ms 45,001, then a valid one",
            json!({
                "endpoint": "ready",
                "action": "schema_fail",
                "body": {
                    "connection_id": FIRST_CONNECTION,
                    "message_id": "c1",
                    "accepted": true,
                    "valid_for_ms": 45_001,
                },
            }),
        ),
    ] {
        let mut case = record.case(name);
        let engine = one_credential_engine();
        answer_fault(&engine, fault);
        let directory = tempfile::tempdir().unwrap();
        let machine = Machine::start(
            &mut case,
            directory.path(),
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
        );
        wait_for_received(&engine, "ready", 1);
        machine.seams.wait_for_count("connection.answered", 1);
        machine.settle();
        assert_eq!(machine.state(), "registering");
        machine.seams.advance(seconds(1.2));
        machine.wait_for("online");
        let readies = engine.requests("ready");
        assert_eq!(readies.len(), 2);
        assert_eq!(readies[0]["message_id"], "c1");
        assert_eq!(readies[1]["message_id"], "c1");
        assert_eq!(engine.received("ready").len(), 1);
        machine.advance(seconds(43.799));
        assert_eq!(machine.state(), "online");
        machine.advance(seconds(0.001));
        assert_ne!(machine.state(), "online");
        case.observe("ready was sent again as c1 and online followed only the valid ACK; the deadline was the first send plus 45 seconds, not the retry's");
        case.pass();
    }

    let mut case = record.case("a dropped heartbeat ACK, replayed");
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        &directory.path().join("dropped"),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    machine.advance(seconds(20.0));
    answer_fault(
        &engine,
        json!({ "endpoint": "heartbeat", "action": "drop" }),
    );
    engine.advance(seconds(15.0));
    wait_for_received(&engine, "heartbeat", 1);
    machine.seams.wait_for_count("connection.answered", 2);
    machine.settle();
    machine.seams.advance(seconds(1.2));
    machine.seams.wait_for_count("connection.granted", 2);
    let heartbeats = engine.requests("heartbeat");
    assert_eq!(heartbeats.len(), 2);
    assert_eq!(heartbeats[0]["message_id"], heartbeats[1]["message_id"]);
    machine.advance(seconds(43.799));
    assert_eq!(machine.state(), "online");
    machine.advance(seconds(0.001));
    assert_ne!(machine.state(), "online");
    case.observe("the heartbeat was sent again under its message_id; its replayed ACK held the connection to the first send plus 45 seconds");
    case.pass();

    let mut case = record.case("an older heartbeat ACK after a newer one");
    let engine = one_credential_engine();
    let machine = Machine::start(
        &mut case,
        &directory.path().join("older"),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    machine.advance(seconds(10.0));
    answer_fault(
        &engine,
        json!({ "endpoint": "heartbeat", "action": "delay", "delay_ms": 20_000 }),
    );
    engine.advance(seconds(15.0));
    wait_for_received(&engine, "heartbeat", 1);
    machine.advance(seconds(5.0));
    engine.advance(seconds(15.0));
    wait_for_received(&engine, "heartbeat", 2);
    machine.seams.wait_for_count("connection.granted", 2);
    let answered = machine.seams.count("connection.answered");
    engine.advance(seconds(5.0));
    machine
        .seams
        .wait_for_count("connection.answered", answered + 1);
    machine.settle();
    assert_eq!(machine.seams.count("connection.granted"), 2);
    case.observe(
        "the delayed ACK of the first heartbeat arrived after the second's and renewed nothing",
    );

    machine.advance(seconds(42.0));
    assert_eq!(machine.state(), "online");
    machine.advance(seconds(3.0));
    assert_ne!(machine.state(), "online");
    case.observe("the connection lasted to the second heartbeat's first send plus 45 seconds");
    case.pass();
}

#[test]
fn a_conflict_blocks_only_from_forty_five_seconds_after_start() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case(
        "two more App Servers while the first holds the live connection, each conflicting at once and then once more 44.999 or 45 seconds after its start",
    );
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let first_bootstrap = bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY);
    let first = Machine::start(&mut case, &directory.path().join("first"), &first_bootstrap);
    first.wait_for("online");
    let mut seen = Vec::new();
    for (name, after_start, expected) in [
        ("second", 44.999, "disconnected"),
        ("third", 45.0, "blocked"),
    ] {
        let machine = Machine::start(&mut case, &directory.path().join(name), &first_bootstrap);
        wait_until("the first attempt's conflict", || {
            machine.attempts() == 1 && machine.state() == "disconnected"
        });
        machine.advance(CLI_START + seconds(after_start) - machine.seams.now());
        wait_until("the second attempt's conflict", || {
            machine.attempts() == 2 && machine.state() != "connecting"
        });
        let status = machine.status();
        assert_eq!(status["connection_state"], expected, "{name}");
        assert_eq!(
            status["last_error"]["code"], "connection_conflict",
            "{name}"
        );
        seen.push(format!("{after_start} s: {expected}"));
    }
    let events = engine.requests("events");
    assert_eq!(events.len(), 5);
    assert!(
        events[1..]
            .iter()
            .all(|event| event["code"] == "connection_conflict")
    );
    let first_status = first.status();
    assert_eq!(first_status["connection_state"], "online");
    assert_eq!(first_status["connection_id"], FIRST_CONNECTION);
    case.observe(format!(
        "every attempt of the other two got 409 connection_conflict; a conflict 44.999 seconds after start was retried and one at 45 seconds blocked ({}); the first stayed online on its connection",
        seen.join(", ")
    ));
    case.pass();

    let mut case = record.case("an immediate restart after tetral stop");
    let stop = Tetral::new(["stop"]).home(&first.root).run();
    case.command("tetral stop", &stop.exit());
    assert_eq!(stop.status.code(), Some(0), "{}", stop.exit());
    let Machine {
        app_server,
        seams: first_seams,
        root: first_root,
    } = first;
    let (run, _) = app_server.exited();
    case.command("tetral run (first)", &run.exit());
    assert_eq!(run.status.code(), Some(0), "{}", run.exit());
    drop(first_seams);
    let disconnects = engine.requests("disconnect");
    assert_eq!(disconnects.len(), 1, "{disconnects:?}");
    assert_eq!(
        (&disconnects[0]["status"], &disconnects[0]["connection_id"]),
        (&json!(200), &json!(FIRST_CONNECTION))
    );
    let restart_directory = directory.path().join("restart");
    std::fs::create_dir_all(&restart_directory).unwrap();
    let seams = Seams::serve(&restart_directory, CLI_START);
    let before = engine.requests("events").len();
    let restarted = Machine {
        app_server: Machine::run(&first_root, &seams),
        seams,
        root: first_root,
    };
    case.command("tetral run (restart)", "running");
    let status = restarted.wait_for("online");
    let events = engine.requests("events");
    assert_eq!(events.len(), before + 1, "{events:?}");
    assert_eq!(events[before]["code"], Value::Null);
    assert_eq!(restarted.attempts(), 1);
    assert_ne!(status["connection_id"], FIRST_CONNECTION);
    assert_eq!(status["last_error"], Value::Null);
    case.observe("the stop sent one disconnect of the live connection, answered 200; the restart was online at its first attempt, with no conflict");
    case.pass();

    let mut case = record.case("an immediate restart after SIGKILL");
    let killed = status["connection_id"].clone();
    let Machine {
        app_server,
        seams: restarted_seams,
        root,
    } = restarted;
    app_server.kill();
    case.command("SIGKILL to tetral run (restart)", "killed");
    drop(restarted_seams);
    let again_directory = directory.path().join("again");
    std::fs::create_dir_all(&again_directory).unwrap();
    let seams = Seams::serve(&again_directory, CLI_START);
    let before = engine.requests("events").len();
    let again = Machine {
        app_server: Machine::run(&root, &seams),
        seams,
        root,
    };
    case.command("tetral run (after the kill)", "running");
    let events = wait_for_requests(&engine, "events", before + 1);
    assert_eq!(events[before]["code"], "connection_conflict");
    again.wait_for("disconnected");
    engine.advance(seconds(46.0));
    again.seams.advance(seconds(1.2));
    let status = again.wait_for("online");
    assert_ne!(status["connection_id"], killed);
    assert_eq!(status["last_error"], Value::Null);
    assert_eq!(engine.requests("disconnect").len(), 1);
    case.observe("the killed App Server sent no disconnect; the restart got 409 connection_conflict while the old lease lasted, was not blocked, and was online at its first attempt after the lease");
    case.pass();
}

#[test]
fn a_failed_or_unanswered_disconnect_is_sent_once_and_the_shutdown_still_ends_by_its_deadline() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    for (name, fault, withheld) in [
        (
            "a disconnect answered 503 unavailable",
            json!({ "endpoint": "disconnect", "action": "error", "code": "unavailable", "status": 503 }),
            false,
        ),
        (
            "a disconnect whose answer never comes",
            json!({ "endpoint": "disconnect", "action": "withhold" }),
            true,
        ),
    ] {
        let mut case = record.case(name);
        let engine = one_credential_engine();
        let directory = tempfile::tempdir().unwrap();
        let mut machine = Machine::start(
            &mut case,
            directory.path(),
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
        );
        machine.wait_for("online");
        answer_fault(&engine, fault);
        let shutdown = request(&machine.app_server.socket, "POST", "/v1/shutdown").unwrap();
        assert_eq!(shutdown.status, 202);
        let disconnects = wait_for_requests(&engine, "disconnect", 1);
        if withheld {
            machine.seams.wait_for_count("shutdown.checked", 1);
            machine
                .seams
                .advance_within(Duration::from_millis(4_999), "shutdown.checked");
            assert!(machine.app_server.running());
            machine.seams.advance(Duration::from_millis(1));
        } else {
            assert_eq!(disconnects[0]["code"], "unavailable");
        }
        let Machine {
            app_server, seams, ..
        } = machine;
        let (run, _) = app_server.exited();
        case.command("tetral run", &run.exit());
        assert_eq!(run.status.code(), Some(0), "{}", run.exit());
        assert_eq!(engine.requests("disconnect").len(), 1);
        drop(seams);
        case.observe(if withheld {
            "the shutdown sent one disconnect, which Engine took but never answered; the process still ran 4.999 seconds after the shutdown on its controlled clock and exited 0 at 5 seconds, with no second disconnect"
        } else {
            "the shutdown sent one disconnect, answered 503 unavailable, and the process exited 0 without moving its clock and with no second disconnect"
        });
        case.pass();
    }
}

#[test]
fn a_deadline_passed_in_one_step_ends_the_connection_and_a_live_lease_delays_the_next() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case =
        record.case("the clock moves past the deadline in one step with the stream open");
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        &directory.path().join("sleep"),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    let stepped = Instant::now();
    machine.seams.advance(seconds(46.0));
    wait_until("the connection's passive end record", || {
        std::fs::read_to_string(machine.root.join("logs/tetral.log"))
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|record| {
                record["event"] == "connection.state_changed"
                    && record["connection.state"] == "disconnected"
            })
    });
    let took = stepped.elapsed();
    assert!(took < seconds(1.0), "{took:?}");
    case.observe(format!(
        "the connection ended {took:?} after the step, at the stepped time"
    ));
    drop(machine);
    case.pass();

    let mut case = record.case("resume withheld past the connection deadline");
    let engine = one_credential_engine();
    let machine = Machine::start(
        &mut case,
        &directory.path().join("withheld"),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    engine.control("events", json!({ "mode": "hold_headers", "count": 1 }));
    engine.control("break_stream", json!({ "instance_id": INSTANCE }));
    machine.wait_for("resuming");
    machine.seams.advance(seconds(1.2));
    let events = wait_for_requests(&engine, "events", 2);
    assert_eq!(events[1]["query"]["resume"], "true");
    engine.advance(seconds(44.5));
    machine.advance(seconds(43.81));
    assert_eq!(machine.state(), "disconnected");
    machine.seams.advance(seconds(2.4));
    let events = wait_for_requests(&engine, "events", 3);
    assert_eq!(
        events[2]["query"]["previous_connection_id"],
        FIRST_CONNECTION
    );
    assert_eq!(events[2]["query"]["resume"], "false");
    assert_eq!(events[2]["code"], "previous_connection_active");
    machine.wait_for("disconnected");
    let attempts = machine.attempts();
    machine.advance(seconds(0.999));
    assert_eq!(machine.attempts(), attempts);
    engine.advance(seconds(1.0));
    machine.seams.advance(seconds(0.001));
    let status = machine.wait_for("online");
    assert_ne!(status["connection_id"], FIRST_CONNECTION);
    case.observe("the held resume ran past the deadline, which ended the connection; the next attempt got 409 previous_connection_active with 500 ms left and waited 1 second; then a new connection was online");
    case.pass();
}

#[test]
fn an_ack_of_an_ended_connection_changes_nothing() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("a heartbeat ACK delivered after a new connection");
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    answer_fault(
        &engine,
        json!({ "endpoint": "heartbeat", "action": "delay", "delay_ms": 60_000 }),
    );
    engine.advance(seconds(15.0));
    wait_for_received(&engine, "heartbeat", 1);
    send(
        &engine,
        json!({
            "protocol_version": 1,
            "connection_id": FIRST_CONNECTION,
            "message_id": "msg_connection_disconnect",
            "type": "disconnect",
            "payload": { "scope": "connection", "retryable": true, "code": "stale_connection" },
        }),
    );
    machine.wait_for("disconnected");
    engine.advance(seconds(46.0));
    machine.seams.advance(seconds(1.2));
    let status = machine.wait_for("online");
    assert_ne!(status["connection_id"], FIRST_CONNECTION);
    machine.seams.wait_for_count("connection.granted", 2);

    let answered = machine.seams.count("connection.answered");
    engine.advance(seconds(14.0));
    machine
        .seams
        .wait_for_count("connection.answered", answered + 1);
    machine.settle();
    assert_eq!(machine.seams.count("connection.granted"), 2);
    case.observe("the old connection's delayed heartbeat ACK arrived on the new connection and granted nothing");

    machine.advance(seconds(44.999));
    assert_eq!(machine.state(), "online");
    machine.advance(seconds(0.001));
    assert_ne!(machine.state(), "online");
    case.observe("the new connection ended at its own ready's first send plus 45 seconds");
    case.pass();
}

#[test]
fn the_event_limit_and_the_protocol_version_are_checked_before_an_event_is_handled() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("protocol_version 2 and unknown optional fields");
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    let mut extended = session_close("msg_unknown_fields", 1);
    extended["extension"] = json!({ "kept": false });
    extended["payload"]["future"] = json!(true);
    send(&engine, extended);
    engine.outside_contract(|| send(&engine, session_close("msg_version_two", 2)));
    engine.advance(seconds(15.0));
    wait_for_received(&engine, "heartbeat", 1);
    assert_eq!(machine.routed(), 1);
    case.observe("the instruction with unknown members was routed and the one with protocol_version 2 was not");

    case.pass();

    let mut case = record.case("a connected event of 65,537 data bytes, then one of 65,536");
    let engine = one_credential_engine();
    for data_bytes in [65_537, 65_536] {
        engine.control(
            "events",
            json!({
                "mode": "pad_connected",
                "data_bytes": data_bytes,
                "outside_contract": data_bytes > 65_536,
            }),
        );
    }
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    wait_for_requests(&engine, "events", 1);
    machine.wait_for("disconnected");
    assert_eq!(engine.requests("ready").len(), 0);
    engine.advance(seconds(45.0));
    machine.seams.advance(seconds(1.201));
    machine.seams.wait_for_count("connection.attempt", 2);
    let ready = wait_for_received(&engine, "ready", 1);
    machine.wait_for("online");
    let events = engine.requests("events");
    assert_eq!(
        ready[0]["body"]["connection_id"],
        events[1]["connection_id"]
    );
    case.observe("the connected of 65,537 data bytes closed the stream and no ready was sent; the next attempt's connected of 65,536 was processed and its ready sent");
    case.pass();
}

#[test]
fn a_cli_below_the_minimum_version_is_blocked() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("ready refused with 403 cli_upgrade_required");
    let engine = engine(
        &[credential(INSTANCE, CREDENTIAL, KEY, "active")],
        json!({ "min_cli_version": "999.0.0" }),
    );
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    let status = machine.wait_for("blocked");
    assert_eq!(status["last_error"]["code"], "cli_upgrade_required");
    machine.advance(seconds(120.0));
    assert_eq!(machine.attempts(), 1);
    assert_eq!(engine.requests("ready").len(), 1);
    case.observe("blocked with cli_upgrade_required; no attempt or ready followed in 120 seconds");
    case.pass();
}

#[test]
fn a_ready_without_an_ack_for_forty_five_seconds_abandons_the_connection() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case =
        record.case("ready kept from the reference server for 45 seconds after connected");
    let engine = one_credential_engine();
    answer_fault(
        &engine,
        json!({ "endpoint": "ready", "action": "error", "code": "unavailable", "status": 503, "count": 2 }),
    );
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    wait_for_requests(&engine, "ready", 1);
    machine.seams.wait_for_count("connection.answered", 1);
    machine.advance(seconds(44.999));
    wait_for_requests(&engine, "ready", 2);
    assert_eq!(machine.state(), "registering");
    machine.advance(seconds(0.001));
    assert_eq!(machine.state(), "disconnected");
    assert!(engine.received("ready").is_empty());
    case.observe(
        "ready never reached the reference server; registering at 44.999 seconds, abandoned at 45",
    );

    machine.advance(seconds(1.2));
    let events = wait_for_requests(&engine, "events", 2);
    assert_eq!(
        events[1]["query"]["previous_connection_id"],
        FIRST_CONNECTION
    );
    assert_eq!(events[1]["query"]["resume"], "false");
    assert_eq!(events[1]["code"], "previous_connection_active");
    machine.wait_for("disconnected");
    engine.advance(seconds(45.0));
    machine.advance(seconds(45.0));
    let status = machine.wait_for("online");
    assert_ne!(status["connection_id"], FIRST_CONNECTION);
    case.observe("the retry got 409 previous_connection_active, and after the lease a new connection is online");
    case.pass();
}

#[test]
fn a_heartbeat_ack_taken_only_after_the_connection_deadline_renews_nothing() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case(
        "a heartbeat first sent 15 seconds after the ready, its ACK taken by the Connection owner once the connection deadline has passed",
    );
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.wait_for("online");
    machine.advance(seconds(15.0));
    answer_fault(
        &engine,
        json!({ "endpoint": "heartbeat", "action": "withhold" }),
    );
    engine.advance(seconds(15.0));
    wait_for_received(&engine, "heartbeat", 1);
    machine.seams.hold(CONNECTION_MESSAGE);
    engine.control("answer", json!({ "action": "release" }));
    machine.seams.wait_until_waiting(CONNECTION_MESSAGE, 1);
    machine.seams.advance(seconds(30.0));
    machine.seams.release(CONNECTION_MESSAGE);
    assert_ne!(machine.state(), "online");
    assert_eq!(machine.seams.count("connection.granted"), 1);
    case.observe("the connection ended at the ready's first send plus 45 seconds; the heartbeat's ACK, valid to 60 seconds, set no deadline");
    case.pass();
}

fn startup_records(root: &Path) -> Vec<(String, String)> {
    let log = std::fs::read_to_string(root.join("logs/tetral.log")).unwrap();
    log.lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|record| {
            record["event"]
                .as_str()
                .is_some_and(|event| event.starts_with("cold_start."))
        })
        .map(|record| {
            assert_eq!(record["cold_start.kind"], "cli");
            (
                record["event"].as_str().unwrap().to_owned(),
                record["cold_start.phase"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn stop(case: &mut Case, machine: Machine) -> PathBuf {
    let stop = Tetral::new(["stop"]).home(&machine.root).run();
    case.command("tetral stop", &stop.exit());
    assert_eq!(stop.status.code(), Some(0), "{}", stop.exit());
    let (run, _) = machine.app_server.exited();
    case.command("tetral run", &run.exit());
    assert_eq!(run.status.code(), Some(0), "{}", run.exit());
    machine.root
}

#[test]
fn ready_carries_the_startup_phases_until_one_is_accepted() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("a first ready answered 409 stale_connection, then an accepted one");
    let engine = one_credential_engine();
    answer_fault(
        &engine,
        json!({ "endpoint": "ready", "action": "error", "code": "stale_connection" }),
    );
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        &directory.path().join("stale"),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    wait_for_requests(&engine, "ready", 1);
    machine.wait_for("disconnected");
    machine.seams.advance(seconds(1.2));
    let events = wait_for_requests(&engine, "events", 2);
    assert_eq!(events[1]["code"], "previous_connection_active");
    machine.wait_for("disconnected");
    engine.advance(seconds(45.0));
    machine.seams.advance(seconds(45.0));
    machine.wait_for("online");
    let readies = engine.received("ready");
    assert_eq!(readies.len(), 1);
    assert_eq!(
        readies[0]["body"]["startup"],
        json!({ "config_ms": 0, "connect_ms": 0, "ready_ms": 46_200 })
    );
    let os = if cfg!(target_os = "macos") {
        "macos"
    } else {
        "linux"
    };
    let platform = json!([readies[0]["body"]["os"], readies[0]["body"]["arch"]]);
    assert_eq!(platform, json!([os, std::env::consts::ARCH]));
    let root = stop(&mut case, machine);
    let phases = ["config", "connect", "ready"];
    let expected: Vec<(String, String)> = phases
        .iter()
        .flat_map(|phase| {
            ["cold_start.phase_started", "cold_start.phase_completed"]
                .map(|event| (event.to_owned(), (*phase).to_owned()))
        })
        .collect();
    assert_eq!(startup_records(&root), expected);
    case.observe(format!("the accepted ready carried ready_ms 46,200, from the first connected to its own first send, and os and arch {platform}; the log holds each phase's start and completion once, in order"));
    case.pass();

    let mut case = record.case("a connect phase held past 2,147,483,647 ms");
    let engine = one_credential_engine();
    engine.control("events", json!({ "mode": "hold_headers", "count": 1 }));
    let machine = Machine::start(
        &mut case,
        &directory.path().join("held"),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    wait_for_requests(&engine, "events", 1);
    machine.advance(seconds(2_147_484.0));
    machine.seams.advance(seconds(1.2));
    machine.wait_for("online");
    let readies = engine.received("ready");
    assert_eq!(
        readies[0]["body"]["startup"],
        json!({ "config_ms": 0, "connect_ms": 2_147_483_647, "ready_ms": 0 })
    );
    case.observe("connect_ms was sent as 2,147,483,647");
    case.pass();

    let mut case =
        record.case("a first connected delayed by 2 seconds, a resume and a new connection");
    let engine = one_credential_engine();
    engine.control(
        "events",
        json!({ "mode": "delay_connected", "delay_ms": 2_000 }),
    );
    let machine = Machine::start(
        &mut case,
        &directory.path().join("delayed"),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    machine.seams.wait_for_count("connection.attempt", 1);
    machine.advance(seconds(2.0));
    engine.advance(seconds(2.0));
    machine.wait_for("online");
    let first = engine.received("ready")[0]["body"]["startup"].clone();
    let phase = |name: &str| first[name].as_i64().unwrap();
    assert!(phase("connect_ms") >= 2_000, "{first}");
    assert!(
        phase("config_ms") + phase("connect_ms") + phase("ready_ms") <= 2_000,
        "{first}"
    );
    engine.control("break_stream", json!({ "instance_id": INSTANCE }));
    machine.wait_for("resuming");
    machine.seams.advance(seconds(2.4));
    machine.wait_for("online");
    assert_eq!(engine.requests("ready").len(), 1);
    send(
        &engine,
        json!({
            "protocol_version": 1,
            "connection_id": FIRST_CONNECTION,
            "message_id": "msg_connection_disconnect",
            "type": "disconnect",
            "payload": { "scope": "connection", "retryable": true, "code": "stale_connection" },
        }),
    );
    machine.wait_for("disconnected");
    engine.advance(seconds(46.0));
    machine.seams.advance(seconds(4.8));
    machine.wait_for("online");
    let readies = engine.received("ready");
    assert_eq!(readies.len(), 2);
    assert_eq!(readies[1]["body"].get("startup"), None);
    case.observe(format!(
        "the first ready, 2,000 ms after the process started, carried {first}; the resume sent no ready; the new connection's ready carried no startup"
    ));
    case.pass();
}

fn redirecting_server(target: &str) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let answered = Arc::new(AtomicUsize::new(0));
    let counted = answered.clone();
    let location = format!("{target}/v1/client/events");
    std::thread::spawn(move || {
        for connection in listener.incoming() {
            let Ok(mut connection) = connection else {
                continue;
            };
            let mut reader = BufReader::new(connection.try_clone().unwrap());
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|read| read > 2) {
                line.clear();
            }
            counted.fetch_add(1, Ordering::SeqCst);
            let _ = connection.write_all(
                format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            );
        }
    });
    (format!("http://{address}"), answered)
}

fn counting_server() -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counted = accepted.clone();
    std::thread::spawn(move || {
        for connection in listener.incoming() {
            if connection.is_ok() {
                counted.fetch_add(1, Ordering::SeqCst);
            }
        }
    });
    (format!("http://{address}"), accepted)
}

#[test]
fn a_redirect_is_never_followed() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case("a server_url that answers with a redirect");
    let (target, reached) = counting_server();
    let (redirecting, redirected) = redirecting_server(&target);
    let directory = tempfile::tempdir().unwrap();
    let machine = Machine::start(
        &mut case,
        directory.path(),
        &bootstrap(&redirecting, INSTANCE, CREDENTIAL, KEY),
    );
    for attempt in 1..=3 {
        machine.seams.wait_for_count("connection.attempt", attempt);
        wait_until("the redirect", || {
            redirected.load(Ordering::SeqCst) >= attempt as usize
        });
        machine.wait_for("disconnected");
        machine
            .seams
            .advance(seconds(2.0_f64.powi(attempt as i32 - 1) * 1.2));
    }
    machine.seams.wait_for_count("connection.attempt", 4);
    assert_eq!(reached.load(Ordering::SeqCst), 0);
    assert_eq!(machine.status()["last_error"], Value::Null);
    case.observe("three attempts were redirected, each counted as a failed attempt; the redirect target received no request");
    case.pass();
}

const LOSS_EVENTS: [&str; 5] = [
    "connection.lost",
    "connection.late_answer",
    "connection.reconnect_started",
    "connection.recovered",
    "connection.recovery_renewed",
];

fn loss_records(root: &Path) -> Vec<Value> {
    let log = std::fs::read_to_string(root.join("logs/tetral.log")).unwrap_or_default();
    log.lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|record| LOSS_EVENTS.contains(&record["event"].as_str().unwrap()))
        .map(|record| {
            let told = record.as_object().unwrap().iter().filter(|(name, _)| {
                ["event", "message.id"].contains(&name.as_str())
                    || ["connection.", "lease.", "heartbeat.", "reconnect."]
                        .iter()
                        .any(|part| name.starts_with(part))
            });
            Value::Object(
                told.map(|(name, value)| (name.clone(), value.clone()))
                    .collect(),
            )
        })
        .collect()
}

fn wait_for_loss_records(root: &Path, count: usize) -> Vec<Value> {
    wait_until(&format!("{count} records of the loss"), || {
        loss_records(root).len() >= count
    });
    let records = loss_records(root);
    assert_eq!(records.len(), count, "{records:#?}");
    records
}

#[test]
fn a_lost_connection_is_recorded_with_its_last_grant_what_was_seen_of_the_next_heartbeat_and_the_way_back()
 {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let directory = tempfile::tempdir().unwrap();
    let online = |case: &mut Case, engine: &ReferenceServer, home: &str| {
        let machine = Machine::start(
            case,
            &directory.path().join(home),
            &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
        );
        machine.wait_for("online");
        machine
    };
    let renewed = |engine: &ReferenceServer, machine: &Machine| {
        let grants = machine.seams.count("connection.granted");
        machine.advance(seconds(15.0));
        engine.advance(seconds(15.0));
        machine
            .seams
            .wait_for_count("connection.granted", grants + 1);
        machine.settle();
    };
    let last_heartbeat = |engine: &ReferenceServer| {
        let sent = engine.requests("heartbeat").pop().unwrap()["message_id"].clone();
        let beats = engine.state()["events"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["type"] == "heartbeat")
            .count();
        (sent, json!(beats))
    };

    for (name, home, fault, last_answer, refusal) in [
        (
            "its answers withheld",
            "withheld",
            json!({ "endpoint": "heartbeat", "action": "withhold", "count": 100 }),
            "timeout",
            None,
        ),
        (
            "a refusal",
            "refused",
            json!({ "endpoint": "heartbeat", "action": "error", "code": "message_conflict" }),
            "refused",
            Some("message_conflict"),
        ),
        (
            "an answer for another message",
            "foreign",
            json!({ "endpoint": "heartbeat", "action": "wrong_identity", "count": 100 }),
            "invalid",
            None,
        ),
    ] {
        let mut case = record.case(&format!("a heartbeat with {name}, up to the deadline"));
        let engine = one_credential_engine();
        let machine = online(&mut case, &engine, home);
        renewed(&engine, &machine);
        let (granted, granted_seq) = last_heartbeat(&engine);
        assert_eq!(loss_records(&machine.root), Vec::<Value>::new());

        answer_fault(&engine, fault);
        machine.advance(seconds(15.0));
        engine.advance(seconds(15.0));
        wait_for_requests(&engine, "heartbeat", 2);
        machine.settle();
        let (challenged, challenged_seq) = last_heartbeat(&engine);
        for _ in 0..29 {
            machine.advance(seconds(1.0));
        }
        assert_eq!(machine.state(), "online");
        assert_eq!(loss_records(&machine.root), Vec::<Value>::new());
        machine.seams.advance(seconds(3.0));
        let lost = wait_for_loss_records(&machine.root, 1).remove(0);
        let sends = engine.requests("heartbeat").len() as u64 - 1;
        assert_eq!(
            [
                "event",
                "connection.id",
                "message.id",
                "connection.end",
                "connection.stream",
                "lease.seq",
                "lease.since_send_ms",
                "lease.since_confirmed_ms",
                "lease.overdue_ms",
                "heartbeat.challenges",
                "heartbeat.seq",
                "heartbeat.message_id",
                "heartbeat.since_received_ms",
                "heartbeat.last_answer",
                "heartbeat.refusal",
            ]
            .map(|field| lost[field].clone()),
            [
                json!("connection.lost"),
                json!(FIRST_CONNECTION),
                granted,
                json!("lease_expired"),
                json!("live"),
                granted_seq,
                json!(47_000),
                json!(47_000),
                json!(2_000),
                json!(1),
                challenged_seq,
                challenged,
                json!(32_000),
                json!(last_answer),
                json!(refusal),
            ],
            "{lost:#}"
        );
        let answered = lost["heartbeat.answers"].as_u64().unwrap();
        assert_eq!(lost["heartbeat.sends"], sends, "{lost:#}");
        assert!((1..=sends).contains(&answered), "{lost:#}");
        case.observe(format!("no record until the deadline, then one: {lost}"));
        case.pass();
    }
    let mut case = record.case(
        "a grant of a second try, no further heartbeat, a stall over the deadline and the way back",
    );
    let engine = one_credential_engine();
    answer_fault(&engine, json!({ "endpoint": "ready", "action": "drop" }));
    let machine = Machine::start(
        &mut case,
        &directory.path().join("stalled"),
        &bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY),
    );
    wait_for_received(&engine, "ready", 1);
    machine.seams.wait_for_count("connection.answered", 1);
    machine.settle();
    machine.seams.advance(seconds(1.2));
    machine.wait_for("online");
    machine.seams.advance(seconds(66.0));
    let lost = wait_for_loss_records(&machine.root, 1).remove(0);
    assert_eq!(
        lost,
        json!({
            "event": "connection.lost",
            "connection.id": FIRST_CONNECTION,
            "message.id": "c1",
            "connection.end": "lease_expired",
            "connection.stream": "live",
            "lease.seq": 0,
            "lease.since_send_ms": 67_200,
            "lease.since_confirmed_ms": 66_000,
            "lease.overdue_ms": 22_200,
            "heartbeat.challenges": 0,
        })
    );
    engine.control("events", json!({ "mode": "hold_headers", "count": 8 }));
    engine.advance(seconds(46.0));
    machine.seams.advance(seconds(19.0));
    let started = wait_for_loss_records(&machine.root, 2).remove(1);
    let scheduled = started["reconnect.scheduled_ms"].as_u64().unwrap();
    assert!((1_000..=1_200).contains(&scheduled), "{started:#}");
    assert_eq!(
        started,
        json!({
            "event": "connection.reconnect_started",
            "connection.id": FIRST_CONNECTION,
            "reconnect.attempt": 1,
            "reconnect.scheduled_ms": scheduled,
            "reconnect.elapsed_ms": 19_000,
        })
    );
    for attempt in 2..=9 {
        machine.seams.wait_for_count("connection.attempt", attempt);
        wait_for_requests(&engine, "events", attempt as usize);
        machine.advance(seconds(10.0));
        machine.seams.advance(seconds(36.0));
    }
    let status = machine.wait_for("online");
    let connection = status["connection_id"].clone();
    let records = wait_for_loss_records(&machine.root, 6);
    let attempts: Vec<&Value> = records[1..5]
        .iter()
        .map(|record| &record["reconnect.attempt"])
        .collect();
    assert_eq!(attempts, [1, 2, 4, 8]);
    let recovered = &records[5];
    let ready = engine.requests("ready").pop().unwrap();
    assert_eq!(
        [
            "event",
            "connection.id",
            "message.id",
            "connection.lost_id",
            "reconnect.offline_ms",
            "reconnect.attempts",
            "reconnect.elapsed_ms",
        ]
        .map(|field| recovered[field].clone()),
        [
            json!("connection.recovered"),
            connection.clone(),
            ready["message_id"].clone(),
            json!(FIRST_CONNECTION),
            json!(19_000 + 8 * 46_000),
            json!(9),
            json!(36_000),
        ],
        "{recovered:#}"
    );
    renewed(&engine, &machine);
    renewed(&engine, &machine);
    let records = wait_for_loss_records(&machine.root, 7);
    let first = &engine.received("heartbeat")[0];
    assert_eq!(
        records[6],
        json!({
            "event": "connection.recovery_renewed",
            "connection.id": connection,
            "message.id": first["message_id"],
            "heartbeat.seq": first["body"]["heartbeat_seq"],
        })
    );
    case.observe("a stall of 22.2 seconds past the deadline, which runs from the first send and not from the second try that was acknowledged, was told as such, as were a wait of 19 seconds instead of about one, attempts 1, 2, 4 and 8 of 9, the new connection and its first renewal; the next renewal added nothing");
    let log = std::fs::read_to_string(machine.root.join("logs/tetral.log")).unwrap();
    for secret in [KEY, engine.url.as_str()] {
        assert!(!log.contains(secret), "the log holds {secret}");
    }
    case.pass();

    let mut case = record.case("an answer read once its connection was given up");
    let engine = one_credential_engine();
    let machine = online(&mut case, &engine, "late");
    machine.advance(seconds(15.0));
    answer_fault(
        &engine,
        json!({ "endpoint": "heartbeat", "action": "withhold" }),
    );
    engine.advance(seconds(15.0));
    wait_for_received(&engine, "heartbeat", 1);
    machine.seams.hold(CONNECTION_MESSAGE);
    engine.control("answer", json!({ "action": "release" }));
    machine.seams.wait_until_waiting(CONNECTION_MESSAGE, 1);
    machine.seams.advance(seconds(50.0));
    machine.seams.release(CONNECTION_MESSAGE);
    let records = wait_for_loss_records(&machine.root, 2);
    let (challenged, challenged_seq) = last_heartbeat(&engine);
    assert_eq!(
        records,
        [
            json!({
                "event": "connection.lost",
                "connection.id": FIRST_CONNECTION,
                "message.id": "c1",
                "connection.end": "lease_expired",
                "connection.stream": "live",
                "lease.seq": 0,
                "lease.since_send_ms": 65_000,
                "lease.since_confirmed_ms": 65_000,
                "lease.overdue_ms": 20_000,
                "heartbeat.challenges": 1,
                "heartbeat.seq": challenged_seq,
                "heartbeat.message_id": challenged,
                "heartbeat.since_received_ms": 50_000,
                "heartbeat.sends": 1,
                "heartbeat.since_send_ms": 50_000,
                "heartbeat.answers": 0,
            }),
            json!({
                "event": "connection.late_answer",
                "connection.id": FIRST_CONNECTION,
                "message.id": challenged,
                "heartbeat.seq": challenged_seq,
                "heartbeat.since_first_send_ms": 50_000,
                "heartbeat.last_answer": "acknowledged_expired",
            }),
        ]
    );
    case.observe("the loss told one send and no answer seen; the ACK that Engine had given was then told as one that came too late");
    case.pass();
}
