#![cfg(target_os = "linux")]

use std::process::{Child, Command, Stdio};

use serde_json::{Value, json};
use tetral_tests::app_server::wait_until;
use tetral_tests::machine::{APP, CREDENTIAL, INSTANCE, KEY, bootstrap, one_credential_engine};
use tetral_tests::reference::ReferenceServer;

const IMAGE: &str = "ubuntu:24.04";
const TOOL_USER: &str = "65534:65534";
const SESSION: &str = "sess_container";
const BINDING: &str = "bind_container";
const PROJECT: &str = "/work/project";

struct Container {
    name: String,
    child: Child,
}

impl Container {
    fn start(engine: &ReferenceServer, label: &str, fuse: bool, server_run: &str) -> Container {
        let name = format!(
            "tetral-tests-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let tetral = tetral_tests::binaries::tetral();
        let mut command = Command::new("docker");
        command.args([
            "run",
            "--rm",
            "-i",
            "--name",
            &name,
            "--network",
            "host",
            "--security-opt",
            "apparmor=unconfined",
            "--env",
            "TETRAL_HOME=/state/root",
            "--volume",
            "/etc/ssl/certs:/etc/ssl/certs:ro",
            "--volume",
        ]);
        command.arg(format!("{}:/opt/tetral:ro", tetral.display()));
        if fuse {
            command.args([
                "--device",
                "/dev/fuse",
                "--cap-add",
                "SYS_ADMIN",
                "--volume",
                "/usr/bin/fusermount3:/usr/bin/fusermount3:ro",
            ]);
        }
        let script = format!(
            "mkdir -p /state {PROJECT} && chmod 755 /work {PROJECT} && printf readable > {PROJECT}/note.txt && {server_run}"
        );
        command.args([IMAGE, "/bin/sh", "-c", &script]);
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("docker starts");
        let bytes = serde_json::to_vec(&bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY)).unwrap();
        std::io::Write::write_all(child.stdin.as_mut().unwrap(), &bytes).unwrap();
        drop(child.stdin.take());
        let container = Container { name, child };
        let before = engine.received("ready").len();
        let mut container = container;
        wait_until("the ready of the App Server in the container", || {
            if let Ok(Some(status)) = container.child.try_wait() {
                let mut stderr = String::new();
                let _ = std::io::Read::read_to_string(
                    container.child.stderr.as_mut().unwrap(),
                    &mut stderr,
                );
                panic!("the container exited with {status}: {stderr}");
            }
            engine.received("ready").len() > before
        });
        container
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker")
            .args(["rm", "--force", &self.name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn configured_server_run(arguments: &str) -> String {
    format!(
        "/opt/tetral configure --app {APP} --from-stdin && exec /opt/tetral server run --app {APP} --container {arguments}"
    )
}

fn last_ready(engine: &ReferenceServer) -> Value {
    engine.received("ready").last().unwrap()["body"]["capabilities"].clone()
}

fn prepared(engine: &ReferenceServer, drives: Value) {
    let issued = engine.control(
        "prepare",
        json!({"instance_id": INSTANCE, "payload": {
            "session_id": SESSION, "binding_id": BINDING, "cwd": PROJECT,
            "drives": drives, "drive_exclude": [],
        }}),
    );
    let message = issued["message_id"].clone();
    let mut status = Value::Null;
    wait_until("the Session report", || {
        match engine
            .received("session-status")
            .into_iter()
            .find(|report| report["body"]["request_message_id"] == message)
        {
            Some(report) => {
                status = report["body"]["status"].clone();
                true
            }
            None => false,
        }
    });
    assert_eq!(status, "prepared");
}

fn ran(engine: &ReferenceServer, task_id: &str, cmd: &str) -> (i64, String, String) {
    engine.control(
        "execute",
        json!({"instance_id": INSTANCE, "payload": {
            "session_id": SESSION, "binding_id": BINDING,
            "tool_use_event_id": format!("call_{task_id}"), "task_id": task_id,
            "tool": "exec_command", "input": {"cmd": cmd},
            "sandbox_policy": {
                "schema_version": 1,
                "filesystem": {"rules": [{"path": "/", "access": "read_write"}]},
                "network": {"mode": "direct"},
            },
        }}),
    );
    let mut terminal = Value::Null;
    wait_until(
        &format!("the terminal report of {task_id}"),
        || match engine.received("tool-status").into_iter().find(|report| {
            report["body"]["task_id"] == task_id && report["body"]["phase"] == "terminal"
        }) {
            Some(report) => {
                terminal = report["body"]["result"]["result"].clone();
                true
            }
            None => false,
        },
    );
    let text = |stream: &str| {
        terminal[stream]["text"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    (
        terminal["exit_code"]
            .as_i64()
            .unwrap_or_else(|| panic!("no exit code in {terminal}")),
        text("stdout"),
        text("stderr"),
    )
}

#[test]
fn tasks_that_drop_to_another_user_cannot_read_the_credential_and_get_no_mount() {
    let record = tetral_tests::record!();

    let mut case = record.case(
        "in a container with /dev/fuse, server run --container --credentials-from-stdin as root",
    );
    let engine = one_credential_engine();
    let control = Container::start(
        &engine,
        "fuse",
        true,
        "exec /opt/tetral server run --app app_one --container --credentials-from-stdin",
    );
    let ready = last_ready(&engine);
    assert_eq!(ready["drives"]["mount"], true, "{ready}");
    drop(control);
    case.observe("the App Server in the container mounted its FUSE probe and offered the mount");
    case.pass();

    let mut case = record.case(
        "in a container with /dev/fuse, configure as root and server run --container --tool-user 65534:65534, with a Session of one drive",
    );
    let engine = one_credential_engine();
    let _dropped = Container::start(
        &engine,
        "tool-user",
        true,
        &configured_server_run(&format!("--tool-user {TOOL_USER}")),
    );
    let ready = last_ready(&engine);
    assert_eq!(
        (
            &ready["drives"]["mount"],
            &ready["tool_execution"]["isolation"]
        ),
        (&json!(false), &json!("container_permissive")),
        "{ready}"
    );
    prepared(
        &engine,
        json!([{"drive_id": "drive_a", "access": "read_write"}]),
    );
    assert_eq!(
        ran(&engine, "task_user", "id -u; cat note.txt"),
        (0, "65534\nreadable".to_owned(), String::new())
    );
    let (code, stdout, stderr) = ran(
        &engine,
        "task_credentials",
        "cat /state/root/credentials/credentials.json",
    );
    assert_eq!(
        (code, stdout.as_str()),
        (1, ""),
        "a task of the tool user read the credential: {stderr}"
    );
    assert!(stderr.contains("Permission denied"), "{stderr}");
    assert_eq!(
        ran(
            &engine,
            "task_environment",
            "printf '%s ' \"${TETRAL_DRIVES-unset}\"; printf x > \"$TMPDIR/written\" && printf written",
        ),
        (0, "unset written".to_owned(), String::new())
    );
    case.observe("the ready offered no mount; the task ran as 65534 and read note.txt, got Permission denied on credentials.json, saw no TETRAL_DRIVES and wrote to its TMPDIR");
    case.pass();

    let mut case = record.case(
        "in a container without /dev/fuse, server run --container --credentials-from-stdin as root, with a Session of one drive",
    );
    let engine = one_credential_engine();
    let _without = Container::start(
        &engine,
        "no-fuse",
        false,
        "exec /opt/tetral server run --app app_one --container --credentials-from-stdin",
    );
    assert_eq!(last_ready(&engine)["drives"]["mount"], false);
    prepared(
        &engine,
        json!([{"drive_id": "drive_a", "access": "read_write"}]),
    );
    assert_eq!(
        ran(
            &engine,
            "task_drives",
            "printf '%s' \"${TETRAL_DRIVES-unset}\""
        ),
        (0, "unset".to_owned(), String::new())
    );
    case.observe("without /dev/fuse the ready offered no mount and the task saw no TETRAL_DRIVES");
    case.pass();
}
