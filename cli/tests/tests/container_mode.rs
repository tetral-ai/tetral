#![cfg(target_os = "linux")]

use std::io::BufRead;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use serde_json::{Value, json};
use tetral_tests::app_server::{socket_path, wait_until};
use tetral_tests::drives::{
    self, DRIVE, DriveMachine, READ_WRITE, commit, in_drive, outcome, write,
};
use tetral_tests::machine::{
    CREDENTIAL, INSTANCE, KEY, SYSTEM_PATH, answer_fault, bootstrap, credential,
    one_credential_engine,
};
use tetral_tests::run::{INHERITED_DESCRIPTOR, Tetral, finish};
use tetral_tests::socket_directory;
use tetral_tests::tasks::{
    BINDING, ContainerRun, SESSION, TaskMachine, WAIT_CHECKED, millis, open_policy, policy,
};

const RENEWED: &str = "ccred_renewed";
const RENEWED_KEY: &str = "tetral_ck_renewed";
const PNG: &[u8] = include_bytes!("../../crates/protocol/tests/images/image.png");

const PEEK: &str = r#"
import errno, sys
pid = sys.argv[1]
try:
    memory = open(f"/proc/{pid}/mem", "rb")
    start = int(open(f"/proc/{pid}/maps").readline().split("-")[0], 16)
    memory.seek(start)
    memory.read(1)
    print("read")
except OSError as error:
    print(errno.errorcode[error.errno])
"#;

struct Traceable(Child);

impl Traceable {
    fn start() -> Traceable {
        let mut child = Command::new("python3")
            .args([
                "-c",
                "import ctypes, sys, time\n\
                 ctypes.CDLL(None).prctl(0x59616d61, ctypes.c_ulong(2**64 - 1), 0, 0, 0)\n\
                 print('traceable', flush=True)\n\
                 time.sleep(600)",
            ])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        std::io::BufReader::new(child.stdout.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        assert_eq!(line, "traceable\n");
        Traceable(child)
    }
}

impl Drop for Traceable {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn file_tool(tasks: &TaskMachine, task_id: &str, tool: &str, input: Value) -> Value {
    tasks.engine.control(
        "execute",
        json!({"instance_id": INSTANCE, "payload": {
            "session_id": SESSION, "binding_id": BINDING,
            "tool_use_event_id": format!("call_{task_id}"), "task_id": task_id,
            "tool": tool, "input": input, "sandbox_policy": open_policy(),
        }}),
    );
    tasks.terminal(task_id)["result"].clone()
}

fn ran(tasks: &TaskMachine, task_id: &str, input: Value) -> (i64, String) {
    tasks.execute(task_id, input, open_policy());
    let terminal = tasks.terminal(task_id);
    let result = &terminal["result"]["result"];
    (
        result["exit_code"]
            .as_i64()
            .unwrap_or_else(|| panic!("no exit code in {terminal}")),
        result["stdout"]["text"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
    )
}

fn credential_files(root: &Path) -> Vec<String> {
    [state::paths::CREDENTIALS, state::paths::LEGACY_CREDENTIALS]
        .into_iter()
        .filter(|file| std::fs::symlink_metadata(root.join(file)).is_ok())
        .map(str::to_owned)
        .collect()
}

#[test]
fn memory_only_credentials_run_every_tool_renew_in_memory_and_keep_the_app_server_unreadable() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let directory = tempfile::tempdir().unwrap();
    let mut case = record.case(
        "run --container --credentials-from-stdin --no-local-api on a missing root, with TETRAL_TEST_PTRACER_ANY and TETRAL_INHERITED in its environment and descriptor 40 inherited",
    );
    let tasks = TaskMachine::start_container(
        &mut case,
        directory.path(),
        ContainerRun::new(
            &["--no-local-api"],
            &[
                ("TETRAL_TEST_PTRACER_ANY", "1".to_owned()),
                ("TETRAL_INHERITED", "secret".to_owned()),
            ],
        ),
        &[],
        |_| {},
    );
    let ready = &tasks.engine.received("ready")[0]["body"]["capabilities"]["tool_execution"];
    assert_eq!(
        (&ready["isolation"], &ready["network_modes"]),
        (&json!("container_permissive"), &json!(["direct"])),
        "{ready}"
    );
    let mode = std::fs::metadata(&tasks.root).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o700);
    assert_eq!(credential_files(&tasks.root), [] as [String; 0]);
    assert!(!tasks.root.join(state::paths::CONFIG).exists());
    assert!(!socket_path(&tasks.root).exists());
    case.observe("the ready said container_permissive with only direct; the App Server created the root with mode 0700 and wrote no credential and no config.toml, and its socket does not exist");
    case.pass();

    let mut case = record.case("exec_command, edit and view_image under the open policy");
    assert_eq!(
        ran(&tasks, "task_exec", json!({"cmd": "printf ran"})),
        (0, "ran".to_owned())
    );
    std::fs::write(tasks.project.join("note.txt"), "old text").unwrap();
    let edited = file_tool(
        &tasks,
        "task_edit",
        "edit",
        json!({"path": "note.txt", "old_string": "old", "new_string": "new"}),
    );
    assert_eq!(edited["status"], "success", "{edited}");
    assert_eq!(
        std::fs::read_to_string(tasks.project.join("note.txt")).unwrap(),
        "new text"
    );
    std::fs::write(tasks.project.join("image.png"), PNG).unwrap();
    let viewed = file_tool(
        &tasks,
        "task_view",
        "view_image",
        json!({"path": "image.png"}),
    );
    assert_eq!(
        (&viewed["status"], &viewed["result"]["mime"]),
        (&json!("success"), &json!("image/png")),
        "{}",
        viewed["status"]
    );
    case.observe(
        "the command printed ran, the edit wrote new text and view_image gave an image/png",
    );
    case.pass();

    let mut case = record.case(
        "a tool child reads the memory of the App Server and of a traceable process of the same user",
    );
    std::fs::write(tasks.project.join("peek.py"), PEEK).unwrap();
    let traceable = Traceable::start();
    let peek = |task_id: &str, pid: u32| {
        ran(
            &tasks,
            task_id,
            json!({"cmd": format!("python3 peek.py {pid}")}),
        )
    };
    assert_eq!(
        peek("task_peek_traceable", traceable.0.id()),
        (0, "read\n".to_owned())
    );
    assert_eq!(
        peek("task_peek_app_server", tasks.machine().app_server.pid()),
        (0, "EACCES\n".to_owned()),
        "a tool child read the App Server's memory"
    );
    drop(traceable);
    case.observe("the child read a byte of the traceable process's memory and got EACCES on the App Server's, which allowed any tracer of its user");
    case.pass();

    let mut case = record.case(
        "a command that lists its TETRAL_ variables and descriptors, asking for TETRAL_REQUESTED and PLAIN",
    );
    // A pipeline can expose its own transient pipes. Keep the shell alive
    // while ls reads its descriptors, so ls cannot replace it via exec.
    let (code, listed) = ran(
        &tasks,
        "task_environment",
        json!({
            "cmd": "env | cut -d= -f1 | grep '^TETRAL_' | sort | tr '\\n' ' '; echo \"plain=$PLAIN\"; ls -1 /proc/$$/fd; exit $?",
            "env": {"TETRAL_REQUESTED": "asked", "PLAIN": "kept"},
        }),
    );
    assert_eq!(code, 0, "{listed}");
    let lines: Vec<&str> = listed.lines().collect();
    assert_eq!(lines, ["plain=kept", "0", "1", "2"], "{listed}");
    case.observe(format!(
        "the command saw no TETRAL_ variable, PLAIN as asked, and only descriptors 0, 1 and 2, not {INHERITED_DESCRIPTOR}"
    ));
    case.pass();

    let mut case = record.case("a credential.renew of a pending credential");
    let mut pending = credential(INSTANCE, RENEWED, RENEWED_KEY, "pending");
    pending["expires_at"] = json!("2098-01-01T00:00:00.000Z");
    tasks.engine.control(
        "credential",
        json!({"action": "add", "renew": true, "credential": pending}),
    );
    wait_until("a stream of the renewed credential", || {
        tasks
            .engine
            .requests("events")
            .iter()
            .any(|request| request["query"]["credential_id"] == RENEWED && request["status"] == 200)
    });
    assert_eq!(
        ran(&tasks, "task_after_renewal", json!({"cmd": "printf again"})),
        (0, "again".to_owned())
    );
    assert_eq!(
        credential_files(&tasks.root),
        [] as [String; 0],
        "the renewal wrote the credential to disk"
    );
    case.observe("the App Server streamed with the renewed credential, ran a command after it and still had no credential file");
    case.pass();
}

#[test]
fn a_container_start_without_a_shape_that_keeps_the_credential_from_tools_is_refused() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let directory = tempfile::tempdir().unwrap();
    let engine = one_credential_engine();
    let root = directory.path().join("root");
    let configured = Tetral::new(["configure", "--from-stdin"])
        .home(&root)
        .stdin(serde_json::to_vec(&bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY)).unwrap())
        .run();
    assert_eq!(configured.status.code(), Some(0), "{}", configured.exit());
    let refused = |arguments: &[&str], stdin: Vec<u8>| {
        let mut command_line = vec!["run"];
        command_line.extend_from_slice(arguments);
        let mut child = Tetral::new(command_line)
            .home(&root)
            .env("PATH", SYSTEM_PATH)
            .stdin(stdin)
            .spawn();
        let readies = engine.received("ready").len();
        wait_until("the end or the ready of run", || {
            child.try_wait().unwrap().is_some() || engine.received("ready").len() > readies
        });
        if child.try_wait().unwrap().is_none() {
            child.kill().unwrap();
            let run = finish(child);
            return (run.status.code(), "started and sent its ready".to_owned());
        }
        let run = finish(child);
        match run.status.code() {
            Some(1) => (Some(1), run.error_code()),
            code => (code, String::new()),
        }
    };

    let mut case = record.case("run --container on a root whose credential is on disk");
    assert_eq!(
        refused(&["--container"], Vec::new()),
        (Some(1), "invalid_arguments".to_owned()),
        "a container start with the credential on disk and no tool user"
    );
    case.observe("run --container exited with invalid_arguments");
    case.pass();

    let mut case = record
        .case("run --container --credentials-from-stdin on a root that holds credentials.json");
    assert_eq!(
        refused(
            &["--container", "--credentials-from-stdin"],
            serde_json::to_vec(&bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY)).unwrap(),
        ),
        (Some(1), "invalid_configuration".to_owned())
    );
    case.observe(
        "the memory-only start exited with invalid_configuration while credentials.json existed",
    );
    case.pass();

    let mut case = record.case(
        "--tool-user from a process that is not root, --from-stdin with --credentials-from-stdin, and the container options without --container",
    );
    assert_eq!(
        refused(&["--container", "--tool-user", "65534:65534"], Vec::new()),
        (Some(1), "invalid_arguments".to_owned())
    );
    assert_eq!(
        refused(
            &["--container", "--from-stdin", "--credentials-from-stdin"],
            serde_json::to_vec(&bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY)).unwrap(),
        ),
        (Some(1), "invalid_arguments".to_owned())
    );
    for option in [
        &["--credentials-from-stdin"][..],
        &["--no-local-api"],
        &["--tool-user", "65534:65534"],
    ] {
        assert_eq!(
            refused(option, Vec::new()),
            (Some(1), "invalid_arguments".to_owned()),
            "{option:?}"
        );
    }
    case.observe("each exited with invalid_arguments");
    case.pass();
}

#[test]
fn every_policy_that_restricts_anything_is_refused_in_container_mode() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let directory = tempfile::tempdir().unwrap();
    let mut case = record.case("a container-mode App Server with memory-only credentials");
    let tasks = TaskMachine::start_container(
        &mut case,
        directory.path(),
        ContainerRun::new(&[], &[]),
        &[],
        |_| {},
    );
    case.pass();

    let mut case = record.case(
        "exec_command under / read, a deny rule, a read rule, the disabled network, no rule for /, and the open policy",
    );
    let open_with = |rule: Value| {
        json!({
            "schema_version": 1,
            "filesystem": {"rules": [{"path": "/", "access": "read_write"}, rule]},
            "network": {"mode": "direct"},
        })
    };
    let mut disabled = open_policy();
    disabled["network"]["mode"] = json!("disabled");
    let narrow = [
        ("task_read_root", policy(&tasks.project, "direct")),
        (
            "task_deny",
            open_with(json!({"path": "/etc", "access": "deny"})),
        ),
        (
            "task_read",
            open_with(json!({"path": tasks.project, "access": "read"})),
        ),
        ("task_disabled", disabled),
        (
            "task_no_root",
            json!({
                "schema_version": 1,
                "filesystem": {"rules": [{"path": tasks.project, "access": "read_write"}]},
                "network": {"mode": "direct"},
            }),
        ),
    ];
    for (task, narrow) in &narrow {
        tasks.execute(task, json!({"cmd": "touch ran"}), narrow.clone());
        wait_until(&format!("the first report of {task}"), || {
            !tasks.reports(task).is_empty()
        });
        let first = tasks.reports(task).remove(0);
        assert_eq!(
            (&first["phase"], &first["error"]["code"]),
            (&json!("rejected"), &json!("unsupported_policy")),
            "{task} was not refused: {first}"
        );
    }
    assert!(!tasks.project.join("ran").exists());
    assert_eq!(ran(&tasks, "task_open", json!({"cmd": "touch ran"})).0, 0);
    assert!(tasks.project.join("ran").exists());
    case.observe("each narrow policy was rejected with unsupported_policy and its command never ran; under the open policy it ran");
    case.pass();
}

#[test]
fn without_bwrap_only_the_container_switch_runs_a_command() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let directory = tempfile::tempdir().unwrap();
    let mut case = record.case("an App Server without the switch, on a PATH without bwrap");
    let plain = directory.path().join("plain");
    std::fs::create_dir(&plain).unwrap();
    let tasks = TaskMachine::start_without_isolation(&mut case, &plain);
    tasks.execute(
        "task_sandboxed",
        json!({"cmd": "true"}),
        policy(&tasks.project, "direct"),
    );
    assert_eq!(
        tasks.report("task_sandboxed", "rejected")["error"]["code"],
        "sandbox_unavailable"
    );
    drop(tasks);
    case.observe("its task was rejected with sandbox_unavailable");
    case.pass();

    let mut case = record.case("an App Server with --container, on a PATH without bwrap");
    let unusable = directory.path().join("unusable");
    std::fs::create_dir(&unusable).unwrap();
    let tasks = TaskMachine::start_container(
        &mut case,
        &directory.path().join("container"),
        ContainerRun::new(&[], &[("PATH", unusable.display().to_string())]),
        &[],
        |_| {},
    );
    assert_eq!(
        ran(&tasks, "task_container", json!({"cmd": "printf ran"})),
        (0, "ran".to_owned())
    );
    case.observe("its command ran and printed ran");
    case.pass();
}

fn alive(pid: u32) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| {
        stat.rsplit_once(')')
            .is_some_and(|(_, fields)| !fields.trim_start().starts_with('Z'))
    })
}

fn group_pids(tasks: &TaskMachine, task: &str) -> [u32; 2] {
    let read = |name: &str| -> Option<u32> {
        std::fs::read_to_string(tasks.project.join(format!("{task}.{name}")))
            .ok()?
            .trim()
            .parse()
            .ok()
    };
    let mut pids = [0, 0];
    wait_until("the pids of the child and the grandchild", || {
        match (read("child"), read("grandchild")) {
            (Some(child), Some(grandchild)) => {
                pids = [child, grandchild];
                true
            }
            _ => false,
        }
    });
    pids
}

fn group_command(task: &str) -> String {
    format!("sh -c 'sleep 600 & echo $! > {task}.grandchild; wait' & echo $! > {task}.child; wait")
}

#[test]
fn a_tasks_children_and_grandchildren_end_at_cancel_timeout_and_the_next_start_after_a_crash() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let directory = tempfile::tempdir().unwrap();
    let mut case = record.case("a container-mode App Server with memory-only credentials");
    let mut tasks = TaskMachine::start_container(
        &mut case,
        directory.path(),
        ContainerRun::new(&[], &[]),
        &[],
        |_| {},
    );
    case.pass();
    let detached = |tasks: &TaskMachine, task: &str| {
        let checked = tasks.machine().seams.count(WAIT_CHECKED);
        tasks.execute(
            task,
            json!({"cmd": group_command(task), "wait_ms": 250, "on_wait_expiry": "detach"}),
            open_policy(),
        );
        tasks.wait_for_start(checked);
        tasks.machine().seams.advance(millis(250));
        tasks.report(task, "running");
        group_pids(tasks, task)
    };

    let mut case =
        record.case("a command with a child and a grandchild in its group, then a cancel");
    let pids = detached(&tasks, "task_cancel");
    assert!(pids.iter().all(|pid| alive(*pid)));
    let cancel = tasks.cancel("task_cancel", json!({}));
    assert_eq!(tasks.reply(&cancel)["result"]["result"]["cancelled"], true);
    tasks.terminal("task_cancel");
    wait_until("the cancelled task's group gone", || {
        pids.iter().all(|pid| !alive(*pid))
    });
    case.observe("after the cancel's terminal report neither the child nor the grandchild ran");
    case.pass();

    let mut case = record.case("the same command with a wait of 1 second that kills at its end");
    let checked = tasks.machine().seams.count(WAIT_CHECKED);
    tasks.execute(
        "task_timeout",
        json!({"cmd": group_command("task_timeout"), "wait_ms": 1_000, "on_wait_expiry": "kill"}),
        open_policy(),
    );
    tasks.wait_for_start(checked);
    let pids = group_pids(&tasks, "task_timeout");
    tasks.machine().seams.advance(millis(1_000));
    tasks.terminal("task_timeout");
    wait_until("the timed-out task's group gone", || {
        pids.iter().all(|pid| !alive(*pid))
    });
    case.observe("after the wait's end neither the child nor the grandchild ran");
    case.pass();

    let mut case = record
        .case("the same command detached, the App Server killed with SIGKILL, then the next start");
    let pids = detached(&tasks, "task_crash");
    let records = tasks.root.join("execution");
    let written: Value = serde_json::from_slice(
        &std::fs::read(
            std::fs::read_dir(&records)
                .unwrap()
                .next()
                .unwrap()
                .unwrap()
                .path(),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        written["group_user"],
        json!(rustix::process::geteuid().as_raw()),
        "{written}"
    );
    tasks.kill_and_restart(|_| {
        assert!(
            pids.iter().all(|pid| alive(*pid)),
            "the group ended with the App Server"
        );
    });
    wait_until("the crashed task's group gone", || {
        pids.iter().all(|pid| !alive(*pid))
    });
    wait_until("the record confirmed", || {
        let confirmed = std::fs::read_dir(&records).unwrap().next().is_none();
        if !confirmed {
            tasks.machine().seams.advance(millis(100));
        }
        confirmed
    });
    case.observe(format!(
        "the record named the group's user; the child and grandchild outlived the killed App Server and the next start ended them and removed the record: {written}"
    ));
    case.pass();
}

#[test]
fn a_usable_mount_is_read_and_written_through_tetral_drives_and_a_write_is_reported_as_its_tasks() {
    let record = tetral_tests::record!();
    let mut case =
        record.case("a container-mode App Server with a read_write drive holding seed.txt");
    let machine = DriveMachine::start_container(
        &mut case,
        ContainerRun::new(&[], &[]),
        &[(DRIVE, READ_WRITE)],
        |engine| {
            commit(engine, DRIVE, &[write("seed.txt", "seeded")]);
        },
    );
    case.pass();

    let mut case = record.case("a command that reads seed.txt through TETRAL_DRIVES");
    let terminal = machine.run("task_read", &format!("cat {}", in_drive(DRIVE, "seed.txt")));
    assert_eq!(outcome(&terminal).1, "seeded", "{terminal}");
    case.observe("the command printed seeded");
    case.pass();

    let mut case = record
        .case("a command that writes n.txt while uploads fail, then a commit of another n.txt");
    answer_fault(
        &machine.engine,
        json!({
            "endpoint": "upload_content", "action": "error",
            "code": "unavailable", "status": 503, "count": 10_000,
        }),
    );
    let uploads = || drives::requests(&machine.engine, "upload_content", DRIVE).len();
    machine.execute(
        "task_write",
        json!({"cmd": format!("printf mine > {}", in_drive(DRIVE, "n.txt")), "wait_ms": 50_000}),
        open_policy(),
    );
    wait_until("the first refused upload", || uploads() > 0);
    for _ in 0..30 {
        machine.step(Duration::from_secs(1));
    }
    let terminal = machine.terminal("task_write");
    let listed = outcome(&terminal).2["not_synced"].clone();
    assert_eq!(listed[0]["reason"], "uploading", "{terminal}");
    answer_fault(&machine.engine, json!({"action": "clear"}));
    commit(&machine.engine, DRIVE, &[write("n.txt", "theirs")]);
    let reports = || machine.engine.received("drive-sync");
    machine.advance_until(
        "the report of the rejection",
        Duration::from_secs(5),
        Duration::from_secs(120),
        || !reports().is_empty(),
    );
    let report = reports()[0]["body"].clone();
    assert_eq!(
        (&report["task_id"], &report["binding_id"]),
        (&json!("task_write"), &json!(BINDING)),
        "{report}"
    );
    case.observe(format!(
        "the terminal report listed n.txt uploading, and the rejection was reported for task_write on {BINDING}: {report}"
    ));
    case.pass();
}

#[test]
fn without_a_usable_fuse_the_app_server_offers_no_mount_and_no_tetral_drives() {
    let record = tetral_tests::record!();
    let directory = tempfile::tempdir().unwrap();
    let programs = directory.path().join("no-fuse");
    std::fs::create_dir(&programs).unwrap();
    let fusermount3 = programs.join("fusermount3");
    std::fs::write(
        &fusermount3,
        "#!/bin/sh\necho \"fusermount3: fuse device not found, try 'modprobe fuse' first\" >&2\nexit 1\n",
    )
    .unwrap();
    std::fs::set_permissions(&fusermount3, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut case = record.case(
        "a container-mode App Server whose fusermount3 finds no FUSE device, with a Session of one drive",
    );
    let machine = DriveMachine::start_container(
        &mut case,
        ContainerRun::new(
            &[],
            &[("PATH", format!("{}:{SYSTEM_PATH}", programs.display()))],
        ),
        &[(DRIVE, READ_WRITE)],
        |_| {},
    );
    let ready = &machine.engine.received("ready")[0]["body"]["capabilities"];
    assert_eq!(ready["drives"]["mount"], false, "{ready}");
    let terminal = machine.run("task_drives", "printf '%s' \"${TETRAL_DRIVES-unset}\"");
    assert_eq!(outcome(&terminal).1, "unset", "{terminal}");
    case.observe("the ready offered no mount and the command saw no TETRAL_DRIVES");
    case.pass();
}
