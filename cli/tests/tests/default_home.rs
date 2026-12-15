use std::fs;

use serde_json::json;
use tetral_tests::app_server::{AppServer, wait_until};
use tetral_tests::machine::{CREDENTIAL, INSTANCE, KEY, bootstrap, one_credential_engine};
use tetral_tests::run::Tetral;
use tetral_tests::socket_directory;

#[test]
fn a_first_run_without_tetral_home_keeps_its_state_in_dot_tetral_of_home_and_connects() {
    let _socket_dir = socket_directory::isolated();
    let record = tetral_tests::record!();
    let mut case = record.case(
        "an empty HOME and no TETRAL_HOME: tetral configure --from-stdin with a bootstrap, tetral run, tetral status and tetral stop",
    );
    let engine = one_credential_engine();
    let directory = tempfile::tempdir().unwrap();
    let home = directory.path().join("home");
    fs::create_dir(&home).unwrap();
    let root = home.join(".tetral");
    let configure = Tetral::new(["configure", "--from-stdin"])
        .env("HOME", &home)
        .stdin(serde_json::to_vec(&bootstrap(&engine.url, INSTANCE, CREDENTIAL, KEY)).unwrap())
        .run();
    case.command(
        "HOME=<empty> tetral configure --from-stdin < bootstrap",
        &configure.exit(),
    );
    assert_eq!(configure.object(), json!({}), "{}", configure.exit());
    let app_server = AppServer::start(Tetral::new(["run"]).env("HOME", &home), &root);
    case.command("HOME=<home> tetral run", "running");
    wait_until("the App Server online", || {
        app_server.status()["connection_state"] == "online"
    });
    let mut entries: Vec<String> = fs::read_dir(&home)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    entries.sort();
    assert_eq!(entries, [".tetral"]);
    assert!(root.join("config.toml").is_file());
    assert!(root.join(state::paths::CREDENTIALS).is_file());
    case.observe("HOME holds only .tetral, which holds config.toml and the credentials, and the App Server is online");

    let status = Tetral::new(["status"]).env("HOME", &home).run();
    case.command("HOME=<home> tetral status", &status.exit());
    assert_eq!(status.status.code(), Some(0), "{}", status.exit());
    assert_eq!(status.object()["connection_state"], "online");
    assert_eq!(status.object()["instance_id"], INSTANCE);
    let stop = Tetral::new(["stop"]).env("HOME", &home).run();
    case.command("HOME=<home> tetral stop", &stop.exit());
    assert_eq!(stop.object(), json!({}));
    let (stopped, _) = app_server.exited();
    assert!(stopped.status.success(), "{}", stopped.exit());
    case.observe("tetral status without TETRAL_HOME read the same App Server online, and tetral stop ended it");
    case.pass();
}
