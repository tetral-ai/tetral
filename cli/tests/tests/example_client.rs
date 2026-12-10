use std::process::Command;

use tetral_tests::workspace_dir;

#[test]
fn the_example_client_of_the_integration_guide_parses_as_a_posix_shell_script() {
    let mut case = tetral_tests::record!()
        .case("the example client of the integration guide parses as a POSIX shell script");
    let script = workspace_dir().join("examples/app-integration.sh");
    let checked = Command::new("sh")
        .arg("-n")
        .arg(&script)
        .output()
        .expect("sh starts");
    case.command(
        "sh -n examples/app-integration.sh",
        &checked.status.to_string(),
    );
    assert!(
        checked.status.success(),
        "sh -n {}: {}: {}",
        script.display(),
        checked.status,
        String::from_utf8_lossy(&checked.stderr)
    );
    case.pass();
}
