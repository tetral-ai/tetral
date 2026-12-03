use serde_json::{Value, json};
use tetral_runtime_core::machine_table::{MachineRow, parse_machine_table};
use tetral_runtime_core::tools::sandbox::{Escalation, SandboxPolicy};

const ROWS: &str = include_str!("../../../assets/sandbox-policies.json");

fn machine(kind: &str, working_directory: &str, networking: Option<&str>) -> MachineRow {
    let mut row = json!({
        "computerId": "comp_1",
        "kind": kind,
        "workingDirectory": working_directory,
        "driveExclude": [],
    });
    if let Some(networking) = networking {
        row["networking"] = json!({"type": networking});
    }
    match parse_machine_table(&json!([row]).to_string()) {
        Ok(mut rows) => rows.remove(0),
        Err(failure) => panic!("the machine table parses: {failure:?}"),
    }
}

fn sent(policy: &SandboxPolicy) -> Option<Value> {
    policy.json().map(|text| match serde_json::from_str(&text) {
        Ok(policy) => policy,
        Err(failure) => panic!("a sandbox policy is JSON: {failure}"),
    })
}

#[test]
fn each_sandbox_policy_is_sent_as_its_row_of_the_shared_file_and_a_task_bound_call_sends_none() {
    let within = Escalation::Within;
    let laptop = "/home/dev/project";
    let policies = [
        (
            "cloud",
            SandboxPolicy::of(&machine("cloud", "/workspace", None), within),
        ),
        (
            "user_baseline",
            SandboxPolicy::of(&machine("user", laptop, Some("blocked")), within),
        ),
        (
            "user_baseline_with_network",
            SandboxPolicy::of(&machine("user", laptop, Some("unrestricted")), within),
        ),
        (
            "user_baseline_at_the_root",
            SandboxPolicy::of(&machine("user", "/", Some("blocked")), within),
        ),
        (
            "user_escalated",
            SandboxPolicy::of(
                &machine("user", laptop, Some("blocked")),
                Escalation::Approved,
            ),
        ),
        ("reviewer_read_only", SandboxPolicy::ReviewerReadOnly),
    ];
    let rows: Vec<Value> = serde_json::from_str(ROWS).expect("the shared file is JSON");
    let listed: Vec<(String, Option<Value>)> = rows
        .iter()
        .map(|row| {
            (
                row["row"].as_str().unwrap_or_default().to_owned(),
                Some(row["policy"].clone()),
            )
        })
        .collect();
    let made: Vec<(String, Option<Value>)> = policies
        .iter()
        .map(|(row, policy)| ((*row).to_owned(), sent(policy)))
        .collect();

    assert_eq!(made, listed);
    assert_eq!(
        SandboxPolicy::of(&machine("cloud", "/workspace", None), Escalation::Approved),
        SandboxPolicy::Cloud
    );
    assert_eq!(sent(&SandboxPolicy::OfItsTask), None);
}
