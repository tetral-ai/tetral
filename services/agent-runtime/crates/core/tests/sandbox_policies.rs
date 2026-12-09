use serde_json::{Value, json};
use tetral_runtime_core::machine_table::{MachineRow, parse_machine_table};
use tetral_runtime_core::tools::sandbox::{Escalation, SandboxPolicy};

const ROWS: &str = include_str!("../../../assets/sandbox-policies.json");

fn machine(
    kind: &str,
    isolation: &str,
    working_directory: &str,
    networking: Option<&str>,
) -> MachineRow {
    let mut row = json!({
        "computerId": "comp_1",
        "kind": kind,
        "isolation": isolation,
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
            "open",
            SandboxPolicy::of(
                &machine("ephemeral", "permissive", "/workspace", Some("blocked")),
                within,
            ),
        ),
        (
            "baseline",
            SandboxPolicy::of(
                &machine("persistent", "sandboxed", laptop, Some("blocked")),
                within,
            ),
        ),
        (
            "baseline_with_network",
            SandboxPolicy::of(
                &machine("persistent", "sandboxed", laptop, Some("unrestricted")),
                within,
            ),
        ),
        (
            "baseline_at_the_root",
            SandboxPolicy::of(
                &machine("persistent", "sandboxed", "/", Some("blocked")),
                within,
            ),
        ),
        (
            "escalated",
            SandboxPolicy::of(
                &machine("persistent", "sandboxed", laptop, Some("blocked")),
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
    for unsandboxed in [
        machine("ephemeral", "permissive", "/workspace", Some("blocked")),
        machine(
            "ephemeral",
            "permissive",
            "/workspace",
            Some("unrestricted"),
        ),
        machine("persistent", "permissive", "/srv/app", None),
    ] {
        for escalation in [within, Escalation::Approved] {
            assert_eq!(
                SandboxPolicy::of(&unsandboxed, escalation),
                SandboxPolicy::Open
            );
        }
    }
    assert_eq!(sent(&SandboxPolicy::OfItsTask), None);
}
