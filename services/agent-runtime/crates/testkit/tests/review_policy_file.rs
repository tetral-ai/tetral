use std::path::PathBuf;
use std::time::Duration;

use serde_json::{Value, json};
use tetral_runtime_core::ports::ReviewPolicyPort;
use tetral_runtime_core::ports::policy_port::ReviewPolicy;
use tetral_runtime_kernel::Scope;
use tetral_runtime_ports::policy_file::PolicyFile;
use tetral_runtime_testkit::runtime_harness::{
    FLUSH_BUDGET, Recorded, recorded_telemetry_keeping_repeats, shaped,
};
use tetral_runtime_testkit::{TestClock, run};

struct Folder(PathBuf);

impl Drop for Folder {
    fn drop(&mut self) {
        drop(std::fs::remove_dir_all(&self.0));
    }
}

fn folder(case: &str) -> Folder {
    let folder = std::env::temp_dir().join(format!(
        "tetral-review-policy-{case}-{}",
        std::process::id()
    ));
    drop(std::fs::remove_dir_all(&folder));
    std::fs::create_dir_all(&folder).expect("the test creates its folder");
    Folder(folder)
}

fn fallbacks(recorded: &Recorded) -> Vec<Value> {
    recorded.telemetry.flush_records(FLUSH_BUDGET);
    recorded
        .lines
        .records()
        .into_iter()
        .filter(|record| record["msg"] == "reviewer.prompt_file_fallback")
        .map(|record| json!({ "level": record["level"], "record": shaped(record) }))
        .collect()
}

fn fallback(code: &str, cause: &str) -> Value {
    json!({
        "level": "WARN",
        "record": {
            "component": "agent-runtime",
            "error.class": "reviewer_prompt_file_fallback",
            "error.code": code,
            "error.message": cause,
            "error.message_safe": "the built-in review policy stands in for the operator's file",
            "event": "reviewer.prompt_file_fallback",
            "message": "the built-in review policy stands in for the operator's file",
            "operation": "reviewer",
        },
    })
}

async fn read(policy: &PolicyFile, scope: &Scope) -> ReviewPolicy {
    policy
        .read(&scope.signal())
        .await
        .expect("the keeper of the policy file answers while its scope runs")
}

#[test]
fn a_policy_file_of_65536_bytes_is_the_review_policy_and_one_of_a_byte_more_gives_the_built_in_text_and_a_warning()
 {
    let recorded = recorded_telemetry_keeping_repeats();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let folder = folder("bound");
        let path = folder.0.join("policy.md");
        let scope = Scope::root();
        let policy = PolicyFile::kept_in(&scope.spawner(), Some(path.clone()));
        let largest = "p".repeat(65_536);
        std::fs::write(&path, &largest).expect("the test writes the policy file");
        let at_the_bound = read(&policy, &scope).await;
        let warned_at_the_bound = fallbacks(&recorded);
        std::fs::write(&path, "p".repeat(65_537)).expect("the test writes the policy file");
        let over_the_bound = read(&policy, &scope).await;
        assert_eq!(
            (
                at_the_bound,
                warned_at_the_bound,
                over_the_bound,
                fallbacks(&recorded)
            ),
            (
                ReviewPolicy::OfTheOperator(largest.into()),
                vec![],
                ReviewPolicy::BuiltIn,
                vec![fallback(
                    "too_large",
                    "the review policy file is larger than 65536 bytes"
                )],
            )
        );
        scope.close().await;
    });
}

#[test]
fn each_review_reads_the_policy_file_as_it_stands_then_and_keeps_its_text_unchanged() {
    let recorded = recorded_telemetry_keeping_repeats();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let folder = folder("swap");
        let path = folder.0.join("policy.md");
        let scope = Scope::root();
        let policy = PolicyFile::kept_in(&scope.spawner(), Some(path.clone()));
        std::fs::write(&path, "  Allow nothing.\n\n").expect("the test writes the policy file");
        let first = read(&policy, &scope).await;
        std::fs::write(&path, "Allow reads.").expect("the test writes the policy file");
        let second = read(&policy, &scope).await;
        assert_eq!(
            (first, second, fallbacks(&recorded)),
            (
                ReviewPolicy::OfTheOperator("  Allow nothing.\n\n".into()),
                ReviewPolicy::OfTheOperator("Allow reads.".into()),
                vec![],
            )
        );
        scope.close().await;
    });
}

#[test]
fn every_unusable_policy_file_gives_the_built_in_text_and_at_most_one_warning_is_written_in_a_minute()
 {
    let recorded = recorded_telemetry_keeping_repeats();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let folder = folder("unusable");
        let path = folder.0.join("policy.md");
        let scope = Scope::root();
        let policy = PolicyFile::kept_in(&scope.spawner(), Some(path.clone()));
        let missing = read(&policy, &scope).await;
        std::fs::write(&path, " \n\t\n").expect("the test writes the policy file");
        let of_white_space = read(&policy, &scope).await;
        std::fs::write(&path, [b'a', 0xff, b'b']).expect("the test writes the policy file");
        let not_text = read(&policy, &scope).await;
        let in_the_first_minute = fallbacks(&recorded);
        tokio::time::advance(Duration::from_millis(59_999)).await;
        let before_the_minute_ends = read(&policy, &scope).await;
        let still_in_the_first_minute = fallbacks(&recorded).len();
        tokio::time::advance(Duration::from_millis(1)).await;
        std::fs::remove_file(&path).expect("the test removes the policy file");
        std::fs::create_dir(&path).expect("the test puts a folder where the policy file was");
        let a_folder = read(&policy, &scope).await;
        std::fs::remove_dir(&path).expect("the test removes the folder");
        std::fs::write(&path, "").expect("the test writes the policy file");
        let empty = read(&policy, &scope).await;
        assert_eq!(
            (
                [
                    missing,
                    of_white_space,
                    not_text,
                    before_the_minute_ends,
                    a_folder,
                    empty
                ],
                in_the_first_minute,
                still_in_the_first_minute,
                fallbacks(&recorded),
            ),
            (
                [
                    ReviewPolicy::BuiltIn,
                    ReviewPolicy::BuiltIn,
                    ReviewPolicy::BuiltIn,
                    ReviewPolicy::BuiltIn,
                    ReviewPolicy::BuiltIn,
                    ReviewPolicy::BuiltIn
                ],
                vec![fallback("missing", "the review policy file is missing")],
                1,
                vec![
                    fallback("missing", "the review policy file is missing"),
                    fallback("unreadable", "the review policy file is not readable"),
                ],
            )
        );
        scope.close().await;
    });
}

#[test]
fn a_runtime_that_names_no_policy_file_reviews_under_the_built_in_text_and_warns_of_nothing() {
    let recorded = recorded_telemetry_keeping_repeats();
    let _installed = recorded.telemetry.install_scoped();
    run(TestClock::Paused, async {
        let scope = Scope::root();
        let policy = PolicyFile::kept_in(&scope.spawner(), None);
        assert_eq!(
            (
                read(&policy, &scope).await,
                scope.running_tasks(),
                fallbacks(&recorded)
            ),
            (ReviewPolicy::BuiltIn, 0, vec![])
        );
        scope.close().await;
    });
}
