"""Select products from the full Git diff and verify this run's results."""

import fnmatch
import json
import os
from pathlib import Path
import subprocess
import sys


WORKFLOW = ".github/workflows/pull-request-verification.yml"
SHARED = {
    WORKFLOW,
    "scripts/ci-gate.py",
    "scripts/verify-cli.py",
    "scripts/install-bubblewrap.sh",
    "scripts/install-cargo-nextest.sh",
    "scripts/cli-build-cache.sh",
}
ACTIONS_APP = 15368


def select(event):
    if "pull_request" in event:
        pr = event["pull_request"]
        revisions = f'{pr["base"]["sha"]}...{pr["head"]["sha"]}'
    else:
        revisions = f'{event["before"]}..{event["after"]}'
    # See both sides of moves and all paths even on PRs too large for path filters.
    diff = subprocess.run(
        ["git", "diff", "--name-only", "--no-renames", "-z", revisions, "--"],
        stdout=subprocess.PIPE,
    )
    paths = os.fsdecode(diff.stdout).split("\0")[:-1]
    if diff.returncode or not paths:
        print("Unknown or empty diff, running both products", file=sys.stderr)
        return True, True
    engine = any(not p.startswith("cli/") for p in paths)
    cli = any(
        p.startswith(("cli/", "protocol/", ".github/actions/cli-build-cache/"))
        or p in SHARED
        or fnmatch.fnmatchcase(p, ".github/workflows/cli-*.yml")
        for p in paths
    )
    return engine, cli


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def check_cli(revision):
    root = Path(os.environ["RUNNER_TEMP"]) / "cli-reports"
    for runner, profiles in (
        ("ubuntu-24.04", ("functional", "release", "task-capacity", "reference")),
        ("macos-26", ("functional", "full-ledger", "release")),
    ):
        for profile in profiles:
            suffix = f"all/{profile}" if runner == "macos-26" else profile
            path = root / f"cli-evidence-{runner}-{suffix}" / "verification.json"
            report = json.loads(path.read_text())
            tests = "tests" if profile == "reference" else "selected_tests"
            require(
                report["profile"] == profile and report["success"] is True
                and report["revision"] == revision and report[tests],
                f"Missing, failed or stale CLI evidence for {runner} {profile}",
            )


def api(path):
    repo = os.environ["GITHUB_REPOSITORY"]
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{repo}/{path}"]))


def check_pull_request(event):
    # GitHub attaches checks to the PR head, while the jobs test the merge commit.
    head = event["pull_request"]["head"]["sha"]
    base = event["pull_request"]["base"]["sha"]
    run_id = int(os.environ["GITHUB_RUN_ID"])
    attempt = int(os.environ["GITHUB_RUN_ATTEMPT"])
    run = api(f"actions/runs/{run_id}/attempts/{attempt}")
    require(
        run["id"] == run_id and run["run_attempt"] == attempt
        and run["path"] == WORKFLOW and run["name"] == os.environ["GITHUB_WORKFLOW"]
        and run["head_sha"] == head,
        "Unexpected workflow run or revision",
    )
    suite = f'check-suites/{run["check_suite_id"]}'
    carrier = api(suite)
    checks = api(f"{suite}/check-runs?per_page=100")["check_runs"]
    gates = [check for check in checks if check["name"] == "Merge Gate"]
    require(
        carrier["head_sha"] == head and carrier["app"]["id"] == ACTIONS_APP
        and len(gates) == 1 and gates[0]["head_sha"] == head
        and gates[0]["app"]["id"] == ACTIONS_APP
        and gates[0]["status"] in ("in_progress", "completed"),
        "Expected one GitHub Actions Merge Gate on this PR head",
    )
    live = api(f'pulls/{event["number"]}')
    require(live["head"]["sha"] == head and live["base"]["sha"] == base,
            "The PR head or base changed during this run")


def check(event):
    needs = json.loads(os.environ["NEEDS"])
    require(set(needs) == {"changes", "engine", "cli"} and needs["changes"]["result"] == "success",
            "Missing or failed product selection")
    selected = needs["changes"]["outputs"]
    require("true" in (selected["engine"], selected["cli"]), "No product selected")
    for product in ("engine", "cli"):
        require(selected[product] in ("true", "false"), f"Invalid selection for {product}")
        expected = "success" if selected[product] == "true" else "skipped"
        result = needs[product]["result"]
        require(result == expected, f"{product} was {result}, expected {expected}")
    revision = os.environ["GITHUB_SHA"]
    if selected["engine"] == "true":
        require(needs["engine"]["outputs"]["revision"] == revision, "Missing or stale Engine result")
    if selected["cli"] == "true":
        check_cli(revision)
    if "pull_request" in event:
        check_pull_request(event)
    print(f"Verified {revision} with {selected}")


if __name__ == "__main__":
    payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    if sys.argv[1:] == ["select"]:
        engine, cli = select(payload)
        print(f"engine={str(engine).lower()}\ncli={str(cli).lower()}")
    elif sys.argv[1:] == ["check"]:
        check(payload)
    else:
        raise SystemExit("Usage: ci-gate.py select|check")
