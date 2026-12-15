"""Select products from the full Git diff and verify this run's results."""

import fnmatch
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


WORKFLOW = ".github/workflows/pull-request-verification.yml"
SHARED = {
    WORKFLOW,
    "scripts/ci-gate.py",
    "scripts/install-cargo-nextest.sh",
}
CLI_ONLY = {
    "scripts/verify-cli.py",
    "scripts/install-bubblewrap.sh",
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
    engine = cli = False
    for path in paths:
        if path.startswith("protocol/") or path in SHARED:
            return True, True
        if (path.startswith("cli/") or path in CLI_ONLY
                or fnmatch.fnmatchcase(path, ".github/workflows/cli-*.yml")):
            cli = True
        else:
            engine = True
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
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{repo}/{path}"], timeout=20))


def verified_run(event, products):
    """A squash can change the commit ID while preserving the entire tested tree."""
    if event.get("ref") != "refs/heads/main" or event["after"] != os.environ["GITHUB_SHA"]:
        return None
    try:
        pulls = api(f'commits/{event["after"]}/pulls')
        pr = next((p for p in pulls if p["merged_at"] and p["base"]["ref"] == "main"
                   and p["merge_commit_sha"] == event["after"]), None)
        if not pr:
            return None
        head = pr["head"]["sha"]
        runs = api(f"actions/workflows/{Path(WORKFLOW).name}/runs?event=pull_request&head_sha={head}&per_page=1")
        run = runs["workflow_runs"][0]
        if run["conclusion"] != "success" or run["path"] != WORKFLOW:
            return None
        run_id, attempt = str(run["id"]), str(run["run_attempt"])
        with tempfile.TemporaryDirectory() as directory:
            subprocess.run([
                "gh", "run", "download", run_id, "--repo", os.environ["GITHUB_REPOSITORY"],
                "--name", f"pr-merge-gate-{run_id}-{attempt}", "--dir", directory,
            ], check=True, timeout=30, stdout=subprocess.DEVNULL)
            verdict = json.loads((Path(directory) / "merge-gate.json").read_text())
        tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
        if (verdict["status"] == "success" and verdict["run"] == run_id
                and verdict["attempt"] == attempt and verdict["pr"] == pr["number"]
                and verdict["base"] == event["before"] and verdict["tree"] == tree
                and all(verdict["products"][k] == v for k, v in products.items())):
            return run_id
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, IndexError, TypeError) as error:
        print(f"Cannot verify the PR result, running the selected suites ({error})", file=sys.stderr)
    return None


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
    reused = selected.get("verified_run")
    if reused:
        require("pull_request" not in event and event.get("ref") == "refs/heads/main"
                and reused.isdigit(), "Only main can reuse a PR result")
    for product in ("engine", "cli"):
        require(selected[product] in ("true", "false"), f"Invalid selection for {product}")
        expected = "success" if selected[product] == "true" and not reused else "skipped"
        result = needs[product]["result"]
        require(result == expected, f"{product} was {result}, expected {expected}")
    if reused:
        print(f"Identical tree and base verified by PR run {reused}")
        return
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
        products = {"engine": str(engine).lower(), "cli": str(cli).lower()}
        for name, value in products.items():
            print(f"{name}={value}")
        if "pull_request" not in payload:
            print(f"verified_run={verified_run(payload, products) or ''}")
    elif sys.argv[1:] == ["check"]:
        check(payload)
    else:
        raise SystemExit("Usage: ci-gate.py select|check")
