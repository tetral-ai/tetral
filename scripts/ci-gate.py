"""Select products, carry forward identical PR checks and verify their evidence."""

from collections import defaultdict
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
ENGINE = ".github/workflows/engine-pr.yml"
CLI = ".github/workflows/cli-pr.yml"
GATE = {WORKFLOW, "scripts/ci-gate.py"}
RELEASE_ONLY = {
    ".github/workflows/cli-release.yml", ".github/workflows/cli-macos-cache.yml",
    ".github/workflows/release.yml", "cli/ci/archive-dependencies/action.yml",
}


def cli_path(path):
    return (path.startswith("cli/") or path in CLI_ONLY
            or fnmatch.fnmatchcase(path, ".github/workflows/cli-*.yml"))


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
        if cli_path(path):
            cli = True
        else:
            engine = True
    return engine, cli


def require(condition, message):
    if not condition:
        raise SystemExit(message)


CLI_PROFILES = {
    "ubuntu-24.04": ("functional", "release", "task-capacity", "reference"),
    "macos-26": ("functional", "full-ledger", "release"),
}
ALL_PROFILES = {f"{os}/{profile}" for os, profiles in CLI_PROFILES.items() for profile in profiles}


def cli_matrix(done):
    runners = []
    for runner, profiles in CLI_PROFILES.items():
        pending = [p for p in profiles if f"{runner}/{p}" not in done]
        if runner == "macos-26":
            if pending:
                runners.append({"os": runner, "profile": "all", "pending": pending})
        else:
            runners.extend({"os": runner, "profile": p} for p in pending)
    return runners


def cli_reports(revision, root, runners=()):
    passed = set()
    # download-artifact extracts a single match directly into the output
    # directory. gh run download --pattern preserves artifact directories.
    single = runners[0] if len(runners) == 1 else None
    for runner, profiles in CLI_PROFILES.items():
        for profile in profiles:
            mac = runner == "macos-26"
            job = "all" if mac else profile
            directory = root / f"cli-evidence-{runner}-{job}"
            if single and (single["os"], single["profile"]) == (runner, job) and not directory.exists():
                directory = root
            path = (directory / profile if mac else directory) / "verification.json"
            try:
                report = json.loads(path.read_text())
                tests = "tests" if profile == "reference" else "selected_tests"
                if (report["profile"] == profile and report["success"] is True
                        and report["architecture"] == ("arm64" if mac else "x86_64")
                        and str(report["platform"]).startswith("macOS-" if mac else "Linux-")
                        and report["revision"] == revision and report[tests]):
                    passed.add(f"{runner}/{profile}")
            except (OSError, ValueError, TypeError, KeyError):
                continue
    return passed


def api(path):
    repo = os.environ["GITHUB_REPOSITORY"]
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{repo}/{path}"], timeout=20))


def download(run_id, directory, *filters):
    subprocess.run([
        "gh", "run", "download", run_id, "--repo", os.environ["GITHUB_REPOSITORY"],
        *filters, "--dir", directory,
    ], check=True, timeout=30, stdout=subprocess.DEVNULL)


def read_verdict(run_id, attempt):
    with tempfile.TemporaryDirectory() as directory:
        download(run_id, directory, "--name", f"pr-merge-gate-{run_id}-{attempt}")
        return json.loads((Path(directory) / "merge-gate.json").read_text())


def workflow_pair(before, path):
    import yaml

    def workflow(revision):
        data = subprocess.check_output(["git", "show", f"{revision}:{path}"])
        return yaml.load(data, Loader=yaml.BaseLoader)

    try:
        old, new = workflow(before), workflow("HEAD")
    except yaml.YAMLError as error:
        raise ValueError(f"Cannot compare {path}") from error
    if any(old.get(k) != new.get(k) for k in ("env", "permissions", "defaults")):
        raise ValueError(f"Workflow settings changed in {path}")
    return old, new


def calls_unchanged(before):
    old, new = workflow_pair(before, WORKFLOW)
    for product in ("engine", "cli"):
        for workflow in (old, new):
            job = workflow["jobs"][product]
            job.pop("if", None)
            inputs = job.pop("with", {})
            allowed = "reuse" if product == "engine" else "runners"
            if inputs.keys() - {allowed}:
                return False
        if old["jobs"][product] != new["jobs"][product]:
            return False
    return True


def engine_checks(before, run_id, changed):
    """Only carry complete checks with the same source, job and upstream inputs."""
    if any(not cli_path(p) and p not in {ENGINE, ".github/actions/engine-bin/action.yml"}
           for p in changed):
        return []
    old, new = workflow_pair(before, ENGINE)
    if old["on"]["workflow_call"]["inputs"]["release"] != new["on"]["workflow_call"]["inputs"]["release"]:
        return []
    jobs = api(f"actions/runs/{run_id}/jobs?per_page=100")
    if jobs["total_count"] != len(jobs["jobs"]):
        return []
    results = defaultdict(list)
    for job in jobs["jobs"]:
        results[job["name"]].append(job["conclusion"])

    def passed(key, *values):
        previous = old["jobs"].get(key)
        current = new["jobs"][key].copy()
        if previous is None:
            return False
        guard = "${{ !contains(fromJSON(inputs.reuse), '" + key + "') }}"
        if "if" not in previous and current.get("if") == guard:
            del current["if"]
        if previous != current:
            return False
        name = "engine / " + current["name"]
        names = [name.replace("${{ matrix.shard }}", v) for v in values] or [name]
        return all(results[n] == ["success"] for n in names)

    reuse = [k for k in ("runtime-fast", "gateway-fast", "fakeprovider", "gateway-db") if passed(k)]
    if passed("go-db", *new["jobs"]["go-db"]["strategy"]["matrix"]["shard"]):
        reuse.append("go-db")
    if passed("code-host") and passed("script-host"):
        reuse.append("script-host")
    return reuse


def prior_profiles(before, run_id, verdict, changed):
    if any(map(cli_path, changed - {CLI})):
        return set()
    result = verdict["results"]["cli"]
    if result not in {"success", "failure"} or verdict["products"]["cli"] != "true":
        return set()
    if CLI in changed:
        # Only profile scheduling may change. The driver, common setup and
        # platform-specific tools must still be the ones that ran the tests.
        old, new = workflow_pair(before, CLI)
        def preparation(workflow):
            job = workflow["jobs"]["verify"].copy()
            job.pop("name")
            job.pop("strategy")
            job["steps"] = [step for step in job["steps"] if step.get("if") != "matrix.profile == 'all'"]
            return job
        if preparation(old) != preparation(new):
            return set()
    with tempfile.TemporaryDirectory() as directory:
        download(run_id, directory, "--pattern", "cli-evidence-*")
        passed = cli_reports(verdict["revision"], Path(directory))
    # A red job with all reports green failed outside a profile.
    if passed == ALL_PROFILES and (result != "success" or CLI in changed):
        return set()
    return passed


def source(pr, run, before):
    # GitHub can drop pull_requests from an older run after a push.
    # The attempt's verdict records the PR, base and actual tested tree.
    if (run["path"] != WORKFLOW or run["head_sha"] != before or run["event"] != "pull_request"
            or run["head_branch"] != pr["head"]["ref"]
            or run["head_repository"]["full_name"] != os.environ["GITHUB_REPOSITORY"]
            or run["conclusion"] not in ("success", "failure")):
        return
    run_id, attempt = str(run["id"]), str(run["run_attempt"])
    verdict = read_verdict(run_id, attempt)
    tree = subprocess.check_output(["git", "rev-parse", before + "^{tree}"], text=True).strip()
    if (verdict["pr"], verdict["base"], verdict["tree"], verdict["run"], verdict["attempt"]) != (
            pr["number"], pr["base"]["sha"], tree, run_id, attempt):
        return
    diff = subprocess.check_output(["git", "diff", "--no-renames", "--name-only", "-z", before, "HEAD", "--"])
    paths = set(os.fsdecode(diff).split("\0")[:-1])
    if WORKFLOW in paths and not calls_unchanged(before):
        return
    changed = paths - GATE - RELEASE_ONLY - {"docs/testing.md"}
    if any(p.startswith("protocol/") or p in SHARED for p in changed):
        return
    return verdict, paths, changed


def profile_sources(pr, before, verdict, changed):
    """Recheck original reports by run ID, never treat a previous skip as a pass."""
    if any(map(cli_path, changed - {CLI})) or verdict["products"]["cli"] != "true":
        return {}
    run_id = verdict["run"]
    sources = dict.fromkeys(prior_profiles(before, run_id, verdict, changed), run_id)
    prior = json.loads(verdict["products"].get("cli_passed") or "{}")
    if isinstance(prior, list):
        prior = dict.fromkeys(prior, verdict["products"].get("cli_run"))
    for origin in {prior[p] for p in ALL_PROFILES - sources.keys() if p in prior}:
        if not isinstance(origin, str) or not origin.isdigit() or origin == run_id:
            continue
        run = api(f"actions/runs/{origin}")
        revision = run["head_sha"]
        evidence = source(pr, run, revision)
        if evidence:
            original, _, changes = evidence
            for profile in prior_profiles(revision, origin, original, changes):
                if prior.get(profile) == origin:
                    sources[profile] = origin
    return sources


def previous_checks(event, engine, cli, passed):
    """A new push can keep direct evidence from the previous head of this PR."""
    if event.get("action") != "synchronize" or "pull_request" not in event:
        return
    pr = event["pull_request"]
    if pr["head"]["repo"]["full_name"] != os.environ["GITHUB_REPOSITORY"]:
        return
    before = event["before"]
    try:
        runs = api(f"actions/workflows/{Path(WORKFLOW).name}/runs?event=pull_request&head_sha={before}&per_page=1")
        run = runs["workflow_runs"][0]
        evidence = source(pr, run, before)
        if not evidence:
            return
        verdict, paths, changed = evidence
        run_id = verdict["run"]
        carried = []
        if cli:
            try:
                passed.update(profile_sources(pr, before, verdict, changed))
                if passed:
                    print(f"cli_run={run_id}")
                    carried.extend(f"{p} ({passed[p]})" for p in sorted(passed))
            except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
                print(f"Running the CLI again ({error})", file=sys.stderr)
        if engine and verdict["products"]["engine"] == "true":
            if (paths and all(cli_path(p) or p in {"scripts/ci-gate.py", "docs/testing.md"} for p in paths)
                    and verdict["results"]["engine"] == "success"
                    and verdict.get("engine_revision") == verdict["revision"]):
                print(f"engine_run={run_id}")
                carried.append("Engine")
            else:
                checks = engine_checks(before, run_id, changed)
                if checks:
                    print("engine_checks=" + json.dumps(checks))
                    carried.extend(checks)
        if carried:
            summary = f"Reused from [run {run_id}]({run['html_url']}) on `{before[:12]}`: " + ", ".join(carried)
            print(summary, file=sys.stderr)
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
                print(summary, file=output)
    except (OSError, subprocess.SubprocessError, ImportError, ValueError, KeyError, IndexError,
            TypeError, SystemExit) as error:
        print(f"No reusable evidence for remaining checks ({error})", file=sys.stderr)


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
        verdict = read_verdict(run_id, attempt)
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
    if selected.get("cli_run") or selected.get("engine_run") or selected.get("engine_checks"):
        require(event.get("action") == "synchronize" and "pull_request" in event and not reused,
                "Previous checks apply only to a new push to the same PR")
    passed = set(json.loads(selected.get("cli_passed") or "[]"))
    require(passed <= ALL_PROFILES and bool(passed) == bool(selected.get("cli_run")),
            "Invalid CLI profile evidence")
    for product in ("engine", "cli"):
        require(selected[product] in ("true", "false"), f"Invalid selection for {product}")
        prior = selected.get(f"{product}_run")
        if prior:
            require(prior.isdigit() and selected[product] == "true", f"Invalid {product} evidence")
        complete = prior if product == "engine" else passed == ALL_PROFILES
        run = selected[product] == "true" and not reused and not complete
        expected = "success" if run else "skipped"
        result = needs[product]["result"]
        require(result == expected, f"{product} was {result}, expected {expected}")
    if reused:
        print(f"Identical tree and base verified by PR run {reused}")
        return
    revision = os.environ["GITHUB_SHA"]
    if selected["engine"] == "true" and not selected.get("engine_run"):
        require(needs["engine"]["outputs"]["revision"] == revision, "Missing or stale Engine result")
    if selected["cli"] == "true":
        fresh = cli_reports(revision, Path(os.environ["RUNNER_TEMP"]) / "cli-reports", cli_matrix(passed))
        require(fresh == ALL_PROFILES - passed,
                f"CLI profiles expected {sorted(ALL_PROFILES - passed)}, received {sorted(fresh)}")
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
        passed = {}
        if "pull_request" in payload:
            previous_checks(payload, engine, cli, passed)
        else:
            print(f"verified_run={verified_run(payload, products) or ''}")
        if cli:
            print("cli_passed=" + json.dumps(passed, sort_keys=True))
            print("cli_matrix=" + json.dumps(cli_matrix(passed)))
    elif sys.argv[1:] == ["check"]:
        check(payload)
    else:
        raise SystemExit("Usage: ci-gate.py select|check")
