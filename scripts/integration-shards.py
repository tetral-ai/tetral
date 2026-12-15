"""Build once, distribute whole top-level Go tests, and gate the combined API record."""

from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
WORK = Path(os.environ.get("RUNNER_TEMP", ROOT / ".test-results")).resolve()
TOOLS = WORK / "integration-tools"
SUITE = TOOLS / "integration.test"
SHARDS = range(1, 5)
STORMS = range(5, 7)
WEIGHTS = Path(__file__).with_name("integration-weights.json")
PROBE = "TestTransportProbeGatewayClientStreamsFromTheGatewaysOwnServer"
UPGRADE = ("TestTheBuiltProgramsServeTheirDatabaseAgainAfterTheNextVersionUpgradedIt"
           "AndWroteAndTheUpgradeRunsAgainAfterThem")


def tests():
    # Listing still calls TestMain. Select no vectors until their owning tests run.
    names = subprocess.check_output(
        [SUITE, "-test.list=^(Test|Example|Fuzz)", "-test.run=^$"],
        cwd=ROOT / "integration", text=True,
    ).splitlines()
    if len(names) != len(set(names)) or UPGRADE not in names:
        sys.exit("expected distinct top-level tests including the upgrade rehearsal")
    return names


def split(names, shards):
    if len(names) < len(shards):
        sys.exit("expected at least one test per shard")
    weights = json.loads(WEIGHTS.read_text())
    cost = {name: weights["slow"].get(name, weights["median"]) for name in names}
    groups = {i: [] for i in shards}
    loads = dict.fromkeys(shards, 0)
    for name in sorted(names, key=lambda n: (-cost[n], n)):
        index = min(shards, key=loads.get)
        groups[index].append(name)
        loads[index] += cost[name]
    return groups


def verify(expected, results):
    expected = Counter(expected)
    actual = Counter(name for name, _ in results)
    if actual != expected:
        sys.exit(f"expected each test exactly once. Missing {list(expected - actual)}, "
                 f"extra {list(actual - expected)}")


def build():
    TOOLS.mkdir(parents=True, exist_ok=True)
    subprocess.run(["go", "test", "-race", "-c", "-o", SUITE, "./integration"], check=True)
    subprocess.run(["go", "build", "-o", str(TOOLS) + "/", "cmd/test2json", "./api/unreached"], check=True)


def run(index):
    storm = index in STORMS
    names = [name for name in tests() if ("Storm" in name) == storm]
    expected = split(names, STORMS if storm else SHARDS)[index]
    folder = WORK / f"integration-shard-{index}"
    folder.mkdir(exist_ok=True)
    report = folder / "tests.json"
    report.unlink(missing_ok=True)
    record = folder / "api.jsonl"
    record.write_bytes(b"")
    pattern = "^(" + "|".join(expected) + ")$"
    command = [
        TOOLS / "test2json", "-t", SUITE, "-test.v=test2json", "-test.count=1",
        "-test.paniconexit0", "-test.timeout=40m" if storm else "-test.timeout=25m",
        "-max-engine-stacks=2", "-test.run=" + pattern,
    ]
    print(f"Shard {index} running {len(expected)} tests", flush=True)
    completed = []
    children = Counter()
    env = {**os.environ, "TETRAL_API_COVERAGE_FILE": str(record)}
    with (WORK / f"integration-{index}.log").open("w") as log, subprocess.Popen(
        command, cwd=ROOT / "integration", stdout=subprocess.PIPE, env=env,
    ) as proc:
        for line in proc.stdout:
            event = json.loads(line)
            if event["Action"] == "output":
                log.write(event["Output"])
            name = event.get("Test")
            action = event["Action"]
            if not name or action not in ("pass", "skip", "fail"):
                continue
            # Go excludes paused parallel subtests from their parent's elapsed time.
            # Charge the larger of parent and children so serial work counts once.
            weight = max(event["Elapsed"], children[name])
            if "/" in name:
                children[name.rsplit("/", 1)[0]] += weight
                continue
            print(f"{action} {name} ({event['Elapsed']}s)", flush=True)
            if action == "pass":
                completed.append((name, weight))
            elif action == "skip" and name == PROBE and not os.getenv("TETRAL_TEST_TRANSPORT_PROBE"):
                completed.append((name, None))
    if proc.returncode:
        sys.exit(proc.returncode)
    verify(expected, completed)
    if not record.stat().st_size:
        sys.exit(f"shard {index} produced no API evidence")
    report.write_text(json.dumps(completed, indent=2) + "\n")


def check(release):
    shards = [*SHARDS, *STORMS] if release else SHARDS
    completed = []
    records = set()
    for index in shards:
        folder = WORK / f"integration-shard-{index}"
        results = json.loads((folder / "tests.json").read_text())
        lines = (folder / "api.jsonl").read_bytes().splitlines()
        if not results or not lines:
            sys.exit(f"missing results or API evidence for shard {index}")
        completed.extend(results)
        records.update(lines)
    # Compare with the binary's inventory independently of the assignment.
    verify([name for name in tests() if release or "Storm" not in name], completed)
    skipped = [name for name, weight in completed if weight is None]
    if skipped and skipped != [PROBE]:
        sys.exit(f"unexpected skipped tests {skipped}")
    print(f"{len(completed) - len(skipped)} passed, {len(skipped)} skipped "
          f"across {len(shards)} shards", flush=True)
    combined = WORK / "integration-api.jsonl"
    combined.write_bytes(b"\n".join(sorted(records)) + b"\n")
    subprocess.run([TOOLS / "unreached", combined], check=True)


if __name__ == "__main__":
    if sys.argv[1:] == ["build"]:
        build()
    elif sys.argv[1:] in (["check"], ["check", "--release"]):
        check("--release" in sys.argv)
    elif len(sys.argv) == 2 and sys.argv[1] in map(str, [*SHARDS, *STORMS]):
        run(int(sys.argv[1]))
    else:
        sys.exit("usage: integration-shards.py build|1|2|3|4|5|6|check [--release]")
