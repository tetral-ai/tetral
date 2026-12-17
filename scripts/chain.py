#!/usr/bin/env python3
"""Find the whole-system test that owns a symptom, and run tests as one CI shard does."""

import argparse
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit


INDEX = Path("scripts/journeys.json")
SUITE = Path("integration")
CI_ENGINE_STACKS = 2
CONNECTIONS_OF_ONE_STACK = 50
SHOWN = 8
ONE_WORD = re.compile("OpenAI|DeepSeek|PostgreSQL|GitHub|OAuth|gRPC")
COMMON_WORDS = frozenset("a an and are as at be by for from in is it its no not of on or such that the to was with".split())
GO_PROGRAMS = ("tetral-server", "tetral-entry", "tetral-agent-controller", "tetral-auth-policy")
OTHER_PROGRAMS = {
    "tetral-agent-runtime": ("make agent-runtime", ("services/agent-runtime", "internal/rs-observability")),
    "tetral-script-host": ("make script-host", ("services/script-host", "internal/rs-observability")),
    "codex-code-mode-host": ("make code-mode-host", ("services/script-host/codex.patch", "services/script-host/scripts")),
}
REBUILT_TO_COMPARE = (*GO_PROGRAMS, "gateway.js")


def tokens(text):
    text = ONE_WORD.sub(lambda name: name[0].capitalize(), text)
    return [word.lower() for word in re.findall(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+|\d+", text)]


def phrase(text):
    return f" {' '.join(tokens(text))} "


class Suite:
    def __init__(self, folder=SUITE):
        self.tests, self.bodies, self.methods = {}, {}, {}
        for path in sorted(folder.glob("*_test.go")):
            self.read(path)

    def read(self, path):
        text = path.read_text()
        tag = re.search(r"^//go:build (\w+)$", text, re.M)
        for function in re.finditer(r"^func (?:\([^)]*\) )?(\w+)\(.*?^}", text, re.M | re.S):
            name = function[1]
            if function[0].startswith("func ("):
                self.methods.setdefault(name, []).append(function[0])
                continue
            self.bodies[name] = function[0]
            if re.match(r"func Test[A-Z0-9]\w*\(t \*testing\.T\)", function[0]):
                line = text.count("\n", 0, function.start()) + 1
                self.tests[name] = {"file": f"{path}:{line}", "tag": tag and tag[1]}

    def peers(self, name, known):
        seen, waiting, found = set(), [self.bodies.get(name, "")], []
        while waiting:
            body = waiting.pop()
            if body in seen:
                continue
            seen.add(body)
            for dot, called in re.findall(r"(\.?)\b(\w+)\(", body.partition("{")[2]):
                peer = next((i for i, peer in enumerate(known) if called in peer["started_by"]), None)
                if peer is not None:
                    found.append(peer)
                elif not dot:
                    waiting.append(self.bodies.get(called, ""))
                elif len(same := self.methods.get(called, ())) == 1:
                    waiting.extend(same)
        replaced = {i for peer in found for i in range(len(known)) if known[i].get("id") in known[peer].get("replaces", [])}
        return [known[i]["precondition"] for i in sorted(set(found) - replaced)]


def journeys(suite, index):
    listed = {}
    for name, entry in index["journeys"].items():
        texts = [entry.get("contract"), *entry.get("symptoms", [])] if isinstance(entry.get("symptoms", []), list) else [None]
        if "run" in entry:
            texts += [entry["run"], entry.get("file"), *(entry.get("peer") or [None])]
        if not all(isinstance(text, str) and text.strip() for text in texts):
            sys.exit(f"{INDEX}: {name} needs a contract, and text in each symptom, file, peer and command it gives")
        if "run" not in entry and name not in suite.tests:
            sys.exit(f"{INDEX} names {name}, which is no test of {SUITE}/")
        listed[name] = {"symptoms": [], **suite.tests.get(name, {}), **entry}
        if "run" not in entry:
            listed[name]["peer"] = suite.peers(name, index["peers"])
    for name, test in suite.tests.items():
        if name not in listed:
            listed[name] = {"contract": "", "symptoms": [], **test, "peer": suite.peers(name, index["peers"])}
    return listed


def names_symptom(asked, symptom):
    recorded = phrase(symptom)
    part, whole = len(asked.split()), len(recorded.split())
    return recorded in asked or asked in recorded and 2 * part > whole


def search(query, listed):
    asked = phrase(query)
    words = set(asked.split()) - COMMON_WORDS or set(asked.split())
    if not words:
        return []
    read = {name: (set(tokens(name)), set(tokens(entry["contract"]))) for name, entry in listed.items()}
    holding = Counter(word for name, contract in read.values() for word in name | contract)
    found = []
    for name, entry in listed.items():
        symptom = any(names_symptom(asked, recorded) for recorded in entry["symptoms"])
        in_name, in_contract = read[name]
        matched = words & (in_name | in_contract)
        if symptom or matched and 2 * len(matched) > len(words):
            weight = sum((2 if word in in_name else 1) * math.log(1 + len(listed) / holding[word]) for word in matched)
            found.append((not symptom, -len(matched), -weight, name))
    found.sort()
    return [name for other, *_, name in found if not (other and not found[0][0])]


def excerpt(contract, query):
    if len(contract) <= 600:
        return contract
    asked = set(tokens(query)) - COMMON_WORDS
    parts = [part for part in re.split(r"(?<=;) ", contract[300:]) if asked & set(tokens(part))]
    return contract[:300] + " … " + " … ".join(parts)[:400] + " … (--full shows it whole)"


def find(query, full=False):
    index = json.loads(INDEX.read_text())
    listed = journeys(Suite(), index)
    names = search(query, listed)
    if not names:
        sys.exit(f"No journey for {query!r}. Try one word of the symptom, or the owning service's README.")
    for name in names[:SHOWN]:
        entry = listed[name]
        print(name)
        print(f"  file      {entry['file']}")
        contract = entry["contract"] or "no entry in scripts/journeys.json, read the name and the test"
        print(f"  contract  {contract if full else excerpt(contract, query)}")
        if entry["symptoms"]:
            print(f"  symptoms  {'; '.join(entry['symptoms'])}")
        for peer in entry["peer"] or ["unknown: this test starts nothing that scripts/journeys.json describes. Read the test for what it connects to"]:
            print(f"  peer      {peer}")
        print(f"  run       {entry.get('run') or f'python3 scripts/chain.py run {name}'}")
    if len(names) > SHOWN:
        print(f"{len(names) - SHOWN} more match. Add a word to narrow them.")


def output(*command, check=True):
    done = subprocess.run(command, capture_output=True, text=True)
    if check and done.returncode:
        sys.exit(f"{' '.join(command)} failed: {done.stderr.strip()}")
    return done.stdout.strip() if not done.returncode else ""


def check_go():
    wanted = "go" + re.search(r"^go (\S+)$", Path("go.mod").read_text(), re.M)[1]
    effective = output("go", "env", "GOVERSION")
    if effective != wanted:
        sys.exit(f"go is {effective}, go.mod names {wanted}. Set GOTOOLCHAIN={wanted}.")
    print(f"go: {effective}, as go.mod names it")


def check_database(stacks):
    db = urlsplit(os.getenv("TETRAL_TEST_DATABASE_URL", ""))
    if db.scheme not in ("postgresql", "postgres") or db.hostname not in ("localhost", "127.0.0.1", "::1"):
        sys.exit("Set TETRAL_TEST_DATABASE_URL to a private local test database.")
    limit = int(output("go", "run", "./internal/storage/storagetest/connectionlimit"))
    room = limit // CONNECTIONS_OF_ONE_STACK
    print(f"postgresql: max_connections={limit}, read from the server, room for {room} Engine stacks, {stacks} asked")
    if room < stacks:
        sys.exit(f"{stacks} Engine stacks need max_connections={stacks * CONNECTIONS_OF_ONE_STACK} or more.")


def newer_sources(binary, sources):
    built = binary.stat().st_mtime
    listed = output("git", "ls-files", "--cached", "--others", "--exclude-standard", "--", *sources, check=False)
    return sum(1 for path in listed.splitlines() if Path(path).is_file() and Path(path).stat().st_mtime > built)


def digest_of(binary):
    with binary.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def rebuilt():
    with tempfile.TemporaryDirectory(prefix="tetral-chain-") as folder:
        built = subprocess.run(["make", "-s", "engine-programs", f"BIN={folder}"], capture_output=True, text=True)
        if built.returncode:
            reason = "\n".join(f"  {line}" for line in (built.stderr or built.stdout).strip().splitlines()[-15:])
            sys.exit("Nothing ran: `make engine-programs` fails in this checkout, so no program can be shown to be built from it.\n"
                     f"{reason}\nRepair the build, or pass --artifact-only to run the programs as they are.")
        return {binary.name: digest_of(binary) for binary in Path(folder).iterdir()}


def report_programs(folder, artifact_only=False):
    if not folder.is_absolute():
        sys.exit("Set TETRAL_TEST_ENGINE_BIN to the absolute path of the folder that `make build` filled.")
    missing = [name for name in (*REBUILT_TO_COMPARE, *OTHER_PROGRAMS) if not (folder / name).is_file()]
    if missing:
        sys.exit(f"{folder} lacks {', '.join(missing)}. Run `make build`. `make engine-programs` omits the Runtime and the script host.")
    linked = [name for name in (*REBUILT_TO_COMPARE, *OTHER_PROGRAMS) if (folder / name).is_symlink()]
    if linked:
        sys.exit(f"{', '.join(linked)} in {folder} are symbolic links. A linked tetral-server starts the Gateway beside its "
                 "real file, which calls real model providers. Copy the programs.")
    current = {} if artifact_only else rebuilt()
    stale, unproven = [], []
    print(f"programs: {folder}")
    for name in (*REBUILT_TO_COMPARE, *OTHER_PROGRAMS):
        binary = folder / name
        digest = digest_of(binary)
        if artifact_only:
            source = "not compared"
        elif name in OTHER_PROGRAMS:
            rebuild, sources = OTHER_PROGRAMS[name]
            unproven.append((name, rebuild))
            source = f"not compared, {newer_sources(binary, sources)} source files have a later time (a hint, not proof)"
        elif current.get(name) == digest:
            source = "identical to a build of this checkout"
        else:
            stale.append(name)
            source = "differs from a build of this checkout"
        print(f"  {name} sha256:{digest[:16]} {source}")
    tree = output("git", "rev-parse", "--short=12", "HEAD:services/gateway", check=False) or "unknown"
    edits = len(output("git", "status", "--porcelain", "--", "services/gateway", "integration/fakeprovider", check=False).splitlines())
    print(f"gateway source: tree {tree} with {edits} uncommitted paths. A test with the fake provider bundles the Gateway "
          "from this source. Only the others run gateway.js.", flush=True)
    if stale:
        sys.exit(f"Nothing ran: {', '.join(stale)} in {folder} {'differ' if len(stale) > 1 else 'differs'} from a build of this "
                 "checkout. Run `make engine-programs`, or pass --artifact-only to run the programs as they are.")
    return unproven


def selector(name):
    if not re.fullmatch(r"Test[A-Za-z0-9]\w*(?:/[^/\n]+)*", name):
        sys.exit(f"{name!r} is not one exact TestName or TestName/case.")
    return name.replace(" ", "_")


def pattern(names):
    return "|".join("/".join(f"^{re.escape(part)}$" for part in name.split("/")) for name in names)


class Receipts:
    def __init__(self, names, artifact_only=False):
        self.label = " ARTIFACT-ONLY, not checkout verification" if artifact_only else ""
        self.results = {name: None for name in names}
        self.cases = {name: Counter() for name in names}
        self.elapsed = Counter()
        self.skipped = []

    def take(self, event):
        test, action = event.get("Test"), event.get("Action")
        if not test or action not in ("pass", "fail", "skip"):
            return
        if action == "skip":
            self.skipped.append(test)
        for name in self.results:
            if test == name:
                self.results[name] = (action, event.get("Elapsed", 0))
            elif test.startswith(name + "/"):
                self.cases[name][action] += 1
                if "/" not in test[len(name) + 1:]:
                    self.elapsed[name] += event.get("Elapsed", 0)

    def show(self, seconds, code):
        counts = Counter()
        print(f"\nreceipts:{self.label}")
        for name, result in self.results.items():
            action, elapsed = result or ("no result", 0)
            if action == "pass" and self.cases[name]["skip"]:
                action = "skip"
            counts[action] += 1
            cases = ", ".join(f"{count} {kind}" for kind, count in sorted(self.cases[name].items()))
            print(f"  {action.upper():9} {name} ({max(elapsed, self.elapsed[name]):.1f}s{'; cases: ' + cases if cases else ''})")
        for name in self.skipped:
            print(f"  skipped: {name}")
        print(f"{len(self.results)} selected, {counts['pass']} passed, {counts['fail']} failed, {counts['skip']} skipped, "
              f"{counts['no result']} without a result, in {seconds:.1f}s{self.label and ',' + self.label}")
        if code:
            return f"go test exited {code}"
        if self.skipped or counts["pass"] != len(self.results):
            return "Incomplete evidence: a selected test or case skipped or has no result."
        return None


def run(names, driver=None, stacks=CI_ENGINE_STACKS, timeout="10m", artifact_only=False):
    names = list(dict.fromkeys(map(selector, names)))
    suite = Suite()
    if driver:
        source, virtual = driver.resolve(strict=True), Path.cwd() / SUITE / "external_journey_test.go"
        if source.is_relative_to(Path.cwd()) or not source.name.endswith("_test.go") or virtual.exists():
            sys.exit("Use an external *_test.go and an unused overlay path.")
        suite.read(source)
    index = json.loads(INDEX.read_text())["journeys"]
    for name in names:
        top = name.split("/")[0]
        if top not in suite.tests:
            elsewhere = index.get(top, {}).get("run")
            sys.exit(f"{top} runs with its own command: {elsewhere}" if elsewhere else f"{top} is no test of {SUITE}/.")
    check_go()
    check_database(stacks)
    unproven = report_programs(Path(os.getenv("TETRAL_TEST_ENGINE_BIN", "")), artifact_only)
    tags = sorted({tag for name in names if (tag := suite.tests[name.split("/")[0]]["tag"])})
    print(f"running {len(names)} selected in one process with -race and at most {stacks} Engine stacks", flush=True)
    with tempfile.TemporaryDirectory(prefix="engine-chain-") as scratch:
        command = ["go", "test", "-race", "-count=1", "-json", f"-timeout={timeout}", "-run", pattern(names)]
        if tags:
            command.append(f"-tags={','.join(tags)}")
        if driver:
            overlay = Path(scratch) / "overlay.json"
            overlay.write_text(json.dumps({"Replace": {str(virtual): str(source)}}))
            command.append(f"-overlay={overlay}")
        receipts, began = Receipts(names, artifact_only), time.monotonic()
        with subprocess.Popen([*command, f"./{SUITE}", "-args", f"-max-engine-stacks={stacks}"],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace") as process:
            for line in process.stdout:
                try:
                    event = json.loads(line)
                except ValueError:
                    event = {"Output": line}
                print(event.get("Output", ""), end="", flush=True)
                receipts.take(event)
    failure = receipts.show(time.monotonic() - began, process.returncode)
    for rebuild in dict.fromkeys(target for _, target in unproven):
        names = ", ".join(name for name, target in unproven if target == rebuild)
        print(f"not shown to be built from this checkout: {names}. Run `{rebuild}` if its source changed.")
    if failure:
        sys.exit(failure)


def positive(text):
    number = int(text)
    if number < 1:
        raise argparse.ArgumentTypeError("at least 1")
    return number


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    finder = actions.add_parser("find", help="name the tests of a symptom, a log line or a subject")
    finder.add_argument("words", nargs="+")
    finder.add_argument("--full", action="store_true", help="show long contracts whole")
    runner = actions.add_parser("run", help="run the named tests together in one process")
    runner.add_argument("names", nargs="+", metavar="TestName[/case]")
    runner.add_argument("--driver", type=Path, help="a *_test.go outside the checkout to compile into the package")
    runner.add_argument("--max-engine-stacks", type=positive, default=CI_ENGINE_STACKS,
                        help="Engine stacks at once, 2 as in a CI shard")
    runner.add_argument("--timeout", default="10m", help="the limit of the whole run, as go test takes it")
    runner.add_argument("--artifact-only", action="store_true",
                        help="run prebuilt programs, such as a baseline, without comparing them with this checkout")
    args = parser.parse_args()
    if not (Path("go.mod").is_file() and SUITE.is_dir()):
        sys.exit("Run from the Tetral checkout root.")
    if args.action == "find":
        find(" ".join(args.words), args.full)
    else:
        run(args.names, args.driver, args.max_engine_stacks, args.timeout, args.artifact_only)


if __name__ == "__main__":
    main()
