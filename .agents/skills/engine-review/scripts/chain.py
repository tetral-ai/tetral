#!/usr/bin/env python3
"""Locate and run one real Tetral integration test in a prepared scratch checkout."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.parse import urlsplit


def find(words):
    ranked = []
    for path in Path("integration").glob("*_test.go"):
        for number, line in enumerate(path.read_text().splitlines(), 1):
            test = re.match(r"^func (Test\w+)\(", line)
            if not test:
                continue
            name = test[1]
            score = sum(2 * (w in name.lower()) + (w in path.stem.lower()) for w in words)
            if score:
                ranked.append((-score, str(path), number, name))
    for _, path, number, name in sorted(ranked)[:8]:
        print(f"{path}:{number} {name}")
    if not ranked:
        sys.exit("No candidates. Try a different term or the checkout's testing guide.")


def run(name, driver):
    if not re.fullmatch(r"Test[A-Za-z0-9_]+(?:/[A-Za-z0-9_.=-]+)*", name):
        sys.exit("Give one exact TestName or TestName/case.")
    db = urlsplit(os.getenv("TETRAL_TEST_DATABASE_URL", ""))
    if db.scheme not in ("postgresql", "postgres") or db.hostname not in ("localhost", "127.0.0.1", "::1"):
        sys.exit("Set TETRAL_TEST_DATABASE_URL to a private local test database.")
    folder = os.getenv("TETRAL_TEST_ENGINE_BIN", "")
    if not Path(folder).is_absolute() or not (Path(folder) / "tetral-server").is_file():
        sys.exit("Set TETRAL_TEST_ENGINE_BIN to the absolute prepared binary directory.")
    with tempfile.TemporaryDirectory(prefix="engine-chain-") as scratch:
        selector = "/".join(f"^{re.escape(part)}$" for part in name.split("/"))
        cmd = ["go", "test", "-race", "-count=1", "-v", "-run", selector]
        if driver:
            source = driver.resolve(strict=True)
            virtual = Path.cwd() / "integration" / "external_journey_test.go"
            if source.is_relative_to(Path.cwd()) or not source.name.endswith("_test.go") or virtual.exists():
                sys.exit("Use an external *_test.go and an unused overlay path.")
            overlay = Path(scratch) / "overlay.json"
            overlay.write_text(json.dumps({"Replace": {str(virtual): str(source)}}))
            cmd.append(f"-overlay={overlay}")
        passed = skipped = False
        with subprocess.Popen([*cmd, "./integration"], stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True, errors="replace") as proc:
            for line in proc.stdout:
                print(line, end="", flush=True)
                passed |= line.lstrip().startswith(f"--- PASS: {name} (")
                skipped |= line.lstrip().startswith("--- SKIP:")
        if proc.returncode:
            sys.exit(proc.returncode)
        if not passed or skipped:
            sys.exit("Incomplete evidence. Test absent or a case skipped.")


parser = argparse.ArgumentParser(description=__doc__)
actions = parser.add_subparsers(dest="action", required=True)
actions.add_parser("find").add_argument("words", nargs="+", type=str.lower)
single = actions.add_parser("run")
single.add_argument("name")
single.add_argument("--driver", type=Path)
args = parser.parse_args()
if not (Path("go.mod").is_file() and Path("integration").is_dir()):
    sys.exit("Run from the Tetral checkout root.")
if args.action == "find":
    find(args.words)
else:
    run(args.name, args.driver)
