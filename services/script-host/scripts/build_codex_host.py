#!/usr/bin/env python3
import argparse
import fcntl
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import urllib.request
from pathlib import Path

SERVICE = Path(__file__).resolve().parents[1]
ROOT = SERVICE.parents[1]
UPSTREAM = "https://github.com/openai/codex"
PROTO = "codex-rs/code-mode-protocol/src/grpc/codex.code_mode.v1.proto"
PROTO_COPY = SERVICE / "proto/codex/code_mode/v1/codex.code_mode.v1.proto"
PROTOCOL_CRATE = "codex-code-mode-protocol"
HOST = "codex-code-mode-host"
CARGO_HOME_AS = "/cargo"
CACHE_AS = "/tetral-script-host"


class Refused(Exception):
    pass


def digest(path):
    hasher = hashlib.sha256()
    with open(path, "rb") as file:
        for block in iter(lambda: file.read(1 << 20), b""):
            hasher.update(block)
    return hasher.hexdigest()


def git(tree, *args):
    return subprocess.run(["git", "-C", str(tree), *args], check=True, capture_output=True).stdout


def pins(text):
    entries = {}
    for line in text.decode().splitlines():
        if line.strip():
            value, name = line.split()
            entries[name.lstrip("*")] = value
    return entries


def pinned(entries, name, source):
    if name not in entries:
        raise Refused(f"{source} pins no {name}")
    return entries[name]


def check(path, want):
    got = digest(path)
    if got != want:
        raise Refused(f"{path} has SHA-256 {got}, not the pinned {want}")


def fetch(url, path, want):
    part = path.with_name(f".{path.name}.{os.getpid()}.part")
    try:
        with urllib.request.urlopen(url, timeout=120) as response, open(part, "wb") as file:
            shutil.copyfileobj(response, file)
        check(part, want)
        os.replace(part, path)
    finally:
        part.unlink(missing_ok=True)


def toolchain():
    with open(SERVICE / "rust-toolchain.toml", "rb") as file:
        return tomllib.load(file)["toolchain"]["channel"]


def target(channel):
    output = subprocess.run(
        ["rustc", "-vV"],
        check=True,
        capture_output=True,
        text=True,
        env={**os.environ, "RUSTUP_TOOLCHAIN": channel},
    ).stdout
    return re.search(r"^host: (\S+)$", output, re.MULTILINE).group(1)


def source(cache, commit, verify_only):
    tree = cache / "codex" / commit
    if not (tree / ".git").is_dir():
        if verify_only:
            raise Refused(f"no Codex checkout at {tree}")
        tree.parent.mkdir(parents=True, exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix=".checkout-", dir=tree.parent))
        try:
            git(staging, "init", "-q")
            git(staging, "fetch", "-q", "--depth", "1", os.environ.get("TETRAL_CODEX_SOURCE_DIR") or UPSTREAM, commit)
            os.replace(staging, tree)
        finally:
            shutil.rmtree(staging, ignore_errors=True)
    if git(tree, "rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}").decode().strip() != commit:
        raise Refused(f"the Codex checkout at {tree} lacks commit {commit}")
    return tree


def check_pinned_copies(tree, commit):
    with open(SERVICE / "Cargo.toml", "rb") as file:
        dependency = tomllib.load(file)["dependencies"][PROTOCOL_CRATE]
    if dependency.get("git") != UPSTREAM or dependency.get("rev") != commit:
        raise Refused(f"services/script-host/Cargo.toml must take {PROTOCOL_CRATE} from {UPSTREAM} at rev {commit}")
    if PROTO_COPY.read_bytes() != git(tree, "show", f"{commit}:{PROTO}"):
        raise Refused(f"{PROTO_COPY.relative_to(ROOT)} differs from {PROTO} at {commit}")


def v8_inputs(cache, tree, commit, triple, verify_only):
    lock = git(tree, "show", f"{commit}:codex-rs/Cargo.lock").decode()
    version = re.search(r'^name = "v8"\nversion = "([^"]+)"$', lock, re.MULTILINE).group(1)
    tag = version.replace(".", "_")
    manifests = pins(git(tree, "show", f"{commit}:third_party/v8/rusty_v8_{tag}_release_manifests.sha256"))
    artifacts = pins(git(tree, "show", f"{commit}:third_party/v8/rusty_v8_{tag}.sha256"))
    base = f"{UPSTREAM}/releases/download/rusty-v8-v{version}"
    folder = cache / "v8" / version / triple
    folder.mkdir(parents=True, exist_ok=True)
    manifest_name = f"rusty_v8_ptrcomp_sandbox_release_{triple}.sha256"
    names = {
        "archive": f"librusty_v8_ptrcomp_sandbox_release_{triple}.a.gz",
        "binding": f"src_binding_ptrcomp_sandbox_release_{triple}.rs",
    }
    manifest_pin = pinned(manifests, manifest_name, "the release manifest pins")
    manifest = folder / manifest_name

    def present(path, want):
        if path.exists():
            check(path, want)
        elif verify_only:
            raise Refused(f"{path} is missing")
        else:
            fetch(f"{base}/{path.name}", path, want)

    present(manifest, manifest_pin)
    listed = pins(manifest.read_bytes())
    files = {"manifest": (manifest, manifest_pin)}
    for kind, name in names.items():
        want = pinned(artifacts, name, "the artifact pins")
        if pinned(listed, name, manifest_name) != want:
            raise Refused(f"{manifest_name} and the artifact pins disagree on {name}")
        present(folder / name, want)
        files[kind] = (folder / name, want)
    return files


def deliver(binary, out):
    out.parent.mkdir(parents=True, exist_ok=True)
    part = out.with_name(f".{out.name}.{os.getpid()}.part")
    try:
        shutil.copyfile(binary, part)
        os.chmod(part, 0o755)
        os.replace(part, out)
    finally:
        part.unlink(missing_ok=True)


def build(tree, commit, cache, channel, files, entry):
    git(tree, "checkout", "-q", "--force", "--detach", commit)
    git(tree, "reset", "-q", "--hard")
    git(tree, "clean", "-q", "-ffdx")
    git(tree, "apply", str(SERVICE / "codex.patch"))
    target_dir = cache / "target"
    cargo_home = Path(os.environ.get("CARGO_HOME") or Path.home() / ".cargo").resolve()
    remaps = [(cargo_home, CARGO_HOME_AS), (cache, CACHE_AS)]
    c_flags = " ".join(f"-ffile-prefix-map={path}={name}" for path, name in remaps)
    subprocess.run(
        ["cargo", "build", "--locked", "--release", "-p", HOST],
        check=True,
        cwd=tree / "codex-rs",
        env={
            **os.environ,
            "RUSTFLAGS": " ".join(f"--remap-path-prefix={path}={name}" for path, name in remaps),
            "CFLAGS": c_flags,
            "CXXFLAGS": c_flags,
            "RUSTUP_TOOLCHAIN": channel,
            "CARGO_TARGET_DIR": str(target_dir),
            "RUSTY_V8_ARCHIVE": str(files["archive"][0]),
            "RUSTY_V8_SRC_BINDING_PATH": str(files["binding"][0]),
        },
    )
    entry.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".host-", dir=entry.parent))
    try:
        shutil.copyfile(target_dir / "release" / HOST, staging / HOST)
        (staging / f"{HOST}.sha256").write_text(digest(staging / HOST) + "\n")
        os.replace(staging, entry)
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def main():
    parser = argparse.ArgumentParser(description=f"Build the patched {HOST} from the pinned Codex commit, or verify its cache.")
    parser.add_argument("--cache-dir", type=Path, default=Path(os.environ.get("TETRAL_SCRIPT_HOST_CACHE_DIR") or Path.home() / ".cache/tetral-script-host"))
    parser.add_argument("--out", type=Path, default=ROOT / "bin" / HOST)
    parser.add_argument("--verify-only", action="store_true")
    options = parser.parse_args()
    cache = options.cache_dir.resolve()
    out = options.out.resolve()
    if not options.verify_only:
        out.unlink(missing_ok=True)
    cache.mkdir(parents=True, exist_ok=True)
    with open(cache / ".lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        commit = (SERVICE / "CODEX_COMMIT").read_text().strip()
        channel = toolchain()
        triple = target(channel)
        tree = source(cache, commit, options.verify_only)
        check_pinned_copies(tree, commit)
        files = v8_inputs(cache, tree, commit, triple, options.verify_only)
        key = hashlib.sha256(
            "\n".join([commit, digest(SERVICE / "codex.patch"), channel, triple, CARGO_HOME_AS, CACHE_AS, *(want for _, want in files.values())]).encode()
        ).hexdigest()
        entry = cache / "host" / key
        if not entry.is_dir():
            if options.verify_only:
                raise Refused(f"no {HOST} is cached for these inputs")
            build(tree, commit, cache, channel, files, entry)
        recorded = (entry / f"{HOST}.sha256").read_text().strip()
        check(entry / HOST, recorded)
        if options.verify_only:
            if not out.exists():
                raise Refused(f"{out} is missing")
            check(out, recorded)
        else:
            deliver(entry / HOST, out)
            check(out, recorded)
        print(f"{out} sha256 {recorded}")


if __name__ == "__main__":
    try:
        main()
    except (Refused, subprocess.CalledProcessError, OSError) as error:
        print(f"build_codex_host: {error}", file=sys.stderr)
        sys.exit(1)
