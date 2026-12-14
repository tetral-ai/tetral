#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 3 ]; then
  echo "usage: check-release.sh ARCHIVE VERSION DIR" >&2
  echo "  unpacks ARCHIVE into the new directory DIR and checks it as the release VERSION" >&2
  exit 2
fi

archive=$(realpath "$1")
version=$2
dir=$3
name=$(basename "$archive" .tar.gz)

if [ -e "$dir" ]; then
  echo "$dir exists; the archive is unpacked into a new directory" >&2
  exit 1
fi
mkdir -p "$dir"
tar -xzf "$archive" -C "$dir"
root="$dir/$name"

(cd "$root" && sha256sum --quiet --strict -c checksums.txt)

builder=$(cd "$(dirname "$0")/.." && pwd -P)
build_paths=("$builder" /home/runner/ /Users/runner/ /github/workspace /__w/)
for setting in HOME CARGO_HOME GOPATH GITHUB_WORKSPACE RUNNER_TEMP RUNNER_WORKSPACE; do
  value=${!setting:-}
  if [ -n "$value" ] && [ "$value" != / ]; then
    build_paths+=("${value%/}/")
  fi
done
held=$(grep -rlaF -f <(printf '%s\n' "${build_paths[@]}") "$root" || true)
if [ -n "$held" ]; then
  echo "these files of the archive hold a path of the machine that built it:" >&2
  while IFS= read -r file; do
    found=$(grep -oaF -f <(printf '%s\n' "${build_paths[@]}") "$file" | sort -u | tr '\n' ' ')
    echo "  ${file#"$root"/}: $found" >&2
  done <<<"$held"
  exit 1
fi

stated=$("$root/bin/tetral-server" --version)
if [ "$stated" != "$version" ]; then
  echo "bin/tetral-server --version says \"$stated\"; the release is $version" >&2
  exit 1
fi
"$root/bin/tetral-server" verify-install
sha256sum "$archive"
