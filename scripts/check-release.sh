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
stated=$("$root/bin/tetral-server" --version)
if [ "$stated" != "tetral-server $version" ]; then
  echo "bin/tetral-server --version says \"$stated\"; the release is $version" >&2
  exit 1
fi
"$root/bin/tetral-server" verify-install
sha256sum "$archive"
