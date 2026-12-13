#!/usr/bin/env bash
set -euo pipefail

version=0.13.0
sha256=4734237473c0e5d695e4e9034a34e43b2dbf5164655bd13fa59ae376b2b7a765
tarball=bubblewrap-$version.tar.xz

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl -fsSL -o "$work/$tarball" \
  "https://github.com/containers/bubblewrap/releases/download/v$version/$tarball"
(cd "$work" && printf '%s  %s\n' "$sha256" "$tarball" | sha256sum -c -)

sudo apt-get update
sudo apt-get install -y --no-install-recommends meson ninja-build pkg-config libcap-dev
tar -xJf "$work/$tarball" -C "$work"
meson setup --buildtype=release -Dman=disabled -Dtests=false \
  "$work/build" "$work/bubblewrap-$version"
meson compile -C "$work/build"
sudo install -m 0755 "$work/build/bwrap" /usr/bin/bwrap
/usr/bin/bwrap --version
