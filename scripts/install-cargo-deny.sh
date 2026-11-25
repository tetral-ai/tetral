#!/usr/bin/env bash
set -euo pipefail

version=0.22.1
case "$(uname -s)-$(uname -m)" in
  Linux-x86_64)
    target=x86_64-unknown-linux-musl
    sha256=13f7e825e9cb811c2f8de63f29b0f45851dfb53004029f0f2501af524728364d
    ;;
  *)
    echo "no cargo-deny archive is pinned for $(uname -s) on $(uname -m)" >&2
    exit 1
    ;;
esac
name=cargo-deny-$version-$target
archive=$name.tar.gz

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl -fsSL -o "$work/$archive" \
  "https://github.com/EmbarkStudios/cargo-deny/releases/download/$version/$archive"
(cd "$work" && printf '%s  %s\n' "$sha256" "$archive" | sha256sum -c -)

bin=${CARGO_HOME:-$HOME/.cargo}/bin
mkdir -p "$bin"
tar -xzf "$work/$archive" -C "$work"
install -m 0755 "$work/$name/cargo-deny" "$bin/cargo-deny"
"$bin/cargo-deny" --version
