#!/bin/sh
set -eu

# Match the version required by package.sh. Upstream publishes no Intel Mac binary.
version=$(sed -n 's/^CARGO_ABOUT_VERSION=//p' "$(dirname "$0")/package.sh")
target=$1
dest=$2
case "$version-$target" in
    0.9.3-x86_64-unknown-linux-musl) digest=3ad1e94ea1e63d69d1961f4fb15ccbbe9575d906111f96d2cb4dce6df48f71b4 ;;
    0.9.3-aarch64-unknown-linux-musl) digest=eb4d9ff6ebd2518152a8308729431a04b3836e71d2bd5ead7aea69f91a71162e ;;
    0.9.3-aarch64-apple-darwin) digest=45520df8680978a6e7c4023ace0e3f311c73efc208cd68e5a7f4ed4822fa0349 ;;
    *-x86_64-apple-darwin)
        exec cargo install --locked --root "$dest" --features cli cargo-about --version "=$version"
        ;;
    *) echo "No pinned cargo-about $version for $target" >&2; exit 1 ;;
esac

archive=cargo-about-$version-$target
work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
cd "$work"
curl -fsSL --connect-timeout 15 --max-time 120 -o "$archive.tar.gz" \
    "https://github.com/EmbarkStudios/cargo-about/releases/download/$version/$archive.tar.gz"
printf '%s  %s\n' "$digest" "$archive.tar.gz" | shasum -a 256 -c -
tar -xzf "$archive.tar.gz" "$archive/cargo-about"
mkdir -p "$dest/bin"
install -m 0755 "$archive/cargo-about" "$dest/bin/cargo-about"
