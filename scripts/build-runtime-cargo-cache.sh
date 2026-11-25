#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root/services/agent-runtime"
"$root/scripts/install-rust-proto-plugins.sh"
"$root/scripts/install-cargo-nextest.sh"
cargo clippy --locked --all-targets -- -D warnings
cargo nextest run --locked --profile ci --no-run
