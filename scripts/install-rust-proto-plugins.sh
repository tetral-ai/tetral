#!/usr/bin/env bash
set -euo pipefail

root=${1:-}
cd "$(dirname "$0")/../services/agent-runtime"
rustup toolchain install
cargo install --locked ${root:+--root "$root"} protoc-gen-prost@0.5.0
cargo install --locked ${root:+--root "$root"} protoc-gen-tonic@0.5.0
