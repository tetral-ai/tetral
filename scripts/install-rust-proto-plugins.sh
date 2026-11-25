#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/../services/agent-runtime"
rustup toolchain install
cargo install --locked protoc-gen-prost@0.5.0
cargo install --locked protoc-gen-tonic@0.5.0
