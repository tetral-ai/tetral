#!/usr/bin/env bash
set -euo pipefail

if [[ ! -f services/agent-runtime/Cargo.lock || -z "${GITHUB_OUTPUT:-}" ]]; then
  echo "run from the repository root of a workflow step" >&2
  exit 2
fi

platform="runtime-cargo-v1-${RUNNER_OS:-$(uname -s)}-${RUNNER_ARCH:-$(uname -m)}-"
key="${platform}$(cat services/agent-runtime/rust-toolchain.toml services/agent-runtime/Cargo.lock scripts/install-rust-proto-plugins.sh | sha256sum | cut -c 1-64)"
echo "Runtime cargo cache key: $key"
{
  echo "key=$key"
  echo "platform-prefix=$platform"
} >> "$GITHUB_OUTPUT"
