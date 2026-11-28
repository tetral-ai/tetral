#!/usr/bin/env bash
set -euo pipefail

engine_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
image_tag="tetral-agent-runtime-local-smoke:${$}"
expected_entry='["/usr/local/bin/tetral-agent-runtime"]'
expected_user='1000:1000'

cleanup() {
  docker image rm --force "$image_tag" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker buildx build --load --platform linux/amd64 --tag "$image_tag" \
  --file "$engine_root/services/agent-runtime/Dockerfile" "$engine_root"

entry="$(docker image inspect --format '{{json .Config.Entrypoint}}' "$image_tag")"
user="$(docker image inspect --format '{{.Config.User}}' "$image_tag")"
printf 'runtime image entry: %s\nruntime image user: %s\n' "$entry" "$user"
if [[ "$entry" != "$expected_entry" ]]; then
  printf 'runtime image entry is %s, want %s\n' "$entry" "$expected_entry" >&2
  exit 1
fi
if [[ "$user" != "$expected_user" ]]; then
  printf 'runtime image user is %s, want %s\n' "$user" "$expected_user" >&2
  exit 1
fi

status=0
output="$(docker run --rm --platform linux/amd64 "$image_tag" 2>&1)" || status=$?
printf 'runtime container exit status: %s\nruntime container output:\n%s\n' "$status" "$output"
if [[ "$status" -ne 1 ]]; then
  printf 'runtime container ended with status %s, want 1\n' "$status" >&2
  exit 1
fi
last_record="$(printf '%s\n' "$output" | grep '^{' | tail -n 1 || true)"
if [[ "$last_record" != *'"event":"workload.command_failed"'* ]]; then
  printf 'runtime container last record is %s, want workload.command_failed\n' "$last_record" >&2
  exit 1
fi
if [[ "$last_record" != *'"error.code":"configuration"'* ]]; then
  printf 'runtime container last record is %s, want the error.code of the configuration phase\n' "$last_record" >&2
  exit 1
fi
