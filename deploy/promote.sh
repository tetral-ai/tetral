#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 2 ]; then
  echo "usage: promote.sh ARCHIVE SHA256" >&2
  echo "  ARCHIVE  the release archive that ran on staging" >&2
  echo "  SHA256   its checksum as staging recorded it" >&2
  exit 2
fi

archive=$1
wanted=$2
prefix=${TETRAL_PREFIX:-/opt/tetral}
home=${TETRAL_HOME:-/var/lib/tetral}
systemctl=${TETRAL_SYSTEMCTL:-systemctl}
wait_seconds=${TETRAL_READY_WAIT:-180}
run_as=${TETRAL_USER-tetral}

server() {
  local program=$1
  shift
  if [ "$(id -u)" -eq 0 ] && [ -n "$run_as" ]; then
    runuser -u "$run_as" -- "$program" "$@"
  else
    "$program" "$@"
  fi
}

actual=$(sha256sum "$archive" | cut -d' ' -f1)
if [ "$actual" != "$wanted" ]; then
  echo "promote: $archive has the checksum $actual, not the $wanted that ran on staging; nothing was changed" >&2
  exit 1
fi

name=$(tar -tzf "$archive" | sed -n '1s|/.*||p')
case "$name" in
  tetral-engine-*) ;;
  *) echo "promote: $archive is not a release archive; nothing was changed" >&2; exit 1 ;;
esac

mkdir -p "$prefix/releases"
target="$prefix/releases/$name"
if [ ! -d "$target" ]; then
  staging=$(mktemp -d "$prefix/releases/.unpack-XXXXXX")
  trap 'rm -rf "$staging"' EXIT
  tar -xzf "$archive" -C "$staging"
  mv "$staging/$name" "$target"
fi
(cd "$target" && sha256sum --quiet -c checksums.txt)
server "$target/bin/tetral-server" verify-install

previous=""
if [ -L "$prefix/current" ]; then
  previous=$(readlink "$prefix/current")
fi
if [ "$previous" = "$target" ]; then
  echo "promote: $name is already the current release"
  exit 0
fi

server "$target/bin/tetral-server" --home "$home" migrate

switch() {
  ln -sfn "$1" "$prefix/.current-next"
  mv -T "$prefix/.current-next" "$prefix/current"
}

came_up() {
  $systemctl reset-failed 'tetral-*' 2>/dev/null || true
  $systemctl start tetral.target || true
  local deadline=$(( $(date +%s) + wait_seconds ))
  while ! server "$1/bin/tetral-server" --home "$home" status >/dev/null 2>&1; do
    if $systemctl --quiet is-failed 'tetral-*' || [ "$(date +%s)" -ge "$deadline" ]; then
      server "$1/bin/tetral-server" --home "$home" status >&2 || true
      return 1
    fi
    sleep 1
  done
}

began=$(date +%s)
$systemctl stop tetral.target
switch "$target"
if [ -n "$previous" ]; then
  ln -sfn "$previous" "$prefix/previous"
fi
if came_up "$target"; then
  echo "promote: $name serves after $(( $(date +%s) - began )) seconds; the release before it is kept at $prefix/previous"
  exit 0
fi

echo "promote: $name did not become ready" >&2
if [ -z "$previous" ]; then
  echo "promote: there is no release to go back to; $name is left stopped for inspection" >&2
  $systemctl stop tetral.target
  exit 1
fi
$systemctl stop tetral.target
switch "$previous"
if came_up "$previous"; then
  echo "promote: went back to $(basename "$previous"), which serves again; the schema stays as $name left it, which the release before it serves" >&2
else
  echo "promote: $(basename "$previous") did not become ready either; the processes are left as they are for inspection" >&2
fi
exit 1
