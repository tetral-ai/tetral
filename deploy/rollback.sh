#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -ne 0 ]; then
  echo "usage: rollback.sh" >&2
  exit 2
fi

prefix=${TETRAL_PREFIX:-/opt/tetral}
home=${TETRAL_HOME:-/var/lib/tetral}
systemctl=${TETRAL_SYSTEMCTL:-systemctl}
wait_seconds=${TETRAL_READY_WAIT:-180}
run_as=${TETRAL_USER-tetral}

server() {
  local program=$1
  shift
  if [ "$(id -u)" -eq 0 ] && [ -n "$run_as" ]; then
    (cd / && runuser -u "$run_as" -- "$program" "$@")
  else
    "$program" "$@"
  fi
}

if [ ! -L "$prefix/previous" ] || [ ! -L "$prefix/current" ]; then
  echo "rollback: $prefix holds no release before the current one; nothing was changed" >&2
  exit 1
fi
previous=$(readlink "$prefix/previous")
current=$(readlink "$prefix/current")
if [ "$previous" = "$current" ]; then
  echo "rollback: the release before the current one is the current one; nothing was changed" >&2
  exit 1
fi
server "$previous/bin/tetral-server" verify-install
if ! server "$previous/bin/tetral-server" --home "$home" status schema >/dev/null 2>&1; then
  echo "rollback: $(basename "$previous") does not serve the schema the database now has; nothing was changed, and a rollback restores a backup instead" >&2
  exit 1
fi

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
ln -sfn "$previous" "$prefix/.current-next"
mv -T "$prefix/.current-next" "$prefix/current"
ln -sfn "$current" "$prefix/previous"
if came_up "$previous"; then
  echo "rollback: $(basename "$previous") serves after $(( $(date +%s) - began )) seconds; the schema is unchanged, and $(basename "$current") is kept at $prefix/previous"
  exit 0
fi
echo "rollback: $(basename "$previous") did not become ready; the processes are left as they are for inspection" >&2
exit 1
