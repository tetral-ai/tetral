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
proc_root=${TETRAL_PROC_ROOT:-/proc}

server() {
  local program=$1
  shift
  if [ "$(id -u)" -eq 0 ] && [ -n "$run_as" ]; then
    (cd / && runuser -u "$run_as" -- "$program" "$@")
  else
    "$program" "$@"
  fi
}

read_unit() {
  local answer
  answer=$($systemctl show -p ActiveState -p MainPID "$1") || answer=""
  state=$(sed -n 's/^ActiveState=//p' <<<"$answer")
  pid=$(sed -n 's/^MainPID=//p' <<<"$answer")
}

stopped() {
  read_unit "$1"
  case "$state" in
    inactive | failed) [ "$pid" = 0 ] ;;
    *) return 1 ;;
  esac
}

find_members() {
  local wanted parts unit missing=()
  if ! wanted=$($systemctl show -p Wants --value tetral.target) || ! parts=$($systemctl show -p ConsistsOf --value tetral.target); then
    echo "rollback: systemd does not say which units tetral.target has; nothing was changed" >&2
    return 1
  fi
  members=()
  for unit in $(tr -s ' ' '\n' <<<"$wanted $parts" | LC_ALL=C sort -u); do
    case "$unit" in
      tetral-entry.service | tetral-agent-controller.service | tetral-gateway.service | tetral-script-host.service | tetral-agent-runtime@?*.service) ;;
      *) continue ;;
    esac
    case " $wanted " in
      *" $unit "*) ;;
      *) if stopped "$unit"; then continue; fi ;;
    esac
    members+=("$unit")
  done
  for unit in tetral-entry.service tetral-agent-controller.service tetral-gateway.service tetral-script-host.service tetral-agent-runtime@; do
    case " ${members[*]}" in
      *" $unit"*) ;;
      *) missing+=("$unit") ;;
    esac
  done
  if [ "${#missing[@]}" -gt 0 ]; then
    echo "rollback: tetral.target lacks the units ${missing[*]}; nothing was changed" >&2
    return 1
  fi
}

stop_members() {
  local unit running=()
  $systemctl stop tetral.target "${members[@]}" || true
  for unit in "${members[@]}"; do
    stopped "$unit" || running+=("$unit (${state:-unknown}, process ${pid:-unknown})")
  done
  if [ "${#running[@]}" -gt 0 ]; then
    echo "rollback: these units have not stopped: ${running[*]}" >&2
    return 1
  fi
}

executed() {
  local argument unread=1
  if [ "$2" != gateway.js ]; then
    readlink "$proc_root/$1/exe"
    return
  fi
  while IFS= read -r -d '' argument || [ -n "$argument" ]; do
    unread=0
    case "$argument" in
      */gateway.js) printf '%s\n' "$argument"; break ;;
    esac
  done 2>/dev/null <"$proc_root/$1/cmdline"
  return "$unread"
}

members_run() {
  local release unit program path worst=0
  release=$(readlink -f "$1")
  for unit in "${members[@]}"; do
    case "$unit" in
      tetral-gateway.service) program=gateway.js ;;
      tetral-agent-runtime@*) program=tetral-agent-runtime ;;
      *) program=${unit%.service} ;;
    esac
    read_unit "$unit"
    if [ "$state" != active ] || [ "${pid:-0}" = 0 ]; then
      echo "$unit is ${state:-unknown}, process ${pid:-unknown}"
    elif ! path=$(executed "$pid" "$program"); then
      echo "$unit is active, but its process $pid cannot be read"
    elif [ "$path" != "$release/bin/$program" ]; then
      echo "$unit runs ${path:-no gateway.js} as process $pid, not $release/bin/$program"
      worst=2
      continue
    else
      continue
    fi
    [ "$worst" -ne 0 ] || worst=1
  done
  return "$worst"
}

serves() {
  verdict=0
  found=$(members_run "$1") || verdict=$?
  [ "$verdict" -eq 0 ] && server "$1/bin/tetral-server" --home "$home" status >/dev/null 2>&1
}

explain() {
  server "$1/bin/tetral-server" --home "$home" status >&2 || true
  [ -z "$found" ] || printf '%s\n' "$found" >&2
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
if ! checked=$(server "$previous/bin/tetral-server" --home "$home" status schema 2>&1); then
  said=$(sed -n 's/^schema: //p' <<<"$checked" | tail -n 1)
  case "$said" in
    *"not match this binary" | *"is ahead of this binary")
      echo "rollback: $(basename "$previous") does not serve the schema the database now has ($said); nothing was changed, and a rollback restores a backup instead" >&2
      ;;
    *)
      echo "rollback: whether $(basename "$previous") serves the schema could not be checked (${said:-$(tail -n 1 <<<"$checked")}); nothing was changed: an unknown answer never puts an older release back. Run it again once the check can run" >&2
      ;;
  esac
  exit 1
fi

came_up() {
  $systemctl reset-failed 'tetral-*' 2>/dev/null || true
  $systemctl start tetral.target "${members[@]}" || true
  local deadline=$(( $(date +%s) + wait_seconds ))
  while ! serves "$1"; do
    if [ "$verdict" -eq 2 ] || $systemctl --quiet is-failed 'tetral-*' || [ "$(date +%s)" -ge "$deadline" ]; then
      explain "$1"
      return 1
    fi
    sleep 1
  done
}

find_members || exit 1
began=$(date +%s)
if ! stop_members; then
  echo "rollback: $(basename "$current") stays the current release; the processes are left as they are for inspection" >&2
  exit 1
fi
ln -sfn "$previous" "$prefix/.current-next"
mv -T "$prefix/.current-next" "$prefix/current"
ln -sfn "$current" "$prefix/previous"
if came_up "$previous"; then
  echo "rollback: $(basename "$previous") serves after $(( $(date +%s) - began )) seconds; the schema is unchanged, and $(basename "$current") is kept at $prefix/previous"
  exit 0
fi
echo "rollback: $(basename "$previous") did not become ready; the processes are left as they are for inspection" >&2
exit 1
