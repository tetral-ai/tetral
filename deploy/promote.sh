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
    echo "promote: systemd does not say which units tetral.target has; nothing was changed" >&2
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
    echo "promote: tetral.target lacks the units ${missing[*]}; nothing was changed" >&2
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
    echo "promote: these units have not stopped: ${running[*]}" >&2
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

shape() {
  (cd "$1" && find . -printf '%y %m %p -> %l\n' | LC_ALL=C sort)
}

same_release() {
  [ "$(shape "$1")" = "$(shape "$2")" ] && diff -r --no-dereference "$1" "$2" >/dev/null
}

serves_schema() {
  server "$1/bin/tetral-server" --home "$home" status schema >/dev/null 2>&1
}

name_previous() {
  ln -sfn "$1" "$prefix/.previous-next"
  mv -T "$prefix/.previous-next" "$prefix/previous"
}

keep_previous() {
  local release=$1
  if [ -n "$release" ] && serves_schema "$release"; then
    name_previous "$release"
    return
  fi
  rm -f "$prefix/previous"
  if [ -n "$release" ]; then
    echo "promote: $(basename "$release") does not serve the schema the database now has, so no release is kept to roll back to; a rollback restores a backup instead" >&2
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
staging=$(mktemp -d "$prefix/releases/.unpack-XXXXXX")
trap 'rm -rf "$staging"' EXIT
tar -xzf "$archive" -C "$staging"
if [ -e "$target" ] || [ -L "$target" ]; then
  if ! same_release "$staging/$name" "$target"; then
    echo "promote: $target holds files that differ from the archive with the checksum $wanted; nothing was changed" >&2
    exit 1
  fi
else
  mv "$staging/$name" "$target"
fi
server "$target/bin/tetral-server" verify-install
find_members || exit 1

current=""
if [ -L "$prefix/current" ]; then
  current=$(readlink "$prefix/current")
fi
if [ "$current" = "$target" ]; then
  if serves "$target"; then
    echo "promote: $name is already the current release, and every unit runs it"
    exit 0
  fi
  explain "$target"
  echo "promote: $name is already the current release, but not every unit serves from it; nothing was changed" >&2
  exit 1
fi
previous=""
if [ -L "$prefix/previous" ]; then
  previous=$(readlink "$prefix/previous")
fi

switch() {
  ln -sfn "$1" "$prefix/.current-next"
  mv -T "$prefix/.current-next" "$prefix/current"
}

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

go_back() {
  if ! stop_members; then
    echo "promote: the release before $name was not put back; the processes are left as they are for inspection" >&2
    exit 1
  fi
  if [ -z "$current" ]; then
    echo "promote: there is no release to go back to; $name is left stopped for inspection" >&2
    exit 1
  fi
  local checked said
  if ! checked=$(server "$current/bin/tetral-server" --home "$home" status schema 2>&1); then
    said=$(sed -n 's/^schema: //p' <<<"$checked" | tail -n 1)
    case "$said" in
      *"not match this binary" | *"is ahead of this binary")
        keep_previous "$current"
        echo "promote: $(basename "$current") does not serve the schema $name migrated the database to ($said), so $name is left current and stopped. Fix what kept it from becoming ready and promote it again, or restore the backup taken before the upgrade; nothing is restored automatically" >&2
        ;;
      *)
        name_previous "$current"
        echo "promote: whether $(basename "$current") serves the schema could not be checked (${said:-$(tail -n 1 <<<"$checked")}), so $name is left current and stopped: an unknown answer never puts an older release back. Once the check can run, run deploy/rollback.sh, or fix what kept $name from becoming ready and promote it again; nothing is restored automatically" >&2
        ;;
    esac
    exit 1
  fi
  switch "$current"
  if came_up "$current"; then
    echo "promote: went back to $(basename "$current"), which serves again" >&2
    keep_previous "$previous"
  else
    echo "promote: $(basename "$current") did not become ready either; the processes are left as they are for inspection" >&2
  fi
  exit 1
}

began=$(date +%s)
if ! stop_members; then
  echo "promote: the database was not migrated and the current release was not changed; the processes are left as they are for inspection" >&2
  exit 1
fi
if ! server "$target/bin/tetral-server" --home "$home" migrate; then
  echo "promote: the migration of $name failed" >&2
  go_back
fi
switch "$target"
if came_up "$target"; then
  keep_previous "$current"
  echo "promote: $name serves after $(( $(date +%s) - began )) seconds"
  exit 0
fi
echo "promote: $name did not become ready" >&2
go_back
