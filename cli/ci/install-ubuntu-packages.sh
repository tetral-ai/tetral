#!/usr/bin/env bash
set -euo pipefail

# Hosted runners add unrelated third-party feeds. Use the runner's own
# Ubuntu mirror and signing keys for these packages without editing APT files.
options=()
if [[ ${GITHUB_ACTIONS:-} == true ]]; then
  sources=/etc/apt/sources.list.d/ubuntu.sources
  if [[ ! -s "$sources" ]]; then sources=/etc/apt/sources.list; fi
  options=(-o "Dir::Etc::sourcelist=$sources" -o Dir::Etc::sourceparts=-
           -o APT::Get::List-Cleanup=false -o Acquire::Languages=none)
fi

sudo apt-get "${options[@]}" update
sudo apt-get "${options[@]}" install -y --no-install-recommends "$@"
