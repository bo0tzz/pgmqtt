#!/usr/bin/env bash
# Fetch eclipse-paho/paho.mqtt.testing at the commit the conformance gates
# are pinned to. Usage: scripts/fetch-paho.sh <dir>
set -euo pipefail

PAHO_TESTING_COMMIT=fdab9d2b1ce125385135e5d9f282a0ad315268cc

dir="${1:?usage: fetch-paho.sh <dir>}"
git init -q "$dir"
git -C "$dir" fetch -q --depth 1 https://github.com/eclipse-paho/paho.mqtt.testing "$PAHO_TESTING_COMMIT"
git -C "$dir" checkout -q FETCH_HEAD
