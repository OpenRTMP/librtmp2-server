#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2026 Alexander Wagner
#
# moblin-check.sh - Moblin in an iOS simulator streams to this server.
#
# Usage: moblin-check.sh <rtmp|rtmps> <h264|hevc> <server-binary> <artifact-dir>
#
# Runs on macOS and expects a booted simulator (SIMULATOR_UDID) with Moblin
# installed (MOBLIN_BUNDLE), a running Appium and its Python client (PYTHON),
# see .github/workflows/moblin.yml. The server must see a live publisher that
# keeps sending media in the expected codec.

set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=interop-lib.sh
# shellcheck disable=SC1091 # resolved relative to the checkout at run time
. "$HERE/interop-lib.sh"

TRANSPORT=$1
case "$2" in
    h264) CODEC=H.264/AVC WANT='^avc1' ;;
    hevc) CODEC=H.265/HEVC WANT='^hvc1' ;;
    *) echo "unknown codec: $2" >&2; exit 2 ;;
esac
BIN=$3
ARTIFACTS=$4
: "${SIMULATOR_UDID:?SIMULATOR_UDID must give the booted simulator}"
: "${MOBLIN_BUNDLE:?MOBLIN_BUNDLE must give the installed Moblin bundle id}"
mkdir -p "$ARTIFACTS"
rm -f "$ARTIFACTS/went-live"
# The server refuses a database path with a symlink in it, and macOS's
# temporary directory is below /var, a symlink to /private/var.
INTEROP_WORK=$(cd "$(mktemp -d)" && pwd -P)
DRIVER_PID=""

cleanup() {
    local rc=$? data
    if [[ -n "$DRIVER_PID" ]]; then
        kill "$DRIVER_PID" 2>/dev/null || true
        wait "$DRIVER_PID" 2>/dev/null || true
    fi
    xcrun simctl terminate "$SIMULATOR_UDID" "$MOBLIN_BUNDLE" 2>/dev/null || true
    data=$(xcrun simctl get_app_container "$SIMULATOR_UDID" "$MOBLIN_BUNDLE" data 2>/dev/null || true)
    cp "$data/Documents/moblin-ci.log" "$ARTIFACTS/moblin.log" 2>/dev/null || true
    if (( rc != 0 )); then
        echo "--- driver ---"; tail -40 "$ARTIFACTS/driver.log" || true
        echo "--- Moblin ---"
        grep -i -E 'stream|rtmp|error' "$ARTIFACTS/moblin.log" | tail -40 || true
        interop_dump
    fi
    interop_stop
    cp "$INTEROP_WORK/server.log" "$ARTIFACTS/" 2>/dev/null || true
    rm -rf "$INTEROP_WORK"
}
trap cleanup EXIT

interop_start "$BIN" "$INTEROP_WORK"
xcrun simctl keychain "$SIMULATOR_UDID" add-root-cert "$INTEROP_WORK/tls/ca.pem"
url=$(interop_url "$TRANSPORT" publish)
url=${url/127.0.0.1/localhost}

interop_log "Moblin publishes $2 to $url"
(cd "$ARTIFACTS" && exec "${PYTHON:-python3}" "$HERE/moblin-app-stream.py" "$MOBLIN_BUNDLE" "$url" "$CODEC") \
    >"$ARTIFACTS/driver.log" 2>&1 &
DRIVER_PID=$!
for (( i = 0; i < 900; i++ )); do
    [[ -e "$ARTIFACTS/went-live" ]] && break
    kill -0 "$DRIVER_PID" 2>/dev/null || { echo "FAIL: Moblin could not be started" >&2; exit 1; }
    sleep 1
done
interop_wait_live 120

# The simulator has no camera: Moblin encodes black frames, so any measured
# bitrate proves that media flows. The simulator can also freeze for seconds
# and reconnect, which is why some samples in a row may miss.
interop_assert_publisher 5 30 10
if ! [[ "$INTEROP_CODEC" =~ $WANT ]]; then
    echo "FAIL: the publisher was detected as '$INTEROP_CODEC', expected $2" >&2
    exit 1
fi
echo "MOBLIN OK: $TRANSPORT $2"
