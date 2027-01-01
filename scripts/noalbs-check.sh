#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
#
# noalbs-check.sh - the released NOALBS switches scenes from this server's
# statistics.
#
# Usage: noalbs-check.sh <OpenRTMP|Nginx> <noalbs-binary> [server-binary] [artifact-dir]
#
# A mock answers NOALBS's OBS connection and records the scene switches. The
# server runs with its default limits:
#
# - with a healthy stream NOALBS switches to the live scene and stays there
#   for longer than one rate-limit window (it asks once per second and takes a
#   refused request for an offline stream),
# - with a stream below the bitrate trigger it switches to the low scene,
# - without a publisher it switches to the offline scene.
#
# MUSL_LIB_DIR: the release binary is built for musl; a directory with
# ld-musl-x86_64.so.1, libssl, libcrypto and libgcc_s starts it on glibc.

set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=interop-lib.sh
# shellcheck disable=SC1091 # resolved relative to the checkout at run time
. "$HERE/interop-lib.sh"

PROVIDER=${1:?OpenRTMP or Nginx}
NOALBS=$(realpath "${2:?path to the NOALBS binary}")
BIN=${3:-target/release/librtmp2-server}
ARTIFACTS=${4:-artifacts/noalbs-$PROVIDER}
: "${OBS_PORT:=14455}"
HOLD_S=70
mkdir -p "$ARTIFACTS"
SCENES=$(realpath "$ARTIFACTS")/obs-mock.log
INTEROP_WORK=$(mktemp -d)
CHILD_PIDS=()

cleanup() {
    local rc=$? p
    for p in "${CHILD_PIDS[@]}"; do kill -9 "$p" 2>/dev/null || true; done
    if (( rc != 0 )); then
        echo "--- OBS mock ---"; cat "$SCENES" || true
        echo "--- NOALBS (tail) ---"; tail -20 "$ARTIFACTS/noalbs.log" || true
        interop_dump
    fi
    interop_stop
    cp "$INTEROP_WORK/server.log" "$ARTIFACTS/" 2>/dev/null || true
    rm -rf "$INTEROP_WORK"
}
trap cleanup EXIT

PUBLISHER=""
publish() { # <kbit/s>
    local kbps=$1
    ffmpeg -hide_banner -loglevel warning -re \
        -f lavfi -i "testsrc2=size=640x360:rate=30" \
        -c:v libx264 -preset ultrafast -tune zerolatency -pix_fmt yuv420p -g 30 \
        -b:v "${kbps}k" -minrate "${kbps}k" -maxrate "${kbps}k" -bufsize "${kbps}k" \
        -x264-params nal-hrd=cbr -t 180 -f flv "$(interop_url rtmp publish)" \
        >"$ARTIFACTS/publisher-$kbps.log" 2>&1 &
    PUBLISHER=$!
    CHILD_PIDS+=("$PUBLISHER")
}

# wait_scene <scene> <seconds>: the newest switch must be to that scene.
wait_scene() {
    local scene=$1 seconds=$2 last=""
    local deadline=$((SECONDS + seconds))
    while (( SECONDS < deadline )); do
        last=$(grep '^scene ' "$SCENES" | tail -1 || true)
        if [[ "$last" == "scene $scene" ]]; then echo "NOALBS switched to $scene"; return 0; fi
        sleep 0.5
    done
    echo "FAIL: expected scene $scene within $seconds s, last switch: ${last:-none}" >&2
    return 1
}

interop_start "$BIN" "$INTEROP_WORK"

node "$HERE/obs-mock.js" "$OBS_PORT" >"$SCENES" 2>&1 &
CHILD_PIDS+=("$!")
for _ in $(seq 1 50); do
    grep -q 'obs-mock listening' "$SCENES" && break
    sleep 0.1
done

case "$PROVIDER" in
    OpenRTMP)
        SERVER=$(jq -n --arg url "http://127.0.0.1:$HTTP_PORT/stats?key=$INTEROP_STATS_KEY" \
            '{type: "OpenRTMP", statsUrl: $url}')
        ;;
    Nginx)
        SERVER=$(jq -n --arg url "http://127.0.0.1:$HTTP_PORT/stats-nginx?key=$INTEROP_STATS_KEY" \
            '{type: "Nginx", statsUrl: $url, application: "live", key: "stream"}')
        ;;
    *) echo "unknown provider: $PROVIDER" >&2; exit 2 ;;
esac

# NOALBS reads config.json from its working directory.
mkdir "$INTEROP_WORK/noalbs"
jq -n --argjson server "$SERVER" --argjson port "$OBS_PORT" '{
  logToFile: false,
  user: {id: null, name: "interop", passwordHash: null},
  switcher: {
    bitrateSwitcherEnabled: true, onlySwitchWhenStreaming: false,
    instantlySwitchOnRecover: true, autoSwitchNotification: false, retryAttempts: 5,
    triggers: {low: 800, rtt: 1500, offline: 100},
    switchingScenes: {normal: "LIVE", low: "LOW", offline: "BRB"},
    streamServers: [{streamServer: $server, name: "openrtmp", priority: 0,
                     overrideScenes: null, dependsOn: null, enabled: true}]
  },
  software: {type: "Obs", host: "127.0.0.1", password: "unused", port: $port,
             collections: null},
  chat: null,
  optionalScenes: {starting: null, ending: null, privacy: null, refresh: null},
  optionalOptions: {
    twitchTranscodingCheck: false, twitchTranscodingRetries: 5,
    twitchTranscodingDelaySeconds: 15, offlineTimeout: null,
    recordWhileStreaming: false, switchToStartingSceneOnStreamStart: false,
    switchFromStartingSceneToLiveScene: false
  }
}' > "$INTEROP_WORK/noalbs/config.json"

RUN=("$NOALBS")
if [[ -n "${MUSL_LIB_DIR:-}" ]]; then
    RUN=("$MUSL_LIB_DIR/ld-musl-x86_64.so.1" --library-path "$MUSL_LIB_DIR" "$NOALBS")
fi

interop_log "healthy stream, provider $PROVIDER"
publish 2000
interop_wait_live 25
NOALBS_LOG=$(realpath "$ARTIFACTS")/noalbs.log
(cd "$INTEROP_WORK/noalbs" && RUST_LOG=noalbs=debug exec "${RUN[@]}") >"$NOALBS_LOG" 2>&1 &
CHILD_PIDS+=("$!")
wait_scene LIVE 40
switches=$(grep -c '^scene ' "$SCENES")
sleep "$HOLD_S"
if (( $(grep -c '^scene ' "$SCENES") != switches )); then
    echo "FAIL: NOALBS left the live scene of a healthy stream within $HOLD_S s" >&2
    exit 1
fi
echo "NOALBS stayed on LIVE for $HOLD_S s"

interop_log "low bitrate"
kill -9 "$PUBLISHER"
publish 400
wait_scene LOW 60

interop_log "no publisher"
kill -9 "$PUBLISHER"
wait_scene BRB 60

echo "NOALBS OK: $PROVIDER"
