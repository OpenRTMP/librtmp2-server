#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
#
# media-outputs-check.sh - recording, HLS, push relay and exec hooks with a
# real publisher and a real FFmpeg (docs/media-outputs.md).
#
# Usage: media-outputs-check.sh <fmp4|mpegts> [server-binary] [artifact-dir]

set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=interop-lib.sh
# shellcheck disable=SC1091 # resolved relative to the checkout at run time
. "$HERE/interop-lib.sh"

SEGMENTS=${1:?fmp4 or mpegts}
BIN=${2:-target/release/librtmp2-server}
ARTIFACTS=${3:-artifacts/media-outputs-$SEGMENTS}
: "${PUSH_PORT:=19352}"
mkdir -p "$ARTIFACTS"
INTEROP_WORK=$(mktemp -d)
CHILD_PIDS=()

cleanup() {
    local rc=$? p
    for p in "${CHILD_PIDS[@]}"; do kill -9 "$p" 2>/dev/null || true; done
    if (( rc != 0 )); then
        interop_dump
        find "$INTEROP_WORK" -type f -size +0 | sort | head -40
    fi
    interop_stop
    cp "$INTEROP_WORK/server.log" "$INTEROP_WORK/server.conf" "$ARTIFACTS/" 2>/dev/null || true
    rm -rf "$INTEROP_WORK"
}
trap cleanup EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }

HOOKS="$INTEROP_WORK/hooks.log"
printf '#!/bin/sh\necho "$OPENRTMP_EVENT $OPENRTMP_STREAM_ID $OPENRTMP_APP" >> "%s"\n' \
    "$HOOKS" > "$INTEROP_WORK/hook.sh"
chmod +x "$INTEROP_WORK/hook.sh"
# shellcheck disable=SC2034 # read by interop-lib.sh
INTEROP_EXTRA_CONF="MEDIA_RECORDING_ENABLED=true
MEDIA_RECORDING_PATH=$INTEROP_WORK/recordings
MEDIA_HLS_ENABLED=true
MEDIA_HLS_PATH=$INTEROP_WORK/hls
MEDIA_HLS_TIME_SECS=2
MEDIA_HLS_SEGMENT_TYPE=$SEGMENTS
MEDIA_PUSH_TARGETS=rtmp://127.0.0.1:$PUSH_PORT/live/{stream_id};other|rtmp://127.0.0.1:1/live/x
MEDIA_EXEC_PUBLISH=$INTEROP_WORK/hook.sh
MEDIA_EXEC_PUBLISH_DONE=$INTEROP_WORK/hook.sh"
interop_start "$BIN" "$INTEROP_WORK"

# The upstream of the push relay.
timeout -k 5 60 ffmpeg -hide_banner -loglevel warning -listen 1 \
    -i "rtmp://127.0.0.1:$PUSH_PORT/live/interop" -c copy -y -f flv "$ARTIFACTS/pushed.flv" \
    >"$ARTIFACTS/upstream.log" 2>&1 &
CHILD_PIDS+=("$!")
UPSTREAM=$!
sleep 1

ffmpeg -hide_banner -loglevel warning -re \
    -f lavfi -i "testsrc2=size=640x360:rate=30" \
    -f lavfi -i "sine=frequency=1000:sample_rate=48000" \
    -c:v libx264 -preset ultrafast -tune zerolatency -pix_fmt yuv420p -g 30 \
    -b:v 1000k -c:a aac -b:a 128k -t 20 -f flv "$(interop_url rtmp publish)" \
    >"$ARTIFACTS/publisher.log" 2>&1 &
CHILD_PIDS+=("$!")
PUBLISHER=$!
interop_wait_live 20

BASE="http://127.0.0.1:$HTTP_PORT/hls/$INTEROP_STREAM_ID"
PLAYLIST="$BASE/index.m3u8?key=$INTEROP_PLAY_KEY"
# -L: the playlist URL redirects to the running session.
status() { curl -sL -o /dev/null -w '%{http_code}' "$@"; }

interop_log "HLS while live ($SEGMENTS)"
for _ in $(seq 1 30); do
    [[ $(status "$PLAYLIST") == 200 ]] && break
    sleep 0.5
done
[[ $(status "$PLAYLIST") == 200 ]] || fail "no playlist within 15 s"
curl -fsSL "$PLAYLIST" | tee "$ARTIFACTS/index.m3u8"
timeout 30 ffmpeg -hide_banner -loglevel warning -i "$PLAYLIST" -t 5 -c copy \
    -y -f flv "$ARTIFACTS/hls.flv" >"$ARTIFACTS/hls-player.log" 2>&1 || true
interop_assert_media "$ARTIFACTS/hls.flv" 100

interop_log "HLS needs the stream's play key and stays in its directory"
for url in "$BASE/index.m3u8" "$BASE/index.m3u8?key=wrong" "$BASE/index.m3u8?key=$INTEROP_PUB_KEY"; do
    code=$(status "$url")
    [[ "$code" == 401 || "$code" == 403 || "$code" == 404 ]] || fail "$code for ${url/$INTEROP_PUB_KEY/<publish key>}"
done
code=$(status --path-as-is "$BASE/../../server.conf?key=$INTEROP_PLAY_KEY")
[[ "$code" == 4* ]] || fail "$code for a path outside the HLS directory"
code=$(status --path-as-is "$BASE/..%2f..%2fserver.conf?key=$INTEROP_PLAY_KEY")
[[ "$code" == 4* ]] || fail "$code for an encoded path outside the HLS directory"

grep -qx "publish interop live" "$HOOKS" || fail "the publish hook did not run"

wait "$PUBLISHER" || fail "the publisher failed"
interop_log "push relay"
wait "$UPSTREAM" || true
interop_assert_media "$ARTIFACTS/pushed.flv" 400

interop_log "recording"
RECORDINGS=("$INTEROP_WORK/recordings/interop/"*.flv)
(( ${#RECORDINGS[@]} == 1 )) || fail "${#RECORDINGS[@]} recordings for one session"
cp "${RECORDINGS[0]}" "$ARTIFACTS/recording.flv"
# All 600 frames: recording starts with the session, not with a later keyframe.
interop_assert_media "$ARTIFACTS/recording.flv" 595
ffmpeg -v error -xerror -i "$ARTIFACTS/recording.flv" -f null - || fail "the recording does not decode"

for _ in $(seq 1 20); do
    grep -qx "publish_done interop live" "$HOOKS" && break
    sleep 0.5
done
[[ $(cat "$HOOKS") == $'publish interop live\npublish_done interop live' ]] ||
    fail "unexpected hook calls: $(cat "$HOOKS")"

echo "MEDIA OUTPUTS OK: $SEGMENTS"
