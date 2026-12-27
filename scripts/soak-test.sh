#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2026 Alexander Wagner
#
# soak-test.sh - stream for a long time and watch the server.
#
# Usage: soak-test.sh <rtmp|rtmps> <scenario> [server-binary] [artifact-dir]
#
# - steady        2.5 Mbit/s and one viewer, nothing disturbed.
# - high-bitrate  8 Mbit/s and one viewer.
# - reconnect     the publisher is killed every CHURN_S and comes back.
# - viewers       ten viewers join and leave every CHURN_S.
#
# Environment: DURATION_S (3600), SAMPLE_S (30), CHURN_S (45) and
# MAX_RSS_GROWTH_PCT (50).
#
# It fails when the server exits, when the stream is not live at a sample
# (after a reconnect it has 15 s to come back), when the steady publisher or a
# viewer ends early, when a new viewer receives nothing within 15 s, or when
# the server's memory grows by more than the allowed share after the warm-up,
# the first tenth of the run. samples.csv in the artifact directory has the
# whole time series.

set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=interop-lib.sh
# shellcheck disable=SC1091 # resolved relative to the checkout at run time
. "$HERE/interop-lib.sh"

TRANSPORT=${1:?rtmp or rtmps}
SCENARIO=${2:?scenario}
BIN=${3:-target/release/librtmp2-server}
ARTIFACTS=${4:-artifacts/soak-$TRANSPORT-$SCENARIO}
: "${DURATION_S:=3600}" "${SAMPLE_S:=30}" "${CHURN_S:=45}" "${MAX_RSS_GROWTH_PCT:=50}"
for name in DURATION_S SAMPLE_S CHURN_S MAX_RSS_GROWTH_PCT; do
    [[ "${!name}" =~ ^[0-9]+$ ]] || { echo "$name must be a whole number" >&2; exit 2; }
done
KBPS=2500
case "$SCENARIO" in
    steady | reconnect | viewers) ;;
    high-bitrate) KBPS=8000 ;;
    *) echo "unknown scenario: $SCENARIO" >&2; exit 2 ;;
esac

mkdir -p "$ARTIFACTS"
INTEROP_WORK=$(mktemp -d)
CHILD_PIDS=()
cleanup() {
    local rc=$? p
    for p in "${CHILD_PIDS[@]}"; do kill -9 "$p" 2>/dev/null || true; done
    if (( rc != 0 )); then interop_dump; fi
    interop_stop
    tail -c 5000000 "$INTEROP_WORK/server.log" >"$ARTIFACTS/server.log" 2>/dev/null || true
    rm -rf "$INTEROP_WORK"
}
trap cleanup EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }

# The test pattern is encoded once and then looped, so the encoder does not
# take the CPU time that the server needs.
CLIP=$INTEROP_WORK/clip.flv
ffmpeg -hide_banner -loglevel error \
    -f lavfi -i "testsrc2=size=1280x720:rate=30" \
    -f lavfi -i "sine=frequency=1000:sample_rate=48000" \
    -c:v libx264 -preset ultrafast -pix_fmt yuv420p -g 60 -bf 0 \
    -b:v "${KBPS}k" -minrate "${KBPS}k" -maxrate "${KBPS}k" -bufsize "${KBPS}k" \
    -x264-params nal-hrd=cbr -c:a aac -b:a 128k -t 20 -y "$CLIP"

PUBLISHER="" VIEWER="" VIEWS=0 CHURNERS=()
publish() {
    ffmpeg -hide_banner -loglevel warning -re -stream_loop -1 -i "$CLIP" -c copy \
        -f flv "$(interop_url "$TRANSPORT" publish)" >>"$ARTIFACTS/publisher.log" 2>&1 &
    PUBLISHER=$!
    CHILD_PIDS+=("$PUBLISHER")
}
# view [url]
view() {
    # bash knows the process id only after the start, so the progress file
    # has a number of its own.
    VIEWS=$((VIEWS + 1))
    ffmpeg -hide_banner -loglevel error -i "${1:-$(interop_url "$TRANSPORT" play)}" \
        -c copy -progress "$INTEROP_WORK/view.$VIEWS" -f null - >>"$ARTIFACTS/viewers.log" 2>&1 &
    VIEWER=$!
    CHILD_PIDS+=("$VIEWER")
}
# The last $1 viewers have to receive media within 15 s and still run.
wait_viewers() {
    local count=$1 deadline=$((SECONDS + 15)) n receiving
    while :; do
        receiving=0
        for ((n = VIEWS - count + 1; n <= VIEWS; n++)); do
            if grep -qs '^out_time_us=[1-9]' "$INTEROP_WORK/view.$n"; then receiving=$((receiving + 1)); fi
        done
        if (( receiving == count )); then break; fi
        if (( SECONDS >= deadline )); then fail "only $receiving of $count viewers receive media"; fi
        sleep 0.5
    done
    for n in "${CHILD_PIDS[@]: -count}"; do
        kill -0 "$n" 2>/dev/null || fail "a viewer ended early"
    done
}
stop_child() {
    local pid=$1
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
}

interop_start "$BIN" "$INTEROP_WORK"
publish
interop_wait_live 30
if [[ "$SCENARIO" != viewers && "$SCENARIO" != reconnect ]]; then view; wait_viewers 1; fi
STEADY_VIEWER=$VIEWER

# The server admits five viewers per play key, so each of the ten has its own.
VIEWER_KEY=play_soak_viewer_key_0000000000000
VIEWER_URL=$(interop_url "$TRANSPORT" play)
VIEWER_URL=${VIEWER_URL%/*}/$VIEWER_KEY
if [[ "$SCENARIO" == viewers ]]; then
    for i in $(seq 1 10); do
        curl -fsS -X POST "http://127.0.0.1:$HTTP_PORT/api/v1/streams/$INTEROP_STREAM_ID/players" \
            -H "Authorization: Bearer $INTEROP_API_TOKEN" -H "Content-Type: application/json" \
            -d "{\"name\":\"soak $i\",\"play_key\":\"$VIEWER_KEY$i\"}" >/dev/null
    done
fi

CSV=$ARTIFACTS/samples.csv
echo "seconds,live,rss_kb,threads,fds,players,bitrate_kbps" >"$CSV"
start=$SECONDS
next_churn=$((SECONDS + CHURN_S))
baseline=0 max_rss=0 churns=0 samples=0
warmup=$((DURATION_S / 10))

while (( SECONDS - start < DURATION_S )); do
    sleep "$SAMPLE_S"
    if [[ "$SCENARIO" == reconnect ]] && (( SECONDS >= next_churn )); then
        stop_child "$PUBLISHER"
        # Longer than the statistics keep the old session.
        sleep 2
        publish
        interop_wait_live 15 || fail "the publisher did not come back"
        churns=$((churns + 1)) next_churn=$((SECONDS + CHURN_S))
    elif [[ "$SCENARIO" == viewers ]] && (( SECONDS >= next_churn )); then
        for p in "${CHURNERS[@]}"; do
            kill -0 "$p" 2>/dev/null || fail "a viewer ended early"
            stop_child "$p"
        done
        CHURNERS=()
        rm -f "$INTEROP_WORK"/view.*
        for i in $(seq 1 10); do view "$VIEWER_URL$i"; CHURNERS+=("$VIEWER"); done
        churns=$((churns + 1)) next_churn=$((SECONDS + CHURN_S))
        # Only running processes stay in the cleanup list.
        CHILD_PIDS=("$PUBLISHER" "${CHURNERS[@]}")
        wait_viewers 10
    fi

    kill -0 "$INTEROP_PID" 2>/dev/null || fail "the server is gone"
    kill -0 "$PUBLISHER" 2>/dev/null || fail "the publisher ended early"
    if [[ -n "$STEADY_VIEWER" ]] && ! kill -0 "$STEADY_VIEWER" 2>/dev/null; then
        fail "the viewer ended early"
    fi
    stats=$(interop_stats)
    live=$(jq -r '.summary.publishers // 0' <<<"${stats:-null}")
    rss=$(awk '/^VmRSS/ {print $2}' "/proc/$INTEROP_PID/status")
    elapsed=$((SECONDS - start))
    fds=("/proc/$INTEROP_PID/fd/"*)
    echo "$elapsed,${live:-0},$rss,$(awk '/^Threads/ {print $2}' "/proc/$INTEROP_PID/status"),${#fds[@]},$(jq -r '.summary.players // 0' <<<"${stats:-null}"),$(jq -r '.streams[0].bitrate_kbps // 0' <<<"${stats:-null}")" >>"$CSV"
    samples=$((samples + 1))
    [[ "$live" == 1 ]] || fail "the stream is not live after $elapsed s"
    if (( elapsed <= warmup )) || (( baseline == 0 )); then
        if (( rss > baseline )); then baseline=$rss; fi
    elif (( rss > max_rss )); then
        max_rss=$rss
    fi
done

echo "samples=$samples churns=$churns rss after warm-up=${baseline} kB, highest later=${max_rss} kB"
if (( max_rss * 100 > baseline * (100 + MAX_RSS_GROWTH_PCT) )); then
    fail "the server's memory grew by more than ${MAX_RSS_GROWTH_PCT} %"
fi
if [[ "$SCENARIO" == reconnect || "$SCENARIO" == viewers ]] && (( churns == 0 )); then
    fail "the run was too short for a single round"
fi
echo "SOAK OK: $TRANSPORT $SCENARIO"
