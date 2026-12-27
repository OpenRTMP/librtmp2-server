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
# (after a reconnect it has 15 s to come back), when the steady publisher or
# viewer ends early, or when the server's memory grows by more than the
# allowed share after the warm-up, the first tenth of the run. samples.csv in
# the artifact directory has the whole time series.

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

PUBLISHER="" VIEWER="" CHURNERS=()
publish() {
    ffmpeg -hide_banner -loglevel warning -re -stream_loop -1 -i "$CLIP" -c copy \
        -f flv "$(interop_url "$TRANSPORT" publish)" >>"$ARTIFACTS/publisher.log" 2>&1 &
    PUBLISHER=$!
    CHILD_PIDS+=("$PUBLISHER")
}
view() {
    ffmpeg -hide_banner -loglevel error -i "$(interop_url "$TRANSPORT" play)" \
        -c copy -f null - >>"$ARTIFACTS/viewers.log" 2>&1 &
    VIEWER=$!
    CHILD_PIDS+=("$VIEWER")
}
stop_child() {
    local pid=$1
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
}

interop_start "$BIN" "$INTEROP_WORK"
publish
interop_wait_live 30
if [[ "$SCENARIO" != viewers && "$SCENARIO" != reconnect ]]; then view; fi
STEADY_VIEWER=$VIEWER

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
        for p in "${CHURNERS[@]}"; do stop_child "$p"; done
        CHURNERS=()
        for _ in $(seq 1 10); do view; CHURNERS+=("$VIEWER"); done
        churns=$((churns + 1)) next_churn=$((SECONDS + CHURN_S))
        # Only running processes stay in the cleanup list.
        CHILD_PIDS=("$PUBLISHER" "${CHURNERS[@]}")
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
