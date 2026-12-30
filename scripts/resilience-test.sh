#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2026 Alexander Wagner
#
# resilience-test.sh - bad networks and clients that disappear.
#
# Usage: resilience-test.sh <scenario> [server-binary] [artifact-dir]
#
# - packet-loss       10 % of the packets are lost in both directions; the
#                     stream stays live and a viewer records media.
# - publisher-killed  the publisher dies and comes back with the same key.
# - publisher-gone    the publisher's network vanishes without a FIN or RST; a
#                     reconnect takes the stream over at once, and without one
#                     the server ends the session.
# - stalled-viewer    one viewer stops reading; the publisher and a second
#                     viewer are not affected.
#
# packet-loss and publisher-gone need iptables (root or passwordless sudo).

set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=interop-lib.sh
# shellcheck disable=SC1091 # resolved relative to the checkout at run time
. "$HERE/interop-lib.sh"

SCENARIO=${1:?scenario}
BIN=${2:-target/release/librtmp2-server}
ARTIFACTS=${3:-artifacts/resilience-$SCENARIO}
mkdir -p "$ARTIFACTS"
INTEROP_WORK=$(mktemp -d)
CHILD_PIDS=()
RULES=()

as_root() { if [[ $(id -u) -eq 0 ]]; then "$@"; else sudo -n "$@"; fi; }

# drop <iptables match...>: discard matching loopback packets until cleanup.
drop() {
    as_root iptables -I INPUT -i lo -p tcp "$@" -j DROP
    RULES+=("-i lo -p tcp $* -j DROP")
}
undrop() {
    local rule
    for rule in "${RULES[@]}"; do
        # shellcheck disable=SC2086 # a rule is a list of words
        as_root iptables -D INPUT $rule || true
    done
    RULES=()
}

cleanup() {
    local rc=$? p
    undrop
    for p in "${CHILD_PIDS[@]}"; do
        # `timeout` cannot end a stopped viewer any more once it is gone.
        pkill -KILL -P "$p" 2>/dev/null || true
        kill -9 "$p" 2>/dev/null || true
    done
    if (( rc != 0 )); then interop_dump; fi
    interop_stop
    cp "$INTEROP_WORK/server.log" "$INTEROP_WORK/server.conf" "$ARTIFACTS/" 2>/dev/null || true
    rm -rf "$INTEROP_WORK"
}
trap cleanup EXIT

SPAWN_PID=""
publish() { # <name> <seconds>
    local name=$1 seconds=$2
    ffmpeg -hide_banner -loglevel warning -re \
        -f lavfi -i "testsrc2=size=1280x720:rate=30" \
        -f lavfi -i "sine=frequency=1000:sample_rate=48000" \
        -c:v libx264 -preset ultrafast -tune zerolatency -pix_fmt yuv420p -g 60 \
        -b:v 2000k -maxrate 2000k -bufsize 4000k -c:a aac -b:a 128k \
        -t "$seconds" -f flv "$(interop_url rtmp publish)" >"$ARTIFACTS/$name.log" 2>&1 &
    SPAWN_PID=$!
    CHILD_PIDS+=("$SPAWN_PID")
}
view() { # <name> <seconds of media>
    local name=$1 seconds=$2
    timeout -k 5 60 ffmpeg -hide_banner -loglevel warning \
        -i "$(interop_url rtmp play)" -t "$seconds" -c copy -y -f flv "$ARTIFACTS/$name.flv" \
        >"$ARTIFACTS/$name.log" 2>&1 &
    SPAWN_PID=$!
    CHILD_PIDS+=("$SPAWN_PID")
}

wait_offline() {
    local deadline=$((SECONDS + $1)) begin=$SECONDS
    while (( SECONDS < deadline )); do
        if interop_stats | jq -e '(.summary.publishers // 0) == 0' >/dev/null 2>&1; then
            echo "publisher session ended after $((SECONDS - begin)) s"
            return 0
        fi
        sleep 1
    done
    echo "FAIL: the publisher session still exists after ${1} s" >&2
    return 1
}

packet_loss() {
    # Matched on both ports: the publisher's data and the server's
    # acknowledgements and relayed media all get lost.
    drop --dport "$RTMP_PORT" -m statistic --mode random --probability 0.1
    drop --sport "$RTMP_PORT" -m statistic --mode random --probability 0.1
    publish publisher 45
    interop_wait_live 25
    view viewer 15
    local viewer=$SPAWN_PID
    interop_assert_publisher 500 15 3
    wait "$viewer" || true
    interop_assert_media "$ARTIFACTS/viewer.flv" 300
    local dropped
    dropped=$(as_root iptables -L INPUT -v -n -x | awk '/statistic/ {n += $1} END {print n + 0}')
    echo "packets dropped: $dropped"
    (( dropped > 0 )) || { echo "FAIL: no packet was dropped" >&2; return 1; }
}

publisher_killed() {
    local i
    for i in 1 2 3; do
        interop_log "publisher $i"
        publish "publisher-$i" 30
        interop_wait_live 25
        interop_assert_publisher 300 4 3
        kill -9 "$SPAWN_PID"
        if (( i == 2 )); then sleep 0.2; else wait_offline 10; fi
    done
    publish publisher-last 30
    interop_wait_live 25
    view viewer 5
    wait "$SPAWN_PID" || true
    interop_assert_media "$ARTIFACTS/viewer.flv" 100
}

# lose_publisher: discard all packets of the newest publisher connection.
lose_publisher() {
    local port
    port=$(sed -n 's/.*publisher connected from 127\.0\.0\.1:\([0-9]*\).*/\1/p' \
        "$INTEROP_WORK/server.log" | tail -1)
    [[ -n "$port" ]] || { echo "FAIL: no connection of the publisher found" >&2; return 1; }
    interop_log "network of the publisher (port $port) is gone"
    drop --sport "$port"
    drop --dport "$port"
}

publisher_gone() {
    publish publisher 120
    interop_wait_live 25
    lose_publisher
    sleep 1
    # One attempt: a refused publish ends ffmpeg.
    publish publisher-2 120
    local second=$SPAWN_PID
    sleep 4
    kill -0 "$second" 2>/dev/null || { echo "FAIL: the reconnect was refused" >&2; return 1; }
    interop_assert_publisher 500 5 3
    lose_publisher
    wait_offline 60
    publish publisher-3 30
    interop_wait_live 25
    interop_assert_publisher 500 5 3
}

stalled_viewer() {
    publish publisher 60
    interop_wait_live 25
    view stalled 60
    local stalled=$SPAWN_PID rss_before rss_after
    interop_assert_players 1 2000 5
    rss_before=$(awk '/VmRSS/ {print $2}' "/proc/$INTEROP_PID/status")
    # The process behind `timeout` holds the socket.
    pkill -STOP -P "$stalled"
    view viewer 20
    local viewer=$SPAWN_PID
    interop_assert_publisher 500 20 3
    wait "$viewer" || true
    interop_assert_media "$ARTIFACTS/viewer.flv" 500
    rss_after=$(awk '/VmRSS/ {print $2}' "/proc/$INTEROP_PID/status")
    echo "server RSS: $rss_before kB before, $rss_after kB after the stall"
    # 20 s of a 2 Mbit/s stream are 5 MB; the relay queue is limited to 8 MB.
    (( rss_after < rss_before + 32768 )) || { echo "FAIL: server memory grew" >&2; return 1; }
    pkill -KILL -P "$stalled" || true
}

interop_start "$BIN" "$INTEROP_WORK"
case "$SCENARIO" in
    packet-loss) packet_loss ;;
    publisher-killed) publisher_killed ;;
    publisher-gone) publisher_gone ;;
    stalled-viewer) stalled_viewer ;;
    *) echo "unknown scenario: $SCENARIO" >&2; exit 2 ;;
esac
echo "RESILIENCE OK: $SCENARIO"
