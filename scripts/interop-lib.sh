#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
#
# interop-lib.sh - shared helpers for the RTMP/RTMPS interop matrix.
#
# Sourced by interop-cell.sh. It owns the server lifecycle of one cell: a
# fresh database, a self-signed certificate, the stream with known keys, and
# the assertions read from the server's own stats API.
#
# Every cell runs on its own runner, so the fixed ports cannot collide in CI.
# Locally, override them (RTMP_PORT=... RTMPS_PORT=... HTTP_PORT=...).
#
# INTEROP_EXTRA_CONF: extra lines for the server's config file (media outputs,
# limits), set by the caller before interop_start.

: "${RTMP_PORT:=19350}"
: "${RTMPS_PORT:=19351}"
: "${HTTP_PORT:=18080}"

INTEROP_APP="live"
INTEROP_STREAM_ID="interop"
# 64 hex chars, like a generated token. Seeded from the environment because
# the .env loader deliberately ignores LRTMP2_API_TOKEN in a file.
INTEROP_API_TOKEN="0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
# 32-63 chars, alphanumeric plus . _ -, starting alphanumeric (keygen rules).
INTEROP_PUB_KEY="live_interop_publish_key_000000000000"
INTEROP_PLAY_KEY="play_interop_play_key_000000000000"
INTEROP_STATS_KEY="sts_interop_stats_key_00000000000"
INTEROP_UNKNOWN_KEY="live_interop_unknown_key_0000000000"

INTEROP_PID=""

interop_log() { printf '== %s ==\n' "$*"; }

# interop_url <rtmp|rtmps> <publish|play|unknown>
interop_url() {
    local transport=$1 kind=$2 port key
    case "$transport" in
        rtmp) port=$RTMP_PORT ;;
        rtmps) port=$RTMPS_PORT ;;
        *) echo "unknown transport: $transport" >&2; return 2 ;;
    esac
    case "$kind" in
        publish) key=$INTEROP_PUB_KEY ;;
        play) key=$INTEROP_PLAY_KEY ;;
        unknown) key=$INTEROP_UNKNOWN_KEY ;;
        *) echo "unknown kind: $kind" >&2; return 2 ;;
    esac
    printf '%s://127.0.0.1:%s/%s/%s' "$transport" "$port" "$INTEROP_APP" "$key"
}

# interop_start <server-binary> <workdir>
interop_start() {
    local bin=$1 work=$2
    # A leftover server from an earlier run would answer the health check and
    # make this cell assert against the wrong database.
    if curl -fsS --max-time 1 "http://127.0.0.1:${HTTP_PORT}/api/v1/health" >/dev/null 2>&1; then
        echo "another server already answers on 127.0.0.1:${HTTP_PORT}" >&2
        return 1
    fi
    mkdir -p "$work/tls"
    if [[ ! -s "$work/tls/cert.pem" ]]; then
        # A local CA signs the server certificate: clients that verify TLS
        # (OBS does) can be made to trust this CA, a bare self-signed cert
        # cannot.
        openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
            -keyout "$work/tls/ca.key" -out "$work/tls/ca.pem" \
            -subj "/CN=librtmp2 interop CA" 2>/dev/null
        openssl req -newkey rsa:2048 -nodes \
            -keyout "$work/tls/key.pem" -out "$work/tls/server.csr" \
            -subj "/CN=localhost" 2>/dev/null
        openssl x509 -req -in "$work/tls/server.csr" \
            -CA "$work/tls/ca.pem" -CAkey "$work/tls/ca.key" -CAcreateserial \
            -days 1 -out "$work/tls/cert.pem" \
            -extfile <(printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n') 2>/dev/null
    fi
    cat > "$work/server.conf" <<EOF
RTMP_BIND=127.0.0.1:${RTMP_PORT}
RTMPS_BIND=127.0.0.1:${RTMPS_PORT}
HTTP_BIND=127.0.0.1:${HTTP_PORT}
TLS_ENABLED=true
TLS_CERT_FILE=${work}/tls/cert.pem
TLS_KEY_FILE=${work}/tls/key.pem
${INTEROP_EXTRA_CONF:-}
EOF
    LRTMP2_DB="$work/server.db" LRTMP2_API_TOKEN="$INTEROP_API_TOKEN" \
        "$bin" -c "$work/server.conf" >"$work/server.log" 2>&1 &
    INTEROP_PID=$!
    echo "$INTEROP_PID" > "$work/server.pid"
    interop_wait_health 30 || return 1
    interop_create_stream || return 1
}

interop_stop() {
    if [[ -n "${INTEROP_PID:-}" ]] && kill -0 "$INTEROP_PID" 2>/dev/null; then
        kill "$INTEROP_PID" 2>/dev/null || true
        # A wedged server must never hang the cell's cleanup.
        for _ in $(seq 1 50); do
            kill -0 "$INTEROP_PID" 2>/dev/null || break
            sleep 0.2
        done
        kill -9 "$INTEROP_PID" 2>/dev/null || true
        wait "$INTEROP_PID" 2>/dev/null || true
    fi
    INTEROP_PID=""
}

interop_wait_health() {
    local timeout=$1 deadline=$((SECONDS + $1))
    while (( SECONDS < deadline )); do
        if curl -fsS "http://127.0.0.1:${HTTP_PORT}/api/v1/health" >/dev/null 2>&1; then
            return 0
        fi
        if ! kill -0 "$INTEROP_PID" 2>/dev/null; then
            echo "server exited during startup" >&2
            tail -40 "${INTEROP_WORK:-.}/server.log" 2>/dev/null || true
            return 1
        fi
        sleep 0.2
    done
    echo "server did not become healthy within ${timeout}s" >&2
    return 1
}

interop_create_stream() {
    curl -fsS -X POST "http://127.0.0.1:${HTTP_PORT}/api/v1/streams" \
        -H "Authorization: Bearer $INTEROP_API_TOKEN" \
        -H "Content-Type: application/json" \
        -d "{\"id\":\"$INTEROP_STREAM_ID\",\"name\":\"Interop\",\"app\":\"$INTEROP_APP\",\"publish_key\":\"$INTEROP_PUB_KEY\",\"play_key\":\"$INTEROP_PLAY_KEY\",\"stats_key\":\"$INTEROP_STATS_KEY\"}" \
        >/dev/null
}

# Full stats for the stream (Bearer token). Empty output when the request
# fails, so callers can tell "no answer" from "no publisher".
interop_stats() {
    curl -fsS --max-time 5 \
        "http://127.0.0.1:${HTTP_PORT}/api/v1/streams/${INTEROP_STREAM_ID}/stats" \
        -H "Authorization: Bearer $INTEROP_API_TOKEN" 2>/dev/null || true
}

# Public stats, key-protected: what a stream owner sees.
interop_public_stats() {
    curl -fsS --max-time 5 \
        "http://127.0.0.1:${HTTP_PORT}/stats?key=${INTEROP_STATS_KEY}" 2>/dev/null || true
}

# interop_wait_live <timeout>: a publisher is connected and has sent bytes.
interop_wait_live() {
    local deadline=$((SECONDS + $1)) s
    while (( SECONDS < deadline )); do
        s=$(interop_stats)
        if [[ -n "$s" ]] && jq -e \
            '(.summary.publishers // 0) >= 1 and ((.streams[0].bytes_in // 0) > 0)' \
            >/dev/null 2>&1 <<<"$s"; then
            return 0
        fi
        sleep 1
    done
    echo "no live publisher appeared within ${1}s" >&2
    return 1
}

# interop_assert_publisher <min-kbps> <seconds> [max-misses]
# Samples for <seconds> while the publisher runs: it must stay live and its
# measured bitrate must reach <min-kbps> at least once. With <max-misses> it
# fails as soon as more samples in a row show no publisher or no new bytes, and
# the last sample has to show both.
interop_assert_publisher() {
    local min_kbps=$1 seconds=$2 max_misses=${3:-}
    local deadline=$((SECONDS + seconds))
    local samples=0 live=0 above=0 max_kbps=0 max_bytes=0 codec="" audio="" s k b c a
    local misses=0 last_bytes=-1
    while (( SECONDS < deadline )) || [[ -n "$max_misses" && "$misses" != 0 ]]; do
        s=$(interop_stats)
        samples=$((samples + 1)) misses=$((misses + 1))
        if [[ -n "$s" ]] && jq -e '(.summary.publishers // 0) >= 1' \
            >/dev/null 2>&1 <<<"$s"; then
            live=$((live + 1))
            k=$(jq -r '.streams[0].bitrate_kbps // 0' <<<"$s")
            b=$(jq -r '.streams[0].bytes_in // 0' <<<"$s")
            c=$(jq -r '.streams[0].video.codec // ""' <<<"$s")
            a=$(jq -r '.streams[0].audio.codec // ""' <<<"$s")
            if [[ -n "$c" ]]; then codec=$c; fi
            if [[ -n "$a" ]]; then audio=$a; fi
            max_kbps=$(awk -v x="$max_kbps" -v y="$k" 'BEGIN { print (y > x) ? y : x }')
            if (( b > max_bytes )); then max_bytes=$b; fi
            if (( b != last_bytes )); then misses=0 last_bytes=$b; fi
            if awk -v k="$k" -v m="$min_kbps" 'BEGIN { exit !(k >= m) }'; then
                above=$((above + 1))
            fi
        fi
        if [[ -n "$max_misses" ]] && (( misses > max_misses )); then
            echo "FAIL: the publisher sent nothing for $misses samples in a row" >&2
            return 1
        fi
        sleep 1
    done
    printf 'publisher: samples=%d live=%d above_min=%d max_kbps=%.1f max_bytes=%d video=%s audio=%s\n' \
        "$samples" "$live" "$above" "$max_kbps" "$max_bytes" "${codec:-none}" "${audio:-none}"
    (( live > 0 )) || { echo "FAIL: the server never saw an active publisher" >&2; return 1; }
    (( above > 0 )) || { echo "FAIL: measured bitrate never reached ${min_kbps} kbit/s" >&2; return 1; }
    [[ -n "$codec" ]] || { echo "FAIL: no video codec was detected" >&2; return 1; }
    # shellcheck disable=SC2034 # read by interop-cell.sh, which sources this file
    INTEROP_CODEC=$codec
    return 0
}

# interop_assert_rejected <seconds>: no publisher or player may appear, and
# the server log must show that a publish attempt was actually rejected (a
# client that never connected must not look green).
interop_assert_rejected() {
    local deadline=$((SECONDS + $1)) s
    while (( SECONDS < deadline )); do
        s=$(interop_stats)
        if [[ -n "$s" ]] && jq -e \
            '(.summary.publishers // 0) > 0 or (.summary.players // 0) > 0' \
            >/dev/null 2>&1 <<<"$s"; then
            echo "FAIL: the server accepted a client it should have rejected:" >&2
            jq -c '.' <<<"$s" >&2
            return 1
        fi
        sleep 1
    done
    if ! grep -q 'publish rejected' "${INTEROP_WORK}/server.log" 2>/dev/null; then
        echo "FAIL: no rejected publish attempt reached the server" >&2
        return 1
    fi
    echo "server rejected the publish attempt and kept no session"
    return 0
}

# interop_assert_players <count> <min-bytes> <seconds>
# At least one sample must show <count> players that have each received
# <min-bytes>.
interop_assert_players() {
    local count=$1 min_bytes=$2 seconds=$3
    local deadline=$((SECONDS + seconds)) ok=0 seen=0 s=""
    while (( SECONDS < deadline )); do
        s=$(interop_stats)
        if [[ -n "$s" ]] && jq -e --argjson n "$count" --argjson mb "$min_bytes" \
            '(.players | length) >= $n and ([.players[].bytes_out] | min) >= $mb' \
            >/dev/null 2>&1 <<<"$s"; then
            ok=1
        fi
        if [[ -n "$s" ]]; then seen=$((seen + 1)); fi
        sleep 1
    done
    if (( ok == 0 )); then
        echo "FAIL: never saw ${count} player(s) with at least ${min_bytes} bytes each (samples=$seen)" >&2
        jq -c '.players' <<<"${s:-null}" >&2 2>/dev/null || true
        return 1
    fi
    return 0
}

# wait_or_kill <pid> <seconds>: reap a client that may retry forever (OBS
# reconnects) instead of hanging the cell.
wait_or_kill() {
    local pid=$1 secs=$2 i
    for (( i = 0; i < secs * 2; i++ )); do
        if ! kill -0 "$pid" 2>/dev/null; then return 0; fi
        sleep 0.5
    done
    kill -9 "$pid" 2>/dev/null || true
}

# interop_assert_media <file> <min-video-packets>: the player really received
# and could demux media, not just a handshake.
interop_assert_media() {
    local file=$1 min_packets=$2 packets
    if [[ ! -s "$file" ]]; then
        echo "FAIL: player wrote no data to $file" >&2
        return 1
    fi
    packets=$(ffprobe -v error -count_packets -select_streams v:0 \
        -show_entries stream=nb_read_packets -of csv=p=0 "$file" 2>/dev/null | head -1 || true)
    packets=${packets:-0}
    echo "player output: $file ($(stat -c %s "$file") bytes, ${packets} video packets)"
    (( packets >= min_packets )) || {
        echo "FAIL: ${packets} video packets < ${min_packets}" >&2
        return 1
    }
    return 0
}

# interop_trust_ca <ca.pem>: OBS verifies the RTMPS certificate against
# /etc/ssl/certs, so the test CA must be in the system store. Needs root or
# passwordless sudo (GitHub runners have the latter). interop_untrust_ca
# removes it again.
INTEROP_TRUSTED_CA=""
interop_trust_ca() {
    local ca=$1 dest=/usr/local/share/ca-certificates/librtmp2-interop.crt
    if [[ $(id -u) -eq 0 ]]; then
        cp "$ca" "$dest"
        update-ca-certificates >/dev/null
    elif sudo -n true 2>/dev/null; then
        sudo cp "$ca" "$dest"
        sudo update-ca-certificates >/dev/null
    else
        echo "needs root or passwordless sudo to trust the test CA" >&2
        return 1
    fi
    INTEROP_TRUSTED_CA=$dest
}

interop_untrust_ca() {
    [[ -n "$INTEROP_TRUSTED_CA" ]] || return 0
    if [[ $(id -u) -eq 0 ]]; then
        rm -f "$INTEROP_TRUSTED_CA"
        update-ca-certificates >/dev/null
    elif sudo -n true 2>/dev/null; then
        sudo rm -f "$INTEROP_TRUSTED_CA"
        sudo update-ca-certificates >/dev/null
    fi
    INTEROP_TRUSTED_CA=""
}

# interop_dump: everything needed to diagnose a red cell.
interop_dump() {
    local work=${INTEROP_WORK:-.}
    echo "--- server log (tail) ---"
    tail -100 "$work/server.log" 2>/dev/null || true
    echo "--- stream stats ---"
    interop_stats || true
    echo "--- public stats ---"
    interop_public_stats || true
}
