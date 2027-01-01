#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
#
# smoke-test.sh - the release binary as an operator runs it.
#
# Usage: smoke-test.sh [server-binary]
#
# First start (generated API token), the HTTP API from outside the process,
# SIGTERM, a restart on the same database, and startup errors. Unit tests call
# the same code in-process and never see the process lifecycle.

set -euo pipefail

BIN=${1:-target/release/librtmp2-server}
: "${RTMP_PORT:=19350}"
: "${HTTP_PORT:=18080}"
WORK=$(mktemp -d)
BASE="http://127.0.0.1:${HTTP_PORT}"
PID=""
TOKEN=""

cleanup() {
    if [[ -n "$PID" ]]; then kill -9 "$PID" 2>/dev/null || true; fi
    rm -rf "$WORK"
}
trap cleanup EXIT

step() { printf '== %s\n' "$*"; }
fail() {
    printf 'FAIL: %s\n' "$*" >&2
    echo "--- server log ---" >&2
    tail -40 "$WORK/server.log" >&2 2>/dev/null || true
    exit 1
}

cat > "$WORK/server.conf" <<EOF
RTMP_BIND=127.0.0.1:${RTMP_PORT}
HTTP_BIND=127.0.0.1:${HTTP_PORT}
HTTP_RATE_LIMIT_STATS=20
HTTP_MAX_BODY_BYTES=4096
EOF

start() {
    env -u LRTMP2_API_TOKEN LRTMP2_DB="$WORK/server.db" \
        "$BIN" -c "$WORK/server.conf" >"$WORK/server.log" 2>&1 &
    PID=$!
    for _ in $(seq 1 100); do
        if curl -fsS "$BASE/api/v1/health" >/dev/null 2>&1; then return 0; fi
        kill -0 "$PID" 2>/dev/null || fail "the server exited during startup"
        sleep 0.2
    done
    fail "the server did not become healthy"
}

stop() {
    local begin=$SECONDS rc=0
    kill -TERM "$PID"
    for _ in $(seq 1 120); do
        kill -0 "$PID" 2>/dev/null || break
        sleep 0.1
    done
    if kill -0 "$PID" 2>/dev/null; then fail "still running 12 s after SIGTERM"; fi
    wait "$PID" || rc=$?
    PID=""
    [[ "$rc" -eq 0 ]] || fail "exit code $rc after SIGTERM"
    echo "stopped in $((SECONDS - begin)) s"
}

# request <expected-status> <method> <path> [curl args...]; body in $WORK/body
request() {
    local want=$1 method=$2 path=$3 got
    shift 3
    got=$(curl -sS --max-time 10 -o "$WORK/body" -D "$WORK/headers" \
        -w '%{http_code}' -X "$method" "$BASE$path" "$@")
    [[ "$got" == "$want" ]] ||
        fail "$method $path: expected $want, got $got: $(head -c 300 "$WORK/body")"
}
api() {
    local want=$1 method=$2 path=$3
    shift 3
    request "$want" "$method" "$path" -H "Authorization: Bearer $TOKEN" \
        -H "Content-Type: application/json" "$@"
}
# body <jq args...>: the last response must satisfy the filter.
body() {
    jq -e "$@" "$WORK/body" >/dev/null ||
        fail "unexpected body for '$*': $(head -c 300 "$WORK/body")"
}

step "first start generates and prints the API token"
start
TOKEN=$(grep -oE '\b[0-9a-f]{64}\b' "$WORK/server.log" | head -1 || true)
[[ -n "$TOKEN" ]] || fail "no API token in the output of the first start"

step "health"
request 200 GET /api/v1/health
body '. == {"status": "ok"}'
api 200 GET /api/v1/health
body --argjson port "$RTMP_PORT" '.rtmp_port == $port and .rtmps_enabled == false'

step "the API refuses requests without a valid token"
request 401 GET /api/v1/streams
request 401 GET /api/v1/streams -H "Authorization: Bearer wrong"
request 401 POST /api/v1/streams -H "Content-Type: application/json" -d '{"id":"x"}'

step "create a stream"
api 201 POST /api/v1/streams -d '{"id":"smoke","name":"Smoke","app":"live"}'
body '(.publish_key | startswith("live_")) and (.play_key | startswith("play_"))
      and (.stats_key | startswith("sts_"))'
STATS_KEY=$(jq -r .stats_key "$WORK/body")
PUBLISH_KEY=$(jq -r .publish_key "$WORK/body")

step "invalid requests are refused"
api 409 POST /api/v1/streams -d '{"id":"smoke","name":"Smoke","app":"live"}'
api 400 POST /api/v1/streams -d '{"name":"no id"}'
api 400 POST /api/v1/streams -d '{broken'
api 413 POST /api/v1/streams \
    -d "{\"id\":\"big\",\"name\":\"$(head -c 8192 /dev/zero | tr '\0' a)\"}"
api 404 DELETE /api/v1/streams/unknown

step "additional viewer keys"
api 201 POST /api/v1/streams/smoke/players -d '{"name":"second"}'
VIEWER=$(jq -r .id "$WORK/body")
api 200 GET /api/v1/streams/smoke/players
body --arg id "$VIEWER" '[.. | objects | .id?] | index($id) != null'
api 200 DELETE "/api/v1/streams/smoke/players/$VIEWER"

step "public statistics"
request 401 GET /stats
request 200 GET "/stats?key=$STATS_KEY"
grep -qi '^access-control-allow-origin: \*' "$WORK/headers" || fail "/stats has no CORS header"
request 200 GET "/stats-nginx?key=$STATS_KEY"
python3 - "$WORK/body" <<'PY' || fail "/stats-nginx is not the expected XML"
import sys
import xml.etree.ElementTree as ET
root = ET.parse(sys.argv[1]).getroot()
assert root.tag == "rtmp" and root.find("server/application/name") is not None
PY

step "statistics requests over the limit are refused, the API keeps answering"
for _ in $(seq 1 25); do curl -sS -o /dev/null "$BASE/stats?key=$STATS_KEY"; done
request 429 GET "/stats?key=$STATS_KEY"
api 200 GET /api/v1/streams

step "SIGTERM"
stop

step "a restart keeps the stream, its keys and the token"
start
if grep -qF "$TOKEN" "$WORK/server.log"; then fail "the token was printed again"; fi
api 200 GET /api/v1/streams
body '[.. | objects | .id?] | index("smoke") != null'
body --arg key "$PUBLISH_KEY" '[.. | objects | .publish_key?] | index($key) != null'

step "a second server on the same ports exits with an error"
rc=0
LRTMP2_DB="$WORK/second.db" timeout 15 "$BIN" -c "$WORK/server.conf" \
    >"$WORK/second.log" 2>&1 || rc=$?
[[ "$rc" -ne 0 && "$rc" -ne 124 ]] || fail "exit code $rc for a port that is in use"
request 200 GET /api/v1/health

step "delete the stream"
api 200 DELETE /api/v1/streams/smoke
api 200 GET /api/v1/streams
body '[.. | objects | .id?] | index("smoke") == null'
stop

step "TLS without a certificate is refused at startup"
printf 'TLS_ENABLED=true\nTLS_CERT_FILE=\nTLS_KEY_FILE=\n' >> "$WORK/server.conf"
rc=0
LRTMP2_DB="$WORK/server.db" timeout 15 "$BIN" -c "$WORK/server.conf" \
    >"$WORK/tls.log" 2>&1 || rc=$?
[[ "$rc" -ne 0 && "$rc" -ne 124 ]] || fail "exit code $rc for TLS without a certificate"

echo "SMOKE OK"
