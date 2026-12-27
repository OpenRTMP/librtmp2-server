#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2026 Alexander Wagner
#
# conformance-check.sh - rtmp-conformance.py against a fresh server.
#
# Usage: conformance-check.sh [server-binary]

set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=interop-lib.sh
# shellcheck disable=SC1091 # resolved relative to the checkout at run time
. "$HERE/interop-lib.sh"

BIN=${1:-target/release/librtmp2-server}
INTEROP_WORK=$(mktemp -d)
trap 'interop_stop; rm -rf "$INTEROP_WORK"' EXIT

# shellcheck disable=SC2034 # read by interop-lib.sh
INTEROP_EXTRA_CONF="RTMP_IDLE_TIMEOUT_SECS=5
HTTP_RATE_LIMIT_DEFAULT=600"
interop_start "$BIN" "$INTEROP_WORK"

if ! python3 "$HERE/rtmp-conformance.py" \
    --rtmp "127.0.0.1:$RTMP_PORT" --http "127.0.0.1:$HTTP_PORT" --app "$INTEROP_APP" \
    --publish-key "$INTEROP_PUB_KEY" --play-key "$INTEROP_PLAY_KEY" \
    --unknown-key "$INTEROP_UNKNOWN_KEY"; then
    interop_dump
    exit 1
fi
