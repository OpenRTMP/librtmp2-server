#!/usr/bin/env bash
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
#
# interop-cell.sh - one cell of the RTMP/RTMPS interop matrix.
#
# Usage: interop-cell.sh <client> <transport> <profile> <artifact-dir>
#
# <client>    ffmpeg-pub | obs | gst-pub | ffmpeg-play | gst-play | vlc-play |
#             rtmpdump-play
# <transport> rtmp | rtmps
# <profile>   default | low-bitrate | high-bitrate | hevc | av1 | rejected |
#             late-join | multi-player | cross-transport
#
# Each cell starts a real librtmp2-server on a fresh database, provisions a
# stream through the HTTP API, drives one real client, and asserts the
# outcome from the server's stats: a publisher must be live with a measured
# bitrate, a rejected key must never become live, a player must receive media.
#
# SERVER_BIN overrides the server binary (default target/release/librtmp2-server).

set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=interop-lib.sh
# shellcheck disable=SC1091 # resolved relative to the checkout at run time
. "$HERE/interop-lib.sh"

if (( $# != 4 )); then
    sed -n '2,24p' "${BASH_SOURCE[0]}" >&2
    exit 2
fi

CLIENT=$1
TRANSPORT=$2
PROFILE=$3
ARTIFACTS=$4
SERVER_BIN=${SERVER_BIN:-target/release/librtmp2-server}

mkdir -p "$ARTIFACTS"
WORK=$(mktemp -d)
# shellcheck disable=SC2034 # read by interop-lib.sh, which is sourced below
INTEROP_WORK=$WORK
CHILD_PIDS=()

cleanup() {
    local p obslog
    for p in "${CHILD_PIDS[@]}"; do
        kill -9 "$p" 2>/dev/null || true
    done
    interop_stop
    interop_untrust_ca
    cp "$WORK/server.log" "$WORK/server.conf" "$ARTIFACTS/" 2>/dev/null || true
    if [[ -d "$WORK/obs-home" ]]; then
        obslog=$(find "$WORK/obs-home/.config/obs-studio/logs" -name '*.txt' -printf '%T@ %p\n' 2>/dev/null | sort -rn | head -1 | cut -d' ' -f2- || true)
        if [[ -n "$obslog" ]]; then cp "$obslog" "$ARTIFACTS/obs.log" 2>/dev/null || true; fi
    fi
}
trap cleanup EXIT

# Profile parameters. The assertion window is shorter than the client's
# run time, so a client that dies early cannot look green.
W=1280 H=720 FPS=30 KBPS=2500 MIN_KBPS=500 DURATION=20
case "$PROFILE" in
    default) ;;
    low-bitrate) W=640 H=360 KBPS=400 MIN_KBPS=80 ;;
    high-bitrate) W=1920 H=1080 KBPS=8000 MIN_KBPS=1500 ;;
    hevc) KBPS=1500 MIN_KBPS=200 DURATION=30 ;;
    av1) W=640 H=360 KBPS=1000 MIN_KBPS=100 DURATION=30 ;;
    rejected) W=640 H=360 KBPS=1000 DURATION=10 ;;
    late-join | cross-transport) DURATION=40 ;;
    multi-player) DURATION=40 ;;
    *) echo "unknown profile: $PROFILE" >&2; exit 2 ;;
esac
ASSERT_SECONDS=10

# spawn <logfile> <command...>: background a child that cleanup can kill.
# Sets SPAWN_PID (a command substitution would run this in a subshell and
# lose both the PID and the CHILD_PIDS entry).
SPAWN_PID=""
spawn() {
    local log=$1
    shift
    "$@" >"$log" 2>&1 &
    SPAWN_PID=$!
    CHILD_PIDS+=("$SPAWN_PID")
}

# --- publisher commands ---------------------------------------------------

publish_ffmpeg() { # <url> <log>
    local url=$1 log=$2 cap=( -maxrate "${KBPS}k" -bufsize "$((KBPS * 2))k" )
    local codec=( -c:v libx264 -preset veryfast -tune zerolatency )
    if [[ "$PROFILE" == hevc ]]; then
        codec=( -c:v libx265 -preset ultrafast -x265-params log-level=error )
    elif [[ "$PROFILE" == av1 ]]; then
        # SVT-AV1 does not take a peak rate together with a target bitrate.
        codec=( -c:v libsvtav1 -preset 12 ) cap=()
    fi
    spawn "$log" timeout -k 5 "$((DURATION + 15))" ffmpeg -hide_banner -loglevel warning -re \
        -f lavfi -i "testsrc2=size=${W}x${H}:rate=${FPS}" \
        -f lavfi -i "sine=frequency=1000:sample_rate=48000" \
        "${codec[@]}" -pix_fmt yuv420p -g $((FPS * 2)) \
        -b:v "${KBPS}k" "${cap[@]}" \
        -c:a aac -b:a 128k -ar 48000 \
        -t "$DURATION" -f flv "$url"
}

publish_gst() { # <url> <log>
    local url=$1 log=$2
    spawn "$log" timeout -k 5 "$((DURATION + 15))" gst-launch-1.0 -e \
        videotestsrc is-live=true ! \
        "video/x-raw,width=${W},height=${H},framerate=${FPS}/1" ! \
        x264enc tune=zerolatency speed-preset=veryfast "bitrate=$KBPS" key-int-max=$((FPS * 2)) ! \
        flvmux name=mux streamable=true ! \
        rtmpsink location="$url" \
        audiotestsrc is-live=true wave=sine ! \
        "audio/x-raw,rate=48000,channels=2" ! voaacenc bitrate=131072 ! mux.
}

# OBS publishes whatever the scene renders. The scene points at a generated
# still image: image_source keeps its id across OBS releases, unlike the
# versioned color source. OBS pads CBR, so a still image still fills the
# configured bitrate. It runs on a private Xvfb display and is killed after
# the assertion: the stream evidence is already on the server.
publish_obs() { # <publish-url> <log>
    local url=$1 log=$2 base=${1%/*} key=${1##*/}
    local home="$WORK/obs-home" conf="$WORK/obs-home/.config/obs-studio"
    mkdir -p "$conf/basic/profiles/interop" "$conf/basic/scenes"
    ffmpeg -hide_banner -loglevel error -f lavfi -i "testsrc2=size=${W}x${H}" \
        -frames:v 1 -y "$WORK/obs-scene.png"
    cat > "$conf/global.ini" <<'EOF'
[General]
FirstRunWizard=false
EnableAutoUpdates=false
EOF
    cat > "$conf/basic/profiles/interop/service.json" <<EOF
{"type":"rtmp_custom","settings":{"server":"$base","key":"$key","use_auth":false,"bwtest":false}}
EOF
    cat > "$conf/basic/profiles/interop/basic.ini" <<EOF
[General]
Name=interop

[Output]
Mode=Simple
Streaming=true

[SimpleOutput]
StreamEncoder=x264
VBitrate=$KBPS
Preset=veryfast

[Video]
BaseCX=$W
BaseCY=$H
OutputCX=$W
OutputCY=$H
FPSType=0
FPSCommon=$FPS
EOF
    cat > "$conf/basic/scenes/Interop.json" <<EOF
{
  "name": "Interop",
  "sources": [
    {
      "prev_ver": 536936448,
      "name": "Scene",
      "uuid": "d697d685-f83e-44b2-91b1-159e4b685a4a",
      "id": "scene",
      "versioned_id": "scene",
      "settings": {
        "id_counter": 1,
        "custom_size": false,
        "items": [
          {"name": "Still", "visible": true, "locked": false, "rot": 0.0,
           "scale": {"x": 1.0, "y": 1.0}, "pos": {"x": 0, "y": 0}}
        ]
      },
      "mixers": 0, "sync": 0, "flags": 0, "volume": 1.0, "balance": 0.5,
      "enabled": true, "muted": false, "push-to-mute": false,
      "push-to-mute-delay": 0, "push-to-talk": false, "push-to-talk-delay": 0,
      "hotkeys": {"OBSBasic.SelectScene": []},
      "deinterlace_mode": 0, "deinterlace_field_order": 0,
      "monitoring_type": 0, "private_settings": {}
    },
    {
      "prev_ver": 536936448,
      "name": "Still",
      "uuid": "8f1a1a4f-4a5b-4b07-9a7e-6a0d1f0d0001",
      "id": "image_source",
      "versioned_id": "image_source",
      "settings": {"file": "$WORK/obs-scene.png", "unload": false},
      "mixers": 255, "sync": 0, "flags": 0, "volume": 1.0, "balance": 0.5,
      "enabled": true, "muted": false, "push-to-mute": false,
      "push-to-mute-delay": 0, "push-to-talk": false, "push-to-talk-delay": 0,
      "hotkeys": {},
      "deinterlace_mode": 0, "deinterlace_field_order": 0,
      "monitoring_type": 0, "private_settings": {}
    }
  ],
  "groups": [],
  "scene_order": [{"name": "Scene"}],
  "current_scene": "Scene",
  "current_program_scene": "Scene",
  "canvases": [],
  "current_transition": "Fade",
  "transition_duration": 300,
  "transitions": [],
  "quick_transitions": [],
  "saved_projectors": [],
  "preview_locked": false,
  "scaling_enabled": false,
  "scaling_level": -12,
  "scaling_off_x": 0.0,
  "scaling_off_y": 0.0,
  "modules": {},
  "version": 2
}
EOF
    Xvfb :99 -screen 0 "${W}x${H}x24" >"$WORK/xvfb.log" 2>&1 &
    CHILD_PIDS+=("$!")
    local i
    for i in $(seq 1 50); do
        if [[ -e /tmp/.X11-unix/X99 ]]; then break; fi
        sleep 0.1
    done
    # OBS prefers XDG_CONFIG_HOME over HOME, and GitHub runners set it.
    env HOME="$home" XDG_CONFIG_HOME="$home/.config" DISPLAY=:99 obs \
        --startstreaming --disable-shutdown-check --profile interop \
        --collection Interop --scene Scene --minimize-to-tray \
        >"$log" 2>&1 &
    SPAWN_PID=$!
    CHILD_PIDS+=("$SPAWN_PID")
}

# --- player commands ------------------------------------------------------

play_ffmpeg() { # <url> <out-prefix> <log>
    local url=$1 out=$2 log=$3
    spawn "$log" timeout -k 5 30 ffmpeg -hide_banner -loglevel warning \
        -i "$url" -t 10 -c copy -f flv "${out}.flv"
}

play_gst() { # <url> <out-prefix> <log>
    local url=$1 out=$2 log=$3
    spawn "$log" timeout -k 5 30 gst-launch-1.0 -e \
        rtmpsrc location="$url" ! filesink location="${out}.flv"
}

play_vlc() { # <url> <out-prefix> <log>
    local url=$1 out=$2 log=$3
    spawn "$log" timeout -k 5 35 cvlc --intf dummy --vout dummy --aout dummy \
        --play-and-exit \
        --sout "#std{access=file,mux=ts,dst=${out}.ts}" "$url"
}

play_rtmpdump() { # <url> <out-prefix> <log>
    local url=$1 out=$2 log=$3
    spawn "$log" timeout -k 5 30 rtmpdump --live --quiet \
        -r "$url" -B 12 -o "${out}.flv"
}

start_player() { # <client> <url> <out-prefix> <log>
    case "$1" in
        ffmpeg-play) play_ffmpeg "$2" "$3" "$4" ;;
        gst-play) play_gst "$2" "$3" "$4" ;;
        vlc-play) play_vlc "$2" "$3" "$4" ;;
        rtmpdump-play) play_rtmpdump "$2" "$3" "$4" ;;
        *) echo "unknown play client: $1" >&2; return 2 ;;
    esac
}

# --- scenarios ------------------------------------------------------------

# The enhanced-RTMP profiles: the server must have recognized the codec.
assert_codec() {
    local want
    case "$PROFILE" in
        hevc) want=hvc1 ;;
        av1) want=av01 ;;
        *) return 0 ;;
    esac
    if [[ "${INTEROP_CODEC:-}" != "$want" ]]; then
        echo "FAIL: the publisher was detected as '${INTEROP_CODEC:-}', not $want" >&2
        return 1
    fi
}

run_publish() {
    local url pid rc wait_live=25
    if [[ "$PROFILE" == rejected ]]; then
        url=$(interop_url "$TRANSPORT" unknown)
    else
        url=$(interop_url "$TRANSPORT" publish)
    fi
    # OBS's TLS library may match a certificate only by DNS name, never by IP.
    if [[ "$CLIENT" == obs ]]; then url=${url/127.0.0.1/localhost}; fi
    interop_log "$CLIENT publishes to $url"
    case "$CLIENT" in
        ffmpeg-pub) publish_ffmpeg "$url" "$ARTIFACTS/client.log" ;;
        gst-pub) publish_gst "$url" "$ARTIFACTS/client.log" ;;
        obs) publish_obs "$url" "$ARTIFACTS/client.log"; wait_live=90 ;;
        *) echo "unknown publish client: $CLIENT" >&2; return 2 ;;
    esac
    pid=$SPAWN_PID

    if [[ "$PROFILE" == rejected ]]; then
        # The client may fail fast or retry forever; the server decides.
        wait_or_kill "$pid" 20
        rc=0
        wait "$pid" 2>/dev/null || rc=$?
        echo "client exit=$rc (a failed or retrying client is expected)"
        interop_assert_rejected 5
        return
    fi

    interop_wait_live "$wait_live" || return 1
    interop_assert_publisher "$MIN_KBPS" "$ASSERT_SECONDS" || return 1
    # OBS never exits by itself; the evidence is already on the server.
    if [[ "$CLIENT" == obs ]]; then kill -9 "$pid" 2>/dev/null || true; fi
    rc=0
    wait "$pid" || rc=$?
    echo "client exit=$rc"
    assert_codec
}

run_play() {
    local pub_url url pub_pid pid i count=1
    local pub_transport=$TRANSPORT
    if [[ "$PROFILE" == cross-transport ]]; then
        if [[ "$TRANSPORT" == rtmp ]]; then pub_transport=rtmps; else pub_transport=rtmp; fi
    fi
    pub_url=$(interop_url "$pub_transport" publish)
    url=$(interop_url "$TRANSPORT" play)
    interop_log "ffmpeg publishes to $pub_url"
    publish_ffmpeg "$pub_url" "$ARTIFACTS/publisher.log"
    pub_pid=$SPAWN_PID
    interop_wait_live 25 || return 1

    if [[ "$PROFILE" == late-join ]]; then sleep 8; fi
    if [[ "$PROFILE" == multi-player ]]; then count=3; fi

    local pids=()
    for (( i = 1; i <= count; i++ )); do
        interop_log "$CLIENT ($i/$count) plays $url"
        start_player "$CLIENT" "$url" "$ARTIFACTS/player-$i" "$ARTIFACTS/player-$i.log"
        pids+=("$SPAWN_PID")
    done

    interop_assert_players "$count" 2000 "$ASSERT_SECONDS" || return 1
    for pid in "${pids[@]}"; do wait "$pid" || true; done
    kill "$pub_pid" 2>/dev/null || true
    wait "$pub_pid" 2>/dev/null || true

    for (( i = 1; i <= count; i++ )); do
        local file
        file=$(find "$ARTIFACTS" -maxdepth 1 \( -name "player-$i.flv" -o -name "player-$i.ts" \) 2>/dev/null | head -1 || true)
        interop_assert_media "${file:-$ARTIFACTS/player-$i.flv}" 60 || return 1
    done
}

# --- main -----------------------------------------------------------------

# Which binary versions actually ran: the peer versions are not pinned, so
# the artifact has to say what they were.
record_versions() {
    {
        ffmpeg -version 2>/dev/null | head -1
        gst-launch-1.0 --version 2>/dev/null | head -1
        obs --version 2>/dev/null | head -1
        cvlc --version 2>/dev/null | head -1
        rtmpdump 2>&1 | head -1
    } > "$ARTIFACTS/versions.log" 2>&1 || true
}

record_versions
interop_start "$SERVER_BIN" "$WORK"

# OBS is the only client here that verifies the RTMPS certificate.
if [[ "$CLIENT" == obs && "$TRANSPORT" == rtmps ]]; then
    interop_trust_ca "$WORK/tls/ca.pem"
fi

case "$CLIENT" in
    *-pub | obs) run_publish ;;
    *-play) run_play ;;
    *) echo "unknown client: $CLIENT" >&2; exit 2 ;;
esac
