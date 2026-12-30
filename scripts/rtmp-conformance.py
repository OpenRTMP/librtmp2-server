#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2026 Alexander Wagner
"""RTMP protocol conformance checks against a running server.

A small RTMP client on a raw socket, independent of librtmp2, so a mistake in
that library cannot be repeated by the test. Every check opens its own
connections and reads the bytes the server really sends.

Usage: rtmp-conformance.py --app APP --publish-key K --play-key K --unknown-key K

The server listens on 127.0.0.1, port RTMP_PORT (environment, default 19350).

Exit code 0 when every check passed, 1 otherwise.
"""
import argparse
import os
import socket
import struct
import sys
import time

SERVER = ("127.0.0.1", int(os.environ.get("RTMP_PORT", "19350")))
HANDSHAKE = 1536
TIMEOUT = 5.0
PUBLISH_START = "NetStream.Publish.Start"
PLAY_START = "NetStream.Play.Start"

SET_CHUNK_SIZE, ACK, USER_CONTROL, WINDOW_ACK, PEER_BANDWIDTH = 1, 3, 4, 5, 6
AUDIO, VIDEO, DATA_AMF0, COMMAND_AMF0 = 8, 9, 18, 20
STREAM_BEGIN, PING_REQUEST, PING_RESPONSE = 0, 6, 7

# H.264 640x360 sequence header (AVCDecoderConfigurationRecord), a keyframe
# and an AAC-LC 48 kHz stereo configuration, as FLV tag bodies.
AVC_HEADER = bytes.fromhex(
    "17000000000164001effe1001a6764001eacd940a02ff970110000030001"
    "000003003c0f162d9601000668ebe3cb22c0fdf8f800"
)
KEYFRAME = bytes.fromhex("1701000000") + struct.pack(">I", 600) + b"\x65" + bytes(range(256)) * 2 + bytes(87)
INTER = bytes.fromhex("2701000000") + struct.pack(">I", 200) + b"\x41" + bytes(199)
AAC_HEADER = bytes.fromhex("af001190")


class Closed(Exception):
    """The server closed the connection."""


# --- AMF0 -------------------------------------------------------------------

def amf(value):
    if value is None:
        return b"\x05"
    if isinstance(value, bool):
        return bytes([1, value])
    if isinstance(value, (int, float)):
        return b"\x00" + struct.pack(">d", value)
    if isinstance(value, str):
        raw = value.encode()
        return b"\x02" + struct.pack(">H", len(raw)) + raw
    if isinstance(value, dict):
        out = b"\x03"
        for key, item in value.items():
            raw = key.encode()
            out += struct.pack(">H", len(raw)) + raw + amf(item)
        return out + b"\x00\x00\x09"
    raise TypeError(type(value))


def amf_read(data, pos):
    kind = data[pos]
    pos += 1
    if kind == 0:
        return struct.unpack_from(">d", data, pos)[0], pos + 8
    if kind == 1:
        return bool(data[pos]), pos + 1
    if kind == 2:
        size = struct.unpack_from(">H", data, pos)[0]
        return data[pos + 2:pos + 2 + size].decode(), pos + 2 + size
    if kind in (3, 8):
        if kind == 8:
            pos += 4
        out = {}
        while True:
            size = struct.unpack_from(">H", data, pos)[0]
            key = data[pos + 2:pos + 2 + size].decode()
            pos += 2 + size
            if size == 0 and data[pos] == 9:
                return out, pos + 1
            out[key], pos = amf_read(data, pos)
    if kind in (5, 6):
        return None, pos
    raise ValueError(f"unexpected AMF0 type {kind}")


def amf_all(data):
    values, pos = [], 0
    while pos < len(data):
        value, pos = amf_read(data, pos)
        values.append(value)
    return values


# --- client -----------------------------------------------------------------

class Client:
    def __init__(self, handshake=True):
        self.sock = socket.create_connection(SERVER, TIMEOUT)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.in_chunk = self.out_chunk = 128
        self.state = {}
        self.received = 0
        self.txn = 1
        if handshake:
            self.handshake()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.sock.close()

    def send(self, data):
        try:
            self.sock.sendall(data)
        except OSError as e:
            raise Closed(str(e)) from e

    def wait(self, deadline):
        """Let the next socket call end at `deadline`."""
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError
        self.sock.settimeout(left)

    def recv(self, size, deadline=None):
        if deadline is None:
            deadline = time.monotonic() + TIMEOUT
        out = b""
        while len(out) < size:
            self.wait(deadline)
            try:
                part = self.sock.recv(size - len(out))
            except ConnectionError as e:
                raise Closed(str(e)) from e
            if not part:
                raise Closed(f"end of stream after {len(out)} of {size} bytes")
            out += part
        self.received += size
        return out

    def handshake(self, step=None):
        c1 = struct.pack(">II", 1234, 0) + os.urandom(HANDSHAKE - 8)
        hello = b"\x03" + c1
        for i in range(0, len(hello), step or len(hello)):
            self.send(hello[i:i + (step or len(hello))])
        s0 = self.recv(1)
        s1 = self.recv(HANDSHAKE)
        s2 = self.recv(HANDSHAKE)
        self.send(s1)
        return c1, s0, s1, s2

    def message(self, kind, payload, stream=0, csid=3, ts=0, interleave=None):
        """Send one message; `interleave` bytes go between its first two chunks."""
        head = bytes([csid]) + ts.to_bytes(3, "big") + len(payload).to_bytes(3, "big")
        head += bytes([kind]) + struct.pack("<I", stream)
        out = head + payload[:self.out_chunk]
        for pos in range(self.out_chunk, len(payload), self.out_chunk):
            if interleave:
                out += interleave
                interleave = None
            out += bytes([0xC0 | csid]) + payload[pos:pos + self.out_chunk]
        self.send(out)

    def command(self, name, *args, stream=0, csid=3):
        payload = amf(name) + b"".join(amf(a) for a in args)
        self.message(COMMAND_AMF0, payload, stream, csid)

    def chunk_header(self, deadline):
        """Read one chunk header; returns the state of its chunk stream."""
        first = self.recv(1, deadline)[0]
        fmt, csid = first >> 6, first & 63
        if csid == 0:
            csid = 64 + self.recv(1, deadline)[0]
        elif csid == 1:
            low, high = self.recv(2, deadline)
            csid = 64 + low + high * 256
        st = self.state.setdefault(
            csid, {"ts": 0, "delta": 0, "len": 0, "type": 0, "stream": 0, "buf": b"", "ext": False})
        size = (11, 7, 3, 0)[fmt]
        head = self.recv(size, deadline)
        if size >= 3:
            st["delta"] = int.from_bytes(head[:3], "big")
            st["ext"] = st["delta"] == 0xFFFFFF
        if size >= 7:
            st["len"], st["type"] = int.from_bytes(head[3:6], "big"), head[6]
        if size == 11:
            st["stream"] = struct.unpack("<I", head[7:])[0]
        if st["ext"]:
            # A continuation chunk repeats the extended timestamp.
            st["delta"] = struct.unpack(">I", self.recv(4, deadline))[0]
        if not st["buf"]:
            st["ts"] = st["delta"] if fmt == 0 else st["ts"] + st["delta"]
        return st

    def read(self, deadline):
        """The next complete message as (type, stream, timestamp, payload)."""
        while True:
            st = self.chunk_header(deadline)
            st["buf"] += self.recv(min(self.in_chunk, st["len"] - len(st["buf"])), deadline)
            if len(st["buf"]) < st["len"]:
                continue
            payload, st["buf"] = st["buf"], b""
            if st["type"] == SET_CHUNK_SIZE:
                self.in_chunk = struct.unpack(">I", payload)[0] & 0x7FFFFFFF
            return st["type"], st["stream"], st["ts"], payload

    def until(self, match, what, timeout=TIMEOUT):
        """Read messages until `match` accepts one; returns (it, everything read)."""
        seen, deadline = [], time.monotonic() + timeout
        while True:
            try:
                msg = self.read(deadline)
            except TimeoutError:
                break
            seen.append(msg)
            if match(msg):
                return msg, seen
        raise AssertionError(f"no {what} within {timeout:g} s; got types {[m[0] for m in seen]}")

    def reply(self, name, txn):
        def match(msg):
            if msg[0] != COMMAND_AMF0:
                return False
            values = amf_all(msg[3])
            return values[0] in (name, "_error") and values[1] == txn
        msg, seen = self.until(match, f"{name} for transaction {txn}")
        return amf_all(msg[3]), seen

    def status(self, *codes, timeout=TIMEOUT):
        def match(msg):
            if msg[0] != COMMAND_AMF0:
                return False
            values = amf_all(msg[3])
            return values[0] == "onStatus" and values[3].get("code") in codes
        msg, seen = self.until(match, f"onStatus {' or '.join(codes)}", timeout)
        return amf_all(msg[3])[3], seen

    def connect(self, app, chunk=None):
        self.command("connect", 1, {
            "app": app, "type": "nonprivate", "flashVer": "conformance",
            "tcUrl": f"rtmp://127.0.0.1/{app}"})
        values, seen = self.reply("_result", 1)
        if values[0] != "_result":
            raise AssertionError(f"connect refused: {values}")
        if chunk:
            self.message(SET_CHUNK_SIZE, struct.pack(">I", chunk), csid=2)
            self.out_chunk = chunk
        return values, seen

    def create_stream(self):
        self.command("createStream", 2, None)
        values, _ = self.reply("_result", 2)
        assert values[0] == "_result", f"createStream refused: {values}"
        return int(values[3])

    def publish(self, app, key, chunk=4096):
        self.connect(app, chunk)
        stream = self.create_stream()
        self.command("publish", 3, None, key, "live", stream=stream, csid=8)
        return stream

    def play(self, app, key):
        self.connect(app)
        stream = self.create_stream()
        self.command("play", 3, None, key, -2000, stream=stream, csid=8)
        return stream

    def refused(self):
        """An error status or a closed connection, within the timeout."""
        def match(msg):
            if msg[0] != COMMAND_AMF0:
                return False
            values = amf_all(msg[3])
            if values[0] == "onStatus" and values[3].get("level") == "status":
                raise AssertionError(f"accepted: {values[3]}")
            return values[0] == "_error" or values[0] == "onStatus"
        try:
            self.until(match, "refusal")
        except Closed:
            pass  # closing the connection is a refusal too

    def closed_within(self, seconds):
        """The server ends the connection; whatever it sends before is ignored."""
        deadline = time.monotonic() + seconds
        try:
            self.wait(deadline)
            while self.sock.recv(65536):
                self.wait(deadline)
        except ConnectionError:
            pass  # a reset ends the connection as well


# --- checks -----------------------------------------------------------------

CHECKS = []


def check(description):
    def add(fn):
        CHECKS.append((description, fn))
        return fn
    return add


@check("handshake: S0 is version 3 and S2 echoes C1")
def handshake(cfg):
    with Client(handshake=False) as c:
        c1, s0, _, s2 = c.handshake()
        assert s0 == b"\x03", f"S0 {s0!r}"
        # Bytes 4..8 carry the time the server read C1, the rest is an echo.
        assert s2[:4] == c1[:4] and s2[8:] == c1[8:], "S2 does not echo C1"
        c.connect(cfg.app)


@check("handshake: C0 and C1 may arrive in small pieces")
def handshake_split(cfg):
    with Client(handshake=False) as c:
        c.handshake(step=97)
        c.connect(cfg.app)


@check("handshake: the first command may share a packet with C2")
def handshake_pipelined(cfg):
    with Client(handshake=False) as c:
        c1 = bytes(8) + os.urandom(HANDSHAKE - 8)
        c.send(b"\x03" + c1)
        s1 = c.recv(1 + 2 * HANDSHAKE)[1:1 + HANDSHAKE]
        payload = amf("connect") + amf(1) + amf({"app": cfg.app, "tcUrl": f"rtmp://127.0.0.1/{cfg.app}"})
        first, rest = payload[:128], payload[128:]
        head = b"\x03" + bytes(3) + len(payload).to_bytes(3, "big") + bytes([COMMAND_AMF0]) + bytes(4)
        c.send(s1 + head + first + (b"\xc3" + rest if rest else b""))
        assert c.reply("_result", 1)[0][0] == "_result"


@check("connect: window size, peer bandwidth and NetConnection.Connect.Success")
def connect(cfg):
    with Client() as c:
        values, seen = c.connect(cfg.app)
        types = {m[0] for m in seen}
        assert WINDOW_ACK in types, "no Window Acknowledgement Size"
        assert PEER_BANDWIDTH in types, "no Set Peer Bandwidth"
        assert values[3]["code"] == "NetConnection.Connect.Success", values[3]
        assert all(m[1] == 0 for m in seen), "control or connect reply on a message stream"


@check("createStream: usable, distinct stream ids")
def create_stream(cfg):
    with Client() as c:
        c.connect(cfg.app)
        first, second = c.create_stream(), c.create_stream()
        assert first > 0 and second > 0 and first != second, (first, second)


@check("ping: the response repeats the request's timestamp")
def ping(cfg):
    with Client() as c:
        c.connect(cfg.app)
        stamp = struct.pack(">I", 0x01020304)
        c.message(USER_CONTROL, struct.pack(">H", PING_REQUEST) + stamp, csid=2)
        c.until(lambda m: m[0] == USER_CONTROL
                and m[3] == struct.pack(">H", PING_RESPONSE) + stamp, "PingResponse")


@check("chunks: a control message may interleave a fragmented command")
def interleaved(cfg):
    with Client() as c:
        stamp = b"\x00\x00\x00\x2a"
        body = struct.pack(">H", PING_REQUEST) + stamp
        control = b"\x02" + bytes(3) + len(body).to_bytes(3, "big") + bytes([USER_CONTROL]) + bytes(4) + body
        payload = amf("connect") + amf(1) + amf({"app": cfg.app, "pad": "x" * 300,
                                                 "tcUrl": f"rtmp://127.0.0.1/{cfg.app}"})
        c.message(COMMAND_AMF0, payload, interleave=control)
        assert c.reply("_result", 1)[0][0] == "_result"


@check("publish: an unknown key is refused")
def publish_unknown(cfg):
    with Client() as c:
        c.publish(cfg.app, cfg.unknown_key)
        c.refused()


@check("publish: the play key does not publish, the publish key does not play")
def swapped_keys(cfg):
    with Client() as c:
        c.publish(cfg.app, cfg.play_key)
        c.refused()
    with Client() as c:
        c.play(cfg.app, cfg.publish_key)
        c.refused()


@check("publish: the key is only valid for its own application")
def wrong_app(cfg):
    with Client() as c:
        c.publish("another-app", cfg.publish_key)
        c.refused()


def media(c, stream, ts=0):
    c.message(VIDEO, AVC_HEADER, stream, 6, ts)
    c.message(AUDIO, AAC_HEADER, stream, 4, ts)
    c.message(VIDEO, KEYFRAME, stream, 6, ts)


@check("relay: a viewer gets the stream's bytes unchanged, small and large chunks")
def relay(cfg):
    for chunk in (128, 65536):
        with Client() as pub, Client() as viewer:
            stream = pub.publish(cfg.app, cfg.publish_key, chunk)
            pub.status(PUBLISH_START)
            media(pub, stream)
            play_stream = viewer.play(cfg.app, cfg.play_key)
            _, seen = viewer.status(PLAY_START)
            got = [m[3] for m in seen]
            # Cached for a viewer who joins late: both codec headers, then the
            # keyframe.
            begin = struct.pack(">HI", STREAM_BEGIN, play_stream)
            for want, what in ((begin, "StreamBegin"), (AVC_HEADER, "AVC header"), (KEYFRAME, "keyframe")):
                if want not in got:
                    _, more = viewer.until(lambda m, want=want: m[3] == want, what)
                    got += [m[3] for m in more]
            assert got.index(begin) < got.index(AVC_HEADER), "media before StreamBegin"
            for i in range(1, 6):
                pub.message(VIDEO, INTER + bytes([i]), stream, 6, i * 33)
            for i in range(1, 6):
                want = INTER + bytes([i])
                _, more = viewer.until(lambda m, want=want: m[3] == want, f"frame {i}")
                got += [m[3] for m in more]
            assert AAC_HEADER in got, "the viewer never got the AAC header"
            assert got.index(AVC_HEADER) < got.index(KEYFRAME), "keyframe before its codec header"
        time.sleep(0.5)


@check("publish: a second publisher with the key takes the stream over")
def second_publisher(cfg):
    with Client() as first, Client() as viewer:
        stream = first.publish(cfg.app, cfg.publish_key)
        first.status(PUBLISH_START)
        media(first, stream)
        viewer.play(cfg.app, cfg.play_key)
        viewer.status(PLAY_START)
        with Client() as second:
            stream = second.publish(cfg.app, cfg.publish_key)
            second.status(PUBLISH_START)
            first.closed_within(TIMEOUT)
            media(second, stream)
            mark = INTER + b"after"
            second.message(VIDEO, mark, stream, 6, 40)
            viewer.until(lambda m: m[3] == mark, "media of the second publisher")
    time.sleep(0.5)


@check("publish: the same key works again right after a disconnect")
def republish(cfg):
    for _ in range(5):
        with Client() as c:
            stream = c.publish(cfg.app, cfg.publish_key)
            c.status(PUBLISH_START)
            media(c, stream)
        time.sleep(0.3)


@check("acknowledgement: sent once the announced window is full")
def acknowledgement(cfg):
    with Client() as c:
        c.connect(cfg.app)
        c.message(WINDOW_ACK, struct.pack(">I", 5000), csid=2)
        stream = c.create_stream()
        c.command("publish", 3, None, cfg.publish_key, "live", stream=stream, csid=8)
        c.status(PUBLISH_START)
        for i in range(40):
            c.message(VIDEO, KEYFRAME, stream, 6, i)
        c.until(lambda m: m[0] == ACK and struct.unpack(">I", m[3])[0] >= 5000, "Acknowledgement")
    time.sleep(0.5)


def malformed():
    connect_head = b"\x03" + bytes(3)
    yield "HTTP request", False, b"GET / HTTP/1.1\r\nHost: x\r\n\r\n" + bytes(1600)
    yield "random bytes", False, b"\x03" + os.urandom(8192)
    yield "chunk size 0", True, b"\x02" + bytes(3) + b"\x00\x00\x04\x01" + bytes(4) + bytes(4)
    yield "message without a header", True, b"\xc9" + b"x" * 200
    yield "16 MB message, then nothing", True, connect_head + b"\xff\xff\xff\x14" + bytes(4) + b"x" * 128
    yield "truncated AMF string", True, connect_head + b"\x00\x00\x03\x14" + bytes(4) + b"\x02\xff\xff"
    nested = b"\x02\x00\x07connect" + amf(1) + b"\x03\x00\x01a" * 4000
    yield "deeply nested AMF object", True, (
        b"\x02" + bytes(3) + b"\x00\x00\x04\x01" + bytes(4) + struct.pack(">I", 65536)
        + connect_head + len(nested).to_bytes(3, "big") + b"\x14" + bytes(4) + nested)


@check("malformed input: the server survives and a live stream is not disturbed")
def malformed_input(cfg):
    with Client() as pub, Client() as viewer:
        stream = pub.publish(cfg.app, cfg.publish_key)
        pub.status(PUBLISH_START)
        media(pub, stream)
        viewer.play(cfg.app, cfg.play_key)
        viewer.status(PLAY_START)
        open_clients = []
        for i, (what, handshake_first, data) in enumerate(malformed()):
            c = Client(handshake=handshake_first)
            open_clients.append(c)
            try:
                c.send(data)
            except Closed:
                pass  # the server may hang up before it has read everything
            mark = INTER + b"malformed" + bytes([i])
            pub.message(VIDEO, mark, stream, 6, 100 + i)
            try:
                viewer.until(lambda m, mark=mark: m[3] == mark, "media")
            except (AssertionError, Closed) as e:
                raise AssertionError(f"after '{what}': {e}") from e
        for c in open_clients:
            c.sock.close()
        health()
    time.sleep(0.5)


@check("idle: a connection that never authenticates is closed")
def idle(cfg):
    # The server under test runs with RTMP_IDLE_TIMEOUT_SECS=5.
    with Client() as c, socket.create_connection(SERVER) as silent:
        c.connect(cfg.app)
        try:
            c.closed_within(20)
        except TimeoutError:
            raise AssertionError("still open after 20 s (connected, no publish or play)") from None
        silent.settimeout(20)
        try:
            data = silent.recv(1)
        except ConnectionError:
            data = b""
        except TimeoutError:
            raise AssertionError("still open after 20 s (no handshake)") from None
        assert data == b"", data


def health():
    """The server still accepts a connection and completes a handshake."""
    Client().sock.close()


def main():
    p = argparse.ArgumentParser(description="RTMP conformance checks")
    p.add_argument("--app", required=True)
    p.add_argument("--publish-key", required=True)
    p.add_argument("--play-key", required=True)
    p.add_argument("--unknown-key", required=True)
    cfg = p.parse_args()

    failed = 0
    for description, fn in CHECKS:
        try:
            fn(cfg)
            health()
        except Exception as e:  # noqa: BLE001 - every failure is a red check
            failed += 1
            print(f"FAIL {description}\n     {type(e).__name__}: {e}", flush=True)
        else:
            print(f"ok   {description}", flush=True)
    print(f"{len(CHECKS) - failed} of {len(CHECKS)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
