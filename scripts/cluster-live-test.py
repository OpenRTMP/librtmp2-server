#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# SPDX-FileCopyrightText: 2027 Alexander Wagner
"""A cluster of real servers that loses nodes while people stream and watch.

Usage: cluster-live-test.py <nodes> [server-binary] [artifact-dir]

Starts <nodes> server processes on 127.0.0.1 and joins them. One stream runs
from the first to the last second with a viewer on every node. Meanwhile:

- crash    a node dies (SIGKILL) that takes in a stream and has viewers. Its
           encoder and its viewers move to other nodes. It restarts with its
           database.
- leave    a node is removed through the API, stopped, and joins again with an
           empty database.
- leader   the current Raft leader dies and restarts.

While a node is away, streams and players are created and deleted elsewhere.
Once it is back it must show the same streams, players and keys as all others,
take in a stream for viewers on the other nodes and serve the running stream.

Every media packet has its own checksum. Each viewer must have received the
packets of the encoder without a gap, repetition or change, from its first one
to the end of the stream.

Needs the binary with the `cluster` feature, and ffmpeg with libx264.
"""

import contextlib
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

TOKEN = "cluster-live-test-token-0123456789abcdef"
SECRET = "cluster-live-test-secret-0123456789abcdef"
CLUSTER_PATH = "/cluster"
SOURCE_SECONDS = 300
GOP_SECONDS = 1
# Video at 30 frames per second, AAC with 1024 samples per packet.
PACKETS_PER_SECOND = (30, 44100 / 1024)
# What a viewer on another node may miss when its stream moves to a new node.
TAKEOVER_GAP_SECONDS = 2
VIEWERS_PER_KEY = 5
USED_PORTS = set()


def log(text):
    print(f"[{time.monotonic() - STARTED:6.1f}s] {text}", flush=True)


STARTED = time.monotonic()


class Failure(Exception):
    pass


def wait_for(what, check, timeout=30.0):
    """Poll ``check`` until it returns something true, and return that."""
    deadline = time.monotonic() + timeout
    problem = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (OSError, Failure) as exc:
            problem = exc
        time.sleep(0.25)
    raise Failure(f"timed out after {timeout:.0f} s: {what}" + (f" ({problem})" if problem else ""))


def free_ports(count):
    """Ports below those the system gives to outgoing connections, which could
    otherwise take one before its node starts."""
    ports = []
    while len(ports) < count:
        port = random.randrange(10000, 30000)
        with contextlib.suppress(OSError), socket.create_server(("127.0.0.1", port)):
            if port not in USED_PORTS:
                USED_PORTS.add(port)
                ports.append(port)
    return ports


class Node:
    def __init__(self, number, binary, work, artifacts):
        self.id = number
        self.binary = binary
        self.dir = work / f"node{number}"
        self.log_path = artifacts / f"node{number}.log"
        self.rtmp, self.http, self.control, self.media = free_ports(4)
        self.process = None
        self.membership = {"LRTMP2_CLUSTER_BOOTSTRAP": "true"}

    def start(self):
        """Start the server; a restart uses the same settings as before."""
        self.dir.mkdir(exist_ok=True)
        env = {
            "PATH": os.environ["PATH"],
            "LRTMP2_API_TOKEN": TOKEN,
            "LRTMP2_DB": str(self.dir / "server.db"),
            "LRTMP2_RTMP_BIND": f"127.0.0.1:{self.rtmp}",
            "LRTMP2_HTTP_BIND": f"127.0.0.1:{self.http}",
            "LRTMP2_HTTP_RATE_LIMIT_API": "100000",
            "LRTMP2_HTTP_RATE_LIMIT_DEFAULT": "100000",
            "LRTMP2_CLUSTER_ENABLED": "true",
            "LRTMP2_CLUSTER_NODE_ID": str(self.id),
            "LRTMP2_CLUSTER_SECRET": SECRET,
            "LRTMP2_CLUSTER_BIND": f"127.0.0.1:{self.control}",
            "LRTMP2_CLUSTER_MEDIA_BIND": f"127.0.0.1:{self.media}",
            "LRTMP2_CLUSTER_ADVERTISE_ADDR": f"127.0.0.1:{self.control}",
            "LRTMP2_CLUSTER_MEDIA_ADVERTISE_ADDR": f"127.0.0.1:{self.media}",
            "LRTMP2_CLUSTER_ALLOW_LOOPBACK_PEER_ADDRS": "true",
            **self.membership,
        }
        with open(self.log_path, "ab") as output:
            self.process = subprocess.Popen(
                [self.binary], cwd=self.dir, env=env, stdout=output, stderr=output
            )

    def running(self):
        return self.process is not None and self.process.poll() is None

    def kill(self):
        self.process.kill()
        self.process.wait()

    def stop(self):
        self.process.terminate()
        self.process.wait(timeout=30)

    def api(self, method, path, body=None):
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.http}/api/v1{path}",
            data=None if body is None else json.dumps(body).encode(),
            method=method,
            headers={
                "Authorization": f"Bearer {TOKEN}",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            raise Failure(
                f"node {self.id}: {method} {path}: {exc.code} {exc.read()[:200]!r}"
            ) from exc


class Cluster:
    def __init__(self, count, binary, work, artifacts):
        self.nodes = [Node(n, binary, work, artifacts) for n in range(1, count + 1)]

    def __getitem__(self, number):
        return self.nodes[number - 1]

    def up(self):
        return [n for n in self.nodes if n.running()]

    def join(self, node, member):
        body = {
            "node_id": node.id,
            "control_addr": f"127.0.0.1:{node.control}",
            "media_addr": f"127.0.0.1:{node.media}",
        }
        node.membership = {
            "LRTMP2_CLUSTER_JOIN": f"127.0.0.1:{member.control}",
            "LRTMP2_CLUSTER_JOIN_PROOF": member.api("POST", "/cluster/join-proof", body)["proof"],
        }
        node.start()
        wait_for(f"node {node.id} to answer", lambda: node.api("GET", CLUSTER_PATH))
        wait_for(
            f"node {node.id} to become a voter",
            lambda: member.api("POST", f"/cluster/nodes/{node.id}/promote"),
        )

    def form(self):
        self[1].start()
        wait_for("node 1 to lead", lambda: self[1].api("GET", CLUSTER_PATH)["leader_id"] == 1)
        for node in self.nodes[1:]:
            self.join(node, self[1])
        self.wait_healthy()

    def leader(self):
        def agreed():
            leaders = {n.api("GET", CLUSTER_PATH)["leader_id"] for n in self.up()}
            leader = leaders.pop()
            return leader if not leaders and leader and self[leader].running() else None

        return self[wait_for("all nodes to agree on a leader", agreed)]

    def wait_healthy(self):
        """Every running node sees every running node as a healthy voter."""
        expected = {n.id for n in self.up()}

        def healthy():
            for node in self.up():
                seen = {
                    peer["id"]
                    for peer in node.api("GET", "/cluster/nodes")
                    if peer["healthy"] and peer["voter"]
                }
                if not expected <= seen:
                    raise Failure(f"node {node.id} sees only {sorted(seen)}")
            return True

        wait_for("all nodes to see each other", healthy, 60)

    def state(self, node):
        """Streams, players and keys as ``node`` reports them."""
        streams = node.api("GET", "/streams")
        return sorted(json.dumps(stream, sort_keys=True) for stream in streams)

    def wait_same_state(self, expected_ids):
        def same():
            states = {n.id: self.state(n) for n in self.up()}
            first = next(iter(states.values()))
            different = [n for n, state in states.items() if state != first]
            if different:
                raise Failure(f"nodes {different} differ")
            ids = {json.loads(stream)["id"] for stream in first}
            if ids != set(expected_ids):
                raise Failure(f"the nodes have the streams {sorted(ids)}")
            return True

        wait_for(f"every node to have exactly {sorted(expected_ids)}", same)
        log(f"{len(self.up())} nodes have the same {len(expected_ids)} streams and all keys")


def framemd5_outputs(base):
    """ffmpeg arguments for one checksum file per track.

    In a common file ffmpeg sorts the packets by time, and holds one track back
    for good when the timestamps start again after a takeover.
    """
    return [
        argument
        for track, kind in enumerate("va")
        for argument in ("-map", f"0:{kind}", "-c", "copy", "-flush_packets", "1",
                         "-f", "framemd5", f"{base}.{track}.md5")
    ]  # fmt: skip


def read_packets(base):
    """The checksums of the packets of both tracks: [video, audio]."""
    tracks = []
    for track in (0, 1):
        sums = []
        with contextlib.suppress(FileNotFoundError):
            for line in Path(f"{base}.{track}.md5").read_text().splitlines():
                fields = [field.strip() for field in line.split(",")]
                # A line that is still being written has no complete checksum.
                if not line.startswith("#") and len(fields) == 6 and len(fields[5]) == 32:
                    sums.append(fields[5])
        tracks.append(sums)
    return tracks


class Source:
    """A file with unique packets, played to the server in real time."""

    def __init__(self, path, number):
        self.path = path
        subprocess.run(
            ["ffmpeg", "-loglevel", "error", "-y",
             "-f", "lavfi", "-i", f"testsrc2=size=320x180:rate=30,hue=h={number * 40}",
             "-f", "lavfi", "-i", f"anoisesrc=sample_rate=44100:seed={number + 1}",
             "-t", str(SOURCE_SECONDS), "-c:v", "libx264", "-preset", "ultrafast",
             "-b:v", "400k", "-g", str(30 * GOP_SECONDS), "-pix_fmt", "yuv420p",
             "-c:a", "aac", "-b:a", "64k", "-f", "flv", str(path)],
            check=True,
        )  # fmt: skip
        subprocess.run(
            ["ffmpeg", "-loglevel", "error", "-y", "-i", str(path), *framemd5_outputs(path)],
            check=True,
        )
        self.tracks = read_packets(path)
        self.index = [{md5: n for n, md5 in enumerate(track)} for track in self.tracks]
        for track in (0, 1):
            if len(self.index[track]) != len(self.tracks[track]):
                raise Failure("the packets of the source are not unique")


class Encoder:
    def __init__(self, source, node, stream, artifacts, name):
        self.source = source
        self.started = time.monotonic()
        with open(artifacts / f"encoder-{name}.log", "ab") as output:
            self.process = subprocess.Popen(
                ["ffmpeg", "-nostdin", "-loglevel", "warning", "-re", "-i", str(source.path),
                 "-map", "0", "-c", "copy", "-f", "flv",
                 f"rtmp://127.0.0.1:{node.rtmp}/live/{stream['publish_key']}"],
                stdout=output, stderr=output,
            )  # fmt: skip

    def running(self):
        return self.process.poll() is None

    def stop(self):
        if self.running():
            self.process.send_signal(signal.SIGINT)
        self.process.wait(timeout=15)


class Viewer:
    def __init__(self, node, play_key, artifacts, name):
        self.node = node
        self.name = name
        self.path = artifacts / f"viewer-{name}"
        with open(artifacts / f"viewer-{name}.log", "ab") as output:
            self.process = subprocess.Popen(
                ["ffmpeg", "-nostdin", "-loglevel", "warning", "-y",
                 "-i", f"rtmp://127.0.0.1:{node.rtmp}/live/{play_key}",
                 *framemd5_outputs(self.path)],
                stdout=output, stderr=output,
            )  # fmt: skip

    def running(self):
        return self.process.poll() is None

    def receiving(self, source, after=0):
        """Whether video of ``source`` arrived, from packet ``after`` on."""
        index = source.index[0]
        return any(index.get(md5, -1) >= after for md5 in read_packets(self.path)[0])

    def stop(self):
        # ffmpeg would wait for the next packet before it reacts to a signal.
        self.process.kill()
        self.process.wait()

    def verify(self, source, ended=True):
        """Check completeness; return the last packet of both tracks."""
        packets = read_packets(self.path)
        last = []
        for track, kind in ((0, "video"), (1, "audio")):
            index = source.index[track]
            got = [index.get(md5) for md5 in packets[track]]
            got_known = [n for n in got if n is not None]
            if len(got_known) != len(got):
                raise Failure(f"{self.name}: {len(got) - len(got_known)} changed {kind} packets")
            if len(got) < 30:
                raise Failure(f"{self.name}: only {len(got)} {kind} packets")
            if track == 0:
                # A viewer starts with the last keyframe the server kept and
                # then gets the running stream.
                got = got[1:]
            for before, after in zip(got, got[1:]):
                if after != before + 1:
                    raise Failure(
                        f"{self.name}: {kind} packet {after} follows {before} "
                        f"({after - before - 1} missing)"
                    )
            last.append(got[-1])
        if ended:
            log(f"{self.name}: {sum(map(len, packets))} packets, complete")
        return last


class Test:
    def __init__(self, count, binary, work, artifacts):
        self.artifacts = artifacts
        self.cluster = Cluster(count, binary, work, artifacts)
        self.count = count
        self.streams = {}
        self.keys = {}
        self.processes = []
        log("preparing the media")
        self.sources = [Source(work / f"source{n}.flv", n) for n in range(2)]

    # -- helpers -----------------------------------------------------------

    def create_stream(self, node, name):
        body = {"id": name, "name": name, "app": "live"}
        self.streams[name] = wait_for(
            f"stream {name} to be created", lambda: node.api("POST", "/streams", body)
        )
        self.keys[name] = [[self.streams[name]["players"][0]["play_key"], VIEWERS_PER_KEY]]

    def delete_stream(self, node, name):
        # The other nodes know a new stream a moment later.
        wait_for(f"{name} to be deleted", lambda: node.api("DELETE", f"/streams/{name}"))
        del self.streams[name]

    def play_key(self, node, name):
        """A key with a free place; a new one is created through ``node``."""
        if self.keys[name][-1][1] == 0:
            number = len(self.keys[name])
            player = node.api("POST", f"/streams/{name}/players", {"name": f"player {number}"})
            self.keys[name].append([player["play_key"], VIEWERS_PER_KEY])
            wait_for(
                "the new key to reach every node",
                lambda: all(
                    player["play_key"] in "".join(self.cluster.state(n))
                    for n in self.cluster.up()
                ),
            )
        self.keys[name][-1][1] -= 1
        return self.keys[name][-1][0]

    def publish(self, node, name, source, label):
        """Publish like an encoder does: try again until it is accepted."""
        attempts = 0
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            attempts += 1
            encoder = Encoder(source, node, self.streams[name], self.artifacts, label)
            self.processes.append(encoder)
            time.sleep(3)
            if encoder.running():
                log(f"{name} is published to node {node.id} (attempt {attempts})")
                return encoder
        raise Failure(f"{name} could not be published to node {node.id}")

    def watch(self, node, name, label):
        viewer = Viewer(node, self.play_key(node, name), self.artifacts, label)
        self.processes.append(viewer)
        return viewer

    def wait_receiving(self, viewers, source, after=0):
        for viewer in viewers:
            wait_for(
                f"{viewer.name} to receive media",
                lambda v=viewer: v.receiving(source, after),
            )

    def exercise_returned_node(self, node, label):
        """The node is back: it knows everything, takes in and serves media."""
        self.cluster.wait_healthy()
        self.cluster.wait_same_state(self.streams)
        late = self.watch(node, "main", f"main-node{node.id}-after-{label}")
        name = f"while-away-{label}"
        encoder = self.publish(node, name, self.sources[1], f"{name}-node{node.id}")
        others = [n for n in self.cluster.up() if n is not node][:3]
        viewers = [self.watch(n, name, f"{name}-node{n.id}") for n in [*others, node]]
        self.wait_receiving([late], self.sources[0])
        self.wait_receiving(viewers, self.sources[1])
        self.main_viewers.append(late)
        time.sleep(5)
        self.finish(encoder, viewers)

    def finish(self, encoder, viewers):
        """End a stream: all viewers must have received it up to the same packet."""
        if not encoder.running():
            raise Failure("an encoder lost its connection")
        elapsed = time.monotonic() - encoder.started
        encoder.stop()
        time.sleep(2)
        for viewer in viewers:
            viewer.stop()
        ends = {viewer.name: viewer.verify(encoder.source) for viewer in viewers}
        first = next(iter(ends.values()))
        if any(end != first for end in ends.values()):
            raise Failure(f"the viewers ended at different packets: {ends}")
        for kind, rate, end in zip(("video", "audio"), PACKETS_PER_SECOND, first):
            if end < (elapsed - 3) * rate:
                raise Failure(f"the {kind} ended at packet {end} after {elapsed:.0f} s")

    def check_main(self):
        if not self.main.running():
            raise Failure("the encoder of the main stream lost its connection")
        for viewer in self.main_viewers:
            if viewer.node.running() and not viewer.running():
                raise Failure(f"{viewer.name} lost its connection")

    # -- the test ----------------------------------------------------------

    def run(self):
        cluster = self.cluster
        cluster.form()
        log(f"cluster of {self.count} nodes is up")
        self.create_stream(cluster[2], "main")
        self.create_stream(cluster[3], "moving")
        cluster.wait_same_state(self.streams)

        # Node 2 stays up and takes in the main stream.
        self.start_main(cluster[2])

        self.crash(cluster[self.count], self.sources[1])
        self.check_main()
        self.leave(cluster[self.count - 1])
        self.check_main()
        self.lose_leader()
        self.check_main()

        log("end of the main stream")
        self.finish(self.main, self.main_viewers)
        cluster.wait_same_state(self.streams)

    def start_main(self, node):
        source = self.sources[0]
        self.main_node = node
        self.main = self.publish(node, "main", source, f"main-node{node.id}")
        self.main_viewers = [
            self.watch(n, "main", f"main-from{node.id}-node{n.id}") for n in self.cluster.up()
        ]
        self.wait_receiving(self.main_viewers, source)
        log("every node serves the main stream")

    def drop_viewers(self, node):
        """The viewers of a node that is gone; what they got must be complete."""
        gone = [v for v in self.main_viewers if v.node is node]
        self.main_viewers = [v for v in self.main_viewers if v.node is not node]
        for viewer in gone:
            wait_for(f"{viewer.name} to end", lambda v=viewer: not v.running())
            viewer.verify(self.sources[0])

    def crash(self, victim, source):
        log(f"-- node {victim.id} crashes")
        cluster = self.cluster
        encoder = self.publish(victim, "moving", source, f"moving-node{victim.id}")
        before = [self.watch(cluster[n], "moving", f"moving-node{n}-before") for n in (1, 3)]
        self.wait_receiving(before, source)
        time.sleep(3)
        victim.kill()
        self.drop_viewers(victim)
        wait_for("the encoder to notice", lambda: not encoder.running())

        # The encoder reconnects to another node and the stream goes on.
        encoder = self.publish(cluster[3], "moving", source, "moving-node3")
        for viewer in before:
            viewer.stop()
            self.verify_until_takeover(viewer, source)
        viewers = [self.watch(cluster[n], "moving", f"moving-node{n}-after") for n in (1, 2, 3)]
        self.wait_receiving(viewers, source)
        self.create_stream(cluster[1], "while-away-crash")
        self.create_stream(cluster[2], "short-lived")
        self.delete_stream(cluster[3], "short-lived")
        self.check_main()

        log(f"node {victim.id} restarts")
        victim.start()
        self.exercise_returned_node(victim, "crash")
        self.finish(encoder, viewers)

    def verify_until_takeover(self, viewer, source):
        """A viewer stays connected and sees the encoder start again."""
        video, audio = read_packets(viewer.path)
        # The first video packet is the keyframe the server kept.
        for track, kind, packets in ((0, "video", video[1:]), (1, "audio", audio)):
            got = [source.index[track].get(md5) for md5 in packets]
            if None in got:
                raise Failure(f"{viewer.name}: {got.count(None)} changed {kind} packets")
            restarts = 0
            for a, b in zip(got, got[1:]):
                if b == a + 1:
                    continue
                restarts += 1
                if b > TAKEOVER_GAP_SECONDS * PACKETS_PER_SECOND[track] or restarts > 1:
                    raise Failure(f"{viewer.name}: {kind} packet {b} follows {a}")
            if restarts != 1:
                raise Failure(f"{viewer.name} did not get the {kind} from its new node")
        log(f"{viewer.name}: {len(video) + len(audio)} packets, went on with the new node")

    def leave(self, node):
        log(f"-- node {node.id} leaves")
        cluster = self.cluster
        remaining = cluster[1]
        remaining.api("DELETE", f"/cluster/nodes/{node.id}")
        node.stop()
        self.drop_viewers(node)
        self.create_stream(cluster[3], "while-away-leave")
        self.check_main()

        log(f"node {node.id} joins again with an empty database")
        shutil.rmtree(node.dir)
        cluster.join(node, remaining)
        self.exercise_returned_node(node, "leave")

    def lose_leader(self):
        leader = self.cluster.leader()
        if leader is self.main_node:
            log(f"node {leader.id} leads and takes in the main stream, which moves away first")
            self.finish(self.main, self.main_viewers)
            self.start_main(next(n for n in self.cluster.up() if n is not leader))
        log(f"-- node {leader.id} leads and crashes")
        leader.kill()
        self.drop_viewers(leader)
        new = self.cluster.leader()
        log(f"node {new.id} leads now")
        self.create_stream(new, "while-away-leader")
        self.check_main()

        log(f"node {leader.id} restarts")
        leader.start()
        self.exercise_returned_node(leader, "leader")

    def close(self):
        for process in self.processes:
            if process.running():
                process.process.kill()
        for node in self.cluster.nodes:
            if node.running():
                node.kill()


def main():
    if len(sys.argv) < 2 or not sys.argv[1].isdigit() or int(sys.argv[1]) < 5:
        sys.exit(__doc__)
    count = int(sys.argv[1])
    binary = Path(sys.argv[2] if len(sys.argv) > 2 else "target/release/librtmp2-server").resolve()
    artifacts = Path(sys.argv[3] if len(sys.argv) > 3 else f"artifacts/cluster-{count}").resolve()
    shutil.rmtree(artifacts, ignore_errors=True)
    artifacts.mkdir(parents=True)
    with tempfile.TemporaryDirectory() as work:
        # The server refuses a database path with a symlink in it.
        test = Test(count, binary, Path(work).resolve(), artifacts)
        try:
            test.run()
        except Failure as exc:
            log(f"FAIL: {exc}")
            sys.exit(1)
        finally:
            test.close()
    log("PASS")


if __name__ == "__main__":
    main()
