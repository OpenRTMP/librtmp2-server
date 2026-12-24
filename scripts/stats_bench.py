#!/usr/bin/env python3
"""Measure the statistics endpoints of one or more librtmp2-server builds.

Every scenario starts a fresh server, publishes real FLV streams to it with
ffmpeg, attaches RTMP(S) viewers with librtmp2's bench_relay and sends HTTP
statistics requests with this repository's stats_load example. Builds are
measured alternately within one run, so they share the same machine state.

Requirements: ffmpeg, openssl (RTMPS scenarios),
`cargo build --release --bins --example stats_load` here and
`cargo build --release --example bench_relay` in a librtmp2 checkout.

Example (compare two builds):
  scripts/stats_bench.py --server before=/tmp/before --server after=target/release/librtmp2-server \\
      --suite http --repeat 3
  scripts/stats_bench.py --report < stats-bench.json

Only the server process is measured (CPU, memory, context switches), but the
load generator, ffmpeg and the viewers share the machine with it.
"""

import argparse
import itertools
import json
import os
import random
import re
import resource
import secrets
import shlex
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TOKEN = secrets.token_hex(32)
HTTP_PORT, RTMP_PORT, RTMPS_PORT = 18080, 11935, 11936
TICKS = os.sysconf("SC_CLK_TCK")
# (clients, requests per second); a rate of 0 sends without a target rate.
LEVELS = [(1, 10), (10, 100), (100, 1000), (500, 5000), (1000, 10000), (5000, 50000)]
RESULTS = Path("stats-bench.json")
GOP_SECS = 2  # keyframe interval of the source stream
PLAYERS_PER_KEY = 5  # MAX_CONNECTIONS_PER_PLAY_KEY


def scenario(name, streams=1, viewers=0, clients=0, rate=0, mix="stats", secs=8, **extra):
    base = {"name": name, "streams": streams, "viewers": viewers, "clients": clients,
            "rate": rate, "mix": mix, "secs": secs, "tls": "none", "bitrate": "2500k",
            "churn": False}
    return base | extra


def suites():
    http = [scenario(f"{c} clients, {r}/s", clients=c, rate=r) for c, r in LEVELS]
    http += [
        scenario("max: /stats, 1 stream", clients=64),
        scenario("max: /stats, 100 streams", streams=100, clients=64),
        scenario("max: /stats-nginx, 1 stream", clients=64, mix="nginx"),
        scenario("max: Bearer per-stream JSON", clients=64, mix="bearer"),
        scenario("max: key and Bearer mixed, 100 streams", streams=100, clients=64, mix="mixed"),
        scenario("max: /stats-nginx, 500 viewers", viewers=500, clients=64, mix="nginx"),
        scenario("max: /stats-nginx, 50 streams with 10 viewers each", streams=50, viewers=500,
                 clients=64, mix="nginx"),
        scenario("max: /stats, 1000 clients", clients=1000),
        scenario("max: /stats, stream offline", streams=0, clients=64),
    ]
    streaming = [scenario("1 publisher, 0 viewers")]
    streaming += [scenario(f"1 publisher, {v} viewers", viewers=v, secs=15)
                  for v in (1, 10, 100, 1000)]
    streaming += [
        scenario("50 publishers, 0 viewers", streams=50),
        scenario("20 publishers, 200 viewers", streams=20, viewers=200, secs=15),
        scenario("1 publisher 8 Mbit/s, 100 viewers", viewers=100, bitrate="8000k", secs=15),
        scenario("RTMPS: 1 publisher, 100 viewers", viewers=100, tls="all", secs=15),
        scenario("RTMP + RTMPS: 1 publisher, 100 viewers", viewers=100, tls="mixed", secs=15),
    ]
    combined = [
        scenario("100 viewers", viewers=100, secs=15),
        scenario("100 viewers + 1000 req/s", viewers=100, clients=100, rate=1000, secs=15),
        scenario("100 viewers + 5000 req/s", viewers=100, clients=500, rate=5000, secs=15),
        scenario("100 viewers + 5000 req/s nginx XML", viewers=100, clients=500, rate=5000,
                 mix="nginx", secs=15),
        scenario("500 viewers + 10 req/s", viewers=500, clients=1, rate=10, secs=15),
        scenario("500 viewers + 1000 req/s", viewers=500, clients=100, rate=1000, secs=15),
        scenario("20 publishers, 200 viewers + 5000 req/s mixed", streams=20, viewers=200,
                 clients=500, rate=5000, mix="mixed", secs=15),
        scenario("RTMPS: 100 viewers + 1000 req/s", viewers=100, clients=100, rate=1000,
                 tls="all", secs=15),
        scenario("10 publishers, reconnecting viewers + 5000 req/s", streams=10, viewers=50,
                 clients=500, rate=5000, churn=True, secs=15),
    ]
    limit = [scenario("1 publisher, 5000 viewers", viewers=5000, secs=20)]
    soak = [scenario("soak", streams=5, viewers=100, clients=200, rate=2000, mix="mixed")]
    return {"http": http, "streaming": streaming, "combined": combined, "limit": limit,
            "soak": soak}


# ---------- processes ----------


def api(method, path, body=None):
    request = urllib.request.Request(
        f"http://127.0.0.1:{HTTP_PORT}{urllib.parse.quote(path)}", method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def wait_until(what, check, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if check():
                return
        except OSError:
            pass  # not listening yet
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {what}")


class Usage:
    """CPU, memory and context switches of one process from /proc."""

    def __init__(self, pid):
        self.at = time.monotonic()
        self.threads, self.switches = {}, 0
        for task in Path(f"/proc/{pid}/task").iterdir():
            try:
                stat = (task / "stat").read_text()
                status = (task / "status").read_text()
            except OSError:
                continue
            fields = stat.rsplit(") ", 1)[1].split()
            name = stat.split("(", 1)[1].rsplit(")", 1)[0].rstrip("-0123456789")
            self.threads[task.name] = (name, int(fields[11]) + int(fields[12]))
            self.switches += sum(int(n) for n in re.findall(r"ctxt_switches:\s+(\d+)", status))
        status = Path(f"/proc/{pid}/status").read_text()
        self.rss = int(re.search(r"VmRSS:\s+(\d+)", status)[1]) / 1024
        self.open_files = len(os.listdir(f"/proc/{pid}/fd"))
        self.peak = int(re.search(r"VmHWM:\s+(\d+)", status)[1]) / 1024

    def since(self, start):
        secs = self.at - start.at
        by_thread = {}
        for tid, (name, ticks) in self.threads.items():
            used = ticks - start.threads.get(tid, (name, 0))[1]
            by_thread[name] = by_thread.get(name, 0) + used * 100 / TICKS / secs
        return {"cpu_pct": sum(by_thread.values()), "cpu_pct_by_thread": by_thread,
                "threads": len(self.threads), "rss_mib": self.rss, "peak_rss_mib": self.peak,
                "open_files": self.open_files,
                "ctx_switches_per_s": (self.switches - start.switches) / secs}


class Bench:
    def __init__(self, args, work):
        self.args, self.work = args, Path(work)
        self.relay = Path(args.librtmp2_dir) / "target/release/examples/bench_relay"
        self.load = ROOT / "target/release/examples/stats_load"
        self.tls_ready = False

    def flv(self, bitrate):
        path = self.work / f"source-{bitrate}.flv"
        if not path.exists():
            subprocess.run(
                ["ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i",
                 "testsrc2=size=1280x720:rate=30", "-f", "lavfi", "-i", "sine=frequency=440",
                 "-t", "20", "-c:v", "libx264", "-preset", "veryfast", "-tune", "zerolatency",
                 "-b:v", bitrate, "-minrate", bitrate, "-maxrate", bitrate, "-bufsize", bitrate,
                 "-x264-params", "nal-hrd=cbr", "-g", "60", "-c:a", "aac", "-b:a", "128k", path],
                check=True)
        return path

    def certificate(self):
        cert, key = self.work / "cert.pem", self.work / "key.pem"
        if not cert.exists():
            subprocess.run(
                ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                 "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1",
                 "-keyout", key, "-out", cert], check=True, capture_output=True)
        return cert, key

    def start_server(self, binary, sc):
        run = self.work / "run"
        shutil.rmtree(run, ignore_errors=True)
        run.mkdir()
        env = os.environ | {
            "LRTMP2_API_TOKEN": TOKEN, "LRTMP2_DB": str(run / "server.db"),
            "LRTMP2_HTTP_BIND": f"127.0.0.1:{HTTP_PORT}",
            "LRTMP2_RTMP_BIND": f"127.0.0.1:{RTMP_PORT}",
            "LRTMP2_RTMP_MAX_CONNECTIONS": "10000",
            # Every generator client is its own address, so the per-address
            # limiter runs on every request without rejecting any.
            "LRTMP2_HTTP_TRUSTED_PROXIES": "127.0.0.1",
            "LRTMP2_HTTP_RATE_LIMIT_WINDOW_SECS": "1",
            "LRTMP2_HTTP_RATE_LIMIT_API": "10000", "LRTMP2_HTTP_RATE_LIMIT_STATS": "10000",
            "LRTMP2_HTTP_RATE_LIMIT_DEFAULT": "10000"}
        if sc["tls"] != "none":
            cert, key = self.certificate()
            env |= {"LRTMP2_TLS_ENABLED": "1", "LRTMP2_TLS_CERT_FILE": str(cert),
                    "LRTMP2_TLS_KEY_FILE": str(key), "LRTMP2_RTMPS_BIND": f"127.0.0.1:{RTMPS_PORT}"}
        top_fd = min(16384, resource.getrlimit(resource.RLIMIT_NOFILE)[0]) - 1
        # Linux doubles a process's descriptor table as descriptors are used, and
        # each step stalls a threaded process for milliseconds. A table that is
        # large enough from the start keeps a build that holds two descriptors
        # more from looking slower at the viewer count where the next step falls.
        with open(run / "server.log", "wb") as log:
            server = subprocess.Popen([Path(binary).resolve()], cwd=run, env=env, stdout=log,
                                      stderr=log,
                                      preexec_fn=lambda: os.close(os.dup2(0, top_fd)))
        wait_until("the server", lambda: api("GET", "/api/v1/health"))
        return server, run

    def url(self, sc, key, tls):
        if sc["tls"] == "all" or (sc["tls"] == "mixed" and tls):
            return f"rtmps://127.0.0.1:{RTMPS_PORT}/live/{key}"
        return f"rtmp://127.0.0.1:{RTMP_PORT}/live/{key}"

    def provision(self, sc):
        """Creates the streams and one play key per PLAYERS_PER_KEY viewers."""
        count = max(sc["streams"], 1)
        streams = [api("POST", "/api/v1/streams", {"id": f"bench{n}", "name": f"Bench {n}"})
                   for n in range(count)]
        urls = [[] for _ in streams]
        for n in range(-(-sc["viewers"] // PLAYERS_PER_KEY)):
            stream = streams[n % count]
            player = api("POST", f"/api/v1/streams/{stream['id']}/players", {"name": f"v{n}"})
            urls[n % count].append(self.url(sc, player["play_key"], tls=n % 2 == 1))
        return streams, [u for u in urls if u]

    def targets(self, sc, streams):
        lines = {
            "stats": lambda s: [f"/stats?key={s['stats_key']}"],
            "nginx": lambda s: [f"/stats-nginx?key={s['stats_key']}"],
            "bearer": lambda s: [f"/api/v1/streams/{s['id']}/stats\t{TOKEN}"],
        }
        lines["mixed"] = lambda s: list(itertools.chain.from_iterable(
            lines[k](s) for k in ("stats", "nginx", "bearer")))
        path = self.work / "targets.txt"
        path.write_text("\n".join(t for s in streams for t in lines[sc["mix"]](s)) + "\n")
        return path

    def run(self, binary, sc):
        procs = []
        server, run = self.start_server(binary, sc)
        try:
            streams, urls = self.provision(sc)
            source = self.flv(sc["bitrate"]) if sc["streams"] else None
            for n, stream in enumerate(streams[: sc["streams"]]):
                with open(run / f"publisher{n}.log", "wb") as log:
                    procs.append(subprocess.Popen(
                        ["ffmpeg", "-hide_banner", "-loglevel", "error", "-re", "-stream_loop",
                         "-1", "-i", source, "-c", "copy", "-f", "flv",
                         self.url(sc, stream["publish_key"], tls=n % 2 == 1)],
                        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=log))
            live = lambda s: api("GET", f"/api/v1/streams/{s['id']}/stats")["streams"]
            wait_until("the publishers",
                       lambda: all(live(s) and live(s)[0]["bitrate_kbps"] > 0
                                   for s in streams[: sc["streams"]]))
            if self.args.suite == "soak":
                result = self.soak(sc, server, run, streams, urls)
            else:
                result = self.measure(sc, server, streams, urls)
            result["publishers_lost"] = sum(p.poll() is not None for p in procs)
            return result
        finally:
            for proc in procs:
                proc.kill()
            for proc in procs:
                proc.wait()
            server.terminate()
            try:
                server.wait(20)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()

    def start_viewers(self, sc, urls, secs):
        """One bench_relay per stream; `churn` restarts it with short sessions."""
        env = os.environ | {"SSL_CERT_FILE": str(self.work / "cert.pem")}
        viewers = []
        for n, stream_urls in enumerate(urls):
            count = sc["viewers"] // len(urls) + (n < sc["viewers"] % len(urls))
            if not count:
                continue
            path = self.work / f"viewers{n}.txt"
            path.write_text("\n".join(stream_urls) + "\n")
            cmd = [str(self.relay), "--url-list", str(path), "--players", str(count)]
            if sc["churn"]:
                once = shlex.join([*cmd, "--run-secs", "1", "--warmup-ms", "100"])
                cmd = ["bash", "-c", f"end=$((SECONDS+{secs:.0f})); "
                       f"while ((SECONDS<end)); do {once}; done"]
            else:
                cmd += ["--run-secs", f"{secs:.0f}", "--warmup-ms", "2000"]
            viewers.append(subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE,
                                            stderr=subprocess.STDOUT, text=True))
        return viewers

    def start_load(self, sc, streams, secs):
        cmd = [self.load, "--addr", f"127.0.0.1:{HTTP_PORT}", "--targets",
               self.targets(sc, streams), "--clients", sc["clients"], "--rate", sc["rate"],
               "--secs", secs, "--spread-ips"]
        return subprocess.Popen([str(c) for c in cmd], stdout=subprocess.PIPE, text=True)

    def measure(self, sc, server, streams, urls):
        """Viewers join while the HTTP load is running. Without a target rate they
        join before it instead: the faster build would otherwise count more of the
        small answers from the time without viewers. The server's usage is taken
        over the `secs` in which both are in their steady state."""
        load, load_secs = None, sc["secs"] + 4 + GOP_SECS
        if sc["clients"] and (sc["rate"] or not sc["viewers"]):
            load = self.start_load(sc, streams, load_secs)
        # Join at a random point of the source's 2 s keyframe interval: the frames a
        # new viewer gets first, and with them the join time, depend on it.
        time.sleep(1 + random.uniform(0, GOP_SECS))
        viewers = self.start_viewers(sc, urls, load_secs)
        time.sleep(2)
        if sc["clients"] and not load:
            load = self.start_load(sc, streams, sc["secs"] + 1)
            time.sleep(0.5)
        before = Usage(server.pid)
        time.sleep(sc["secs"])
        result = {"server": Usage(server.pid).since(before)}
        if load:
            result["http"] = json.loads(load.communicate(timeout=120)[0])
            result["server"]["cpu_us_per_request"] = (
                result["server"]["cpu_pct"] * 1e4 / max(result["http"]["ok_rps"], 1))
        if viewers:
            result["viewers"] = parse_viewers([v.communicate(timeout=120)[0] for v in viewers])
        return result

    def soak(self, sc, server, run, streams, urls):
        """Constant load for --soak-minutes, sampled once a minute, then idle."""
        minutes = self.args.soak_minutes
        viewers = self.start_viewers(sc, urls, minutes * 62)
        samples, last_bytes = [], {}
        for minute in range(minutes):
            before = Usage(server.pid)
            load = self.start_load(sc, streams, 60)
            http = json.loads(load.communicate(timeout=180)[0])
            usage = Usage(server.pid).since(before)
            bitrates = []
            for s in streams:
                live = api("GET", f"/api/v1/streams/{s['id']}/stats")["streams"][0]
                if live["bytes_in"] <= last_bytes.get(s["id"], 0):
                    raise RuntimeError(f"bytes_in of {s['id']} did not grow")
                last_bytes[s["id"]] = live["bytes_in"]
                bitrates.append(live["bitrate_kbps"])
            sizes = {f.name: f.stat().st_size for f in run.glob("server.db*")}
            samples.append({"minute": minute + 1, "http": http, "server": usage,
                            "bitrate_kbps": [min(bitrates), max(bitrates)], "db_bytes": sizes,
                            "viewers_running": sum(v.poll() is None for v in viewers)})
            print(json.dumps(samples[-1]), flush=True)
        for viewer in viewers:
            viewer.terminate()
        for viewer in viewers:
            viewer.communicate()
        time.sleep(15)
        idle = Usage(server.pid)
        time.sleep(5)
        return {"samples": samples, "server": Usage(server.pid).since(idle)}


def parse_viewers(outputs):
    """Sums bench_relay's reports: one per stream, and per round with `churn`."""
    total = {"expected": 0, "playing": 0, "incomplete": 0, "gbps": 0.0, "min_fps": None}
    joins = []
    for out in outputs:
        for played, count, cut in re.findall(r"played=(\d+)/(\d+) incomplete=(\d+)", out):
            total["expected"] += int(count)
            total["playing"] += int(played)
            total["incomplete"] += int(cut)
        joins += [tuple(map(float, j)) for j in
                  re.findall(r"first frame\): avg=([\d.]+) p50=[\d.]+ p95=([\d.]+) "
                             r"p99=([\d.]+) max=([\d.]+)", out)]
        # Rounds follow each other, streams run side by side.
        rounds = [float(g) for g in re.findall(r"aggregate_gbps=([\d.]+)", out)]
        total["gbps"] += statistics.mean(rounds or [0.0])
        for fps in map(float, re.findall(r"avg_fps_per_player=([\d.]+)", out)):
            total["min_fps"] = fps if total["min_fps"] is None else min(total["min_fps"], fps)
    if joins:
        avg, p95, p99, peak = zip(*joins)
        total["join_ms"] = {"avg": statistics.mean(avg), "p95": max(p95), "p99": max(p99),
                            "max": max(peak)}
    return total


# ---------- report ----------

METRICS = [
    ("HTTP answers/s", ("http", "ok_rps"), "{:.0f}"),
    ("HTTP errors", ("http", "errors"), "{:.0f}"),
    ("latency min ms", ("http", "latency_ms", "min"), "{:.2f}"),
    ("latency p50 ms", ("http", "latency_ms", "p50"), "{:.2f}"),
    ("latency p95 ms", ("http", "latency_ms", "p95"), "{:.2f}"),
    ("latency p99 ms", ("http", "latency_ms", "p99"), "{:.2f}"),
    ("latency max ms", ("http", "latency_ms", "max"), "{:.2f}"),
    ("answer bytes", ("http", "avg_body_bytes"), "{:.0f}"),
    ("server CPU %", ("server", "cpu_pct"), "{:.1f}"),
    ("RTMP threads CPU %", ("server", "cpu_pct_by_thread", "rtmp-shard"), "{:.1f}"),
    ("CPU us/request", ("server", "cpu_us_per_request"), "{:.0f}"),
    ("RSS MiB", ("server", "rss_mib"), "{:.1f}"),
    ("peak RSS MiB", ("server", "peak_rss_mib"), "{:.1f}"),
    ("context switches/s", ("server", "ctx_switches_per_s"), "{:.0f}"),
    ("threads", ("server", "threads"), "{:.0f}"),
    ("viewers playing", ("viewers", "playing"), "{:.0f}"),
    ("viewers cut off early", ("viewers", "incomplete"), "{:.0f}"),
    ("join avg ms", ("viewers", "join_ms", "avg"), "{:.2f}"),
    ("join p95 ms", ("viewers", "join_ms", "p95"), "{:.2f}"),
    ("join p99 ms", ("viewers", "join_ms", "p99"), "{:.2f}"),
    ("lowest frames/s of a stream's viewers", ("viewers", "min_fps"), "{:.2f}"),
    ("delivered Gbit/s", ("viewers", "gbps"), "{:.3f}"),
    ("publishers lost", ("publishers_lost",), "{:.0f}"),
]


def lookup(result, path):
    if path == ("http", "errors") and "http" in result:
        return result["http"]["non_200"] + result["http"]["io_errors"]
    for key in path:
        result = result.get(key) if isinstance(result, dict) else None
    return result


def metric_row(runs, title, path, fmt):
    """One table row from the runs of each build; None where one has no values."""
    cells, medians = [], []
    for build in runs:
        values = [v for v in (lookup(r, path) for r in build) if v is not None]
        if not values:
            return None
        medians.append(statistics.median(values))
        spread = f" ({fmt.format(min(values))}-{fmt.format(max(values))})"
        cells.append(fmt.format(medians[-1]) + (spread if len(values) > 1 else ""))
    change = (f"{(medians[-1] / medians[0] - 1) * 100:+.1f} %"
              if len(runs) > 1 and medians[0] else "")
    return f"| {title} | " + " | ".join([*cells, change]) + " |"


def report(results):
    """Markdown: median (min-max over the repeats) per build, change of the last
    build against the first."""
    labels = list(dict.fromkeys(r["label"] for r in results if r["repeat"] == 0))
    lines = []
    for name in dict.fromkeys(r["scenario"]["name"] for r in results):
        lines += [f"### {name}", "", "| | " + " | ".join([*labels, "change"]) + " |",
                  "|---|" + "---:|" * (len(labels) + 1)]
        runs = [[r for r in results if (r["label"], r["scenario"]["name"]) == (label, name)]
                for label in labels]
        lines += filter(None, (metric_row(runs, *metric) for metric in METRICS))
        lines += ["", *soak_table([r for r in results if r["scenario"]["name"] == name])]
    return "\n".join(lines)


def soak_table(results):
    """About ten evenly spaced minutes of each soak run, for spotting a drift."""
    results = [r for r in results if "samples" in r]
    if not results:
        return []
    lines = ["| build | minute | answers/s | errors | p50 ms | p99 ms | CPU % | RSS MiB "
             "| open files | WAL MiB | viewer processes |", "|---|" + "---:|" * 10]
    for r in results:
        samples = r["samples"]
        step = max(1, len(samples) // 10)
        for s in [s for s in samples if s["minute"] == 1 or s["minute"] % step == 0]:
            http, server = s["http"], s["server"]
            wal = s["db_bytes"].get("server.db-wal", 0) / 2**20
            lines.append(
                f"| {r['label']} | {s['minute']} | {http['ok_rps']:.0f} "
                f"| {http['non_200'] + http['io_errors']} | {http['latency_ms']['p50']:.2f} "
                f"| {http['latency_ms']['p99']:.2f} | {server['cpu_pct']:.1f} "
                f"| {server['rss_mib']:.1f} | {server['open_files']} | {wal:.1f} "
                f"| {s['viewers_running']} |")
    return [*lines, ""]


# ---------- commands ----------


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--server", action="append", default=[], metavar="LABEL=PATH")
    parser.add_argument("--suite", choices=suites(), default="http")
    parser.add_argument("--only", default="", help="regex on scenario names")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--librtmp2-dir", default=str(ROOT.parent / "librtmp2"))
    parser.add_argument("--secs", type=int, help="measured seconds per run")
    parser.add_argument("--soak-minutes", type=int, default=5)
    parser.add_argument("--report", action="store_true",
                        help="only print the report of the results on stdin")
    args = parser.parse_args()
    if args.report:
        print(report(json.load(sys.stdin)))
        return
    if not args.server:
        parser.error("--server is required")
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    servers = {label: path for label, _, path in (s.partition("=") for s in args.server)}
    results = []
    with tempfile.TemporaryDirectory(prefix="stats-bench-") as work:
        bench = Bench(args, work)
        for sc in suites()[args.suite]:
            if not re.search(args.only, sc["name"]):
                continue
            sc["secs"] = args.secs or sc["secs"]
            for repeat in range(args.repeat):
                # Alternate the order, so no build always gets the warmer machine.
                order = list(servers.items())[:: -1 if repeat % 2 else 1]
                for label, binary in order:
                    r = bench.run(binary, sc)
                    results.append({"scenario": sc, "label": label, "repeat": repeat} | r)
                    RESULTS.write_text(json.dumps(results, indent=1))
                    print(f"done: {sc['name']} [{label}, run {repeat + 1}]", flush=True)
    print(report(results))


if __name__ == "__main__":
    main()
