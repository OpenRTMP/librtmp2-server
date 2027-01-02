# Benchmark data

Machine-readable results of the cross-server sweep, published by the
[`Benchmarks`](../.github/workflows/benchmarks.yml) workflow. This file is the entry point for
rerunning or citing the numbers; the full tables and the reading rules live in
[`BENCHMARKS.md`](../BENCHMARKS.md) and [`docs/ci-benchmarks.md`](../docs/ci-benchmarks.md).

## Files

| File                  | What it is                                                                                            |
| --------------------- | ----------------------------------------------------------------------------------------------------- |
| `latest.json`         | Newest run on `main`, overwritten on every merge. The website shows it as the "next release preview". |
| `releases/<tag>.json` | One file per release, normally written once. Only a `release_tag` re-measurement replaces it.         |

`schema: 1` fields: `repo`, `kind` (`main` / `release` / ...), `version`, `tag`, `commit`, `date`,
`run_url`, `run_attempt`, `deps` (librtmp2 version the server was built on), `environment`,
`suites` (Criterion microbenchmarks), `sweep` (cross-server), `ab` (this version and the previous
release, measured alternately on the same machine).

```text
handshake, play_handshake : {server: [handshakes/s, avg, p50, p95, p99]}   ms unless stated
join                      : {viewers: {server: [avg ms, p95 ms, frames/viewer]}}
load                      : {viewers: {server: [join avg ms, join p95 ms, frames/viewer, CPU %, peak RSS MiB]}}
versions                  : {server: {version, detail, language}}          <- the pinned peer versions
params                    : {"load viewers", publisher}                    <- the load parameters used
ab                        : {base, rounds, metrics: {name: {lower_is_better, base: [...], head: [...]}}}
```

`environment` carries `cpu`, `vcpus`, `ram_gib`, `kernel`, `rustc`, `runner` and `shared_vm`. Those
fields plus `versions` and `params` are what makes a single file citable on its own: no need to read
the workflow that produced it.

## What a sweep measures

- **handshake** - connect + publish handshakes per second and their latency percentiles,
  `count=120, concurrency=30`.
- **play_handshake** - the same for connect + play.
- **join** - late-joiner latency for batches of 1 / 25 / 100 viewers joining together, plus frames
  per viewer. The tier is the number of viewers joining in that batch, not a number of pre-existing
  subscribers.
- **load** - 500 / 1000 / 2000 viewers: join latency, frames per viewer, and the server's CPU and
  peak RSS measured over one fixed window.

Every server is driven by the same client (`bench_handshake` / `bench_relay` from librtmp2, built
from the version in `Cargo.lock`) and the same ffmpeg source stream (`params.publisher`).
Competitors are pinned in the workflow `env:` block and recorded per file under `sweep.versions`, so
a difference between two files is attributable.

## Rerun it on your own machine

```bash
# librtmp2 must be a sibling checkout of librtmp2-server
git clone https://github.com/OpenRTMP/librtmp2-server
git clone https://github.com/OpenRTMP/librtmp2
cd librtmp2-server
# build the same client version the published sweep used
LIBRTMP2_VERSION="$(awk '/^name = "librtmp2"$/{getline; split($0, a, "\""); print a[2]; exit}' Cargo.lock)"
git -C ../librtmp2 checkout "v${LIBRTMP2_VERSION}"
(cd ../librtmp2 && cargo build --release --examples)
cargo build --release
scripts/run_rtmp_benchmarks.sh /tmp/bench
```

Competitor binaries are optional and skipped with a warning when absent: `MEDIAMTX_BIN`, `SRS_BIN`,
`LIVEFORGE_BIN`, or nginx from the distro (`libnginx-mod-rtmp`) / `NGINX_BIN` + `NGINX_RTMP_MODULE`.
Common knobs: `BENCH_SERVERS`, `BENCH_PHASES`, `LOAD_VIEWERS`, `LOAD_RUN_SECS`. The script header
lists all of them.

To get a JSON file like the published ones, save the script's output as `sweep.log` in the
repository root, then collect it. `--kind manual` marks the run as hand-started, and `--repo` must
name this repository so `deps.librtmp2` is recorded:

```bash
scripts/bench_report.py collect --kind manual --repo OpenRTMP/librtmp2-server
```

The "no Criterion results" warning is expected if you only ran the sweep. Then run
`scripts/bench_sweep.py merge`; pass the same peer versions with
`--version KEY=VERSION|DETAIL|LANGUAGE` and the load parameters with `--param NAME=VALUE`. `merge`
writes the `sweep` key into `results.json` and refuses to write an incomplete sweep.

## Before you compare

- **Within one run, not across runs.** A GitHub-hosted runner is a shared VM. The published
  comparison band is 5 % (same CPU, vCPUs, rustc and runner image), 10 % (toolchain or image
  changed) and 25 % (different hardware).
- **One run, no repetitions.** Treat single-digit differences as noise.
- **The client shares the host.** `bench_relay` runs one thread per viewer on the same machine as
  the server under test, and all viewers share one link. Server CPU/RSS are measured in a window
  after the viewers joined.
- **CI numbers are not the `BENCHMARKS.md` hand-run tables.** Different hardware, different method.

## Citing a number

Quote the file, not the website table:

```text
librtmp2-server <version> (<commit sha>) on <cpu>, <vcpus> vCPUs, <kernel>,
measured <date>; MediaMTX <version>, SRS <version>, nginx <version>,
LiveForge <version>; parameters: <params>.
Source: https://github.com/OpenRTMP/librtmp2-server/blob/main/bench/<file>.json
```

Everything in that sentence is in the file. If a value is missing from the file you are looking at,
the row was not measured in that run - do not fill it in from another one.

## Limits

- Competitor rows exist only when the competitor built and completed the leg; a missing row means
  "not measured", never "failed".
- The sweep does not cover RTMPS, Enhanced RTMP codecs or TLS handshakes; it is an ingest and
  fan-out benchmark, not a feature test. Interop coverage is in
  [`docs/interop.md`](https://github.com/OpenRTMP/librtmp2/blob/main/docs/interop.md).
- No power/thermal control and no CPU pinning: absolute values belong to the machine, ratios belong
  to the software.
