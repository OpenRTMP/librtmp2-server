# CI benchmarks

`.github/workflows/benchmarks.yml` runs the HTTP API microbenchmarks and the cross-server sweep
(`scripts/run_rtmp_benchmarks.sh`: librtmp2-server against nginx-rtmp, MediaMTX, SRS and LiveForge,
same client, same ffmpeg source) on a GitHub-hosted runner. It also builds the previous release and
measures it in the same job, so the comparison between versions does not depend on which CPU the
runner has.

| Trigger                                                                      | What happens                                                                                                                                                                                                                                                                                               | Published?                                             |
| ---------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------ |
| Merge to `main`                                                              | Microbenchmarks + sweep run, the _CI benchmarks_ block in [`BENCHMARKS.md`](../BENCHMARKS.md) is rewritten (a `docs(bench)` commit by `github-actions[bot]`), the run is stored as `bench/latest.json` in the same commit                                                                                  | yes — `BENCHMARKS.md` + website "next release" preview |
| Release                                                                      | `release.yml` calls the workflow in its own job after the GitHub Release exists, so the Docker image never waits for it. Results are attached to the release as `bench-results-<tag>.json` and `BENCHMARKS-<tag>.md`, appended to the release notes, and recorded as `bench/releases/<tag>.json` on `main` | yes — on the release                                   |
| _Actions → Benchmarks → Run workflow_                                        | Runs and shows the comparison in the **job summary** (and log). Nothing is committed, uploaded to a release, or recorded under `bench/`. Inputs: skip the sweep, pick servers and viewer counts, pick the version to compare with (`compare_with`) and the number of rounds (`ab_rounds`)                                                                                                          | no                                                     |
| _Actions → Benchmarks → Run workflow_ with **`release_tag`** (e.g. `v0.6.5`) | Re-measures a published release: builds the tag, runs the full sweep, replaces the benchmark asset and block of the GitHub Release and `bench/releases/<tag>.json` (only if every server has results; otherwise the run fails and nothing is replaced). Use it when a release was measured incompletely    | yes — release notes + website                          |
| Pull request                                                                 | Microbenchmarks only, same as a manual run                                                                                                                                                                                                                                                                 | no                                                     |

## What the sweep uses

- **librtmp2-server:** the commit under test, built `--release --locked`.
- **Client:** `bench_handshake` / `bench_relay` from the librtmp2 version in `Cargo.lock` (tag
  `v<version>`).
- **Competitors**, pinned in the workflow's `env:` block so a run only changes when we change them,
  always the newest release: nginx-rtmp (latest nginx release plus nginx-rtmp-module,
  `worker_processes 1`), SRS and LiveForge built from source and cached, MediaMTX release binary
  (checksum-verified). If a competitor cannot be built, the sweep skips it and the tables simply
  have no row for it; librtmp2-server's rows are required.
- **Load steps:** 500 / 1000 / 2000 viewers by default.

## Reading the comparison

- 🟢 better, 🔴 worse, ⚪ within the noise band. Latency/CPU/memory: lower is better; handshakes per
  second and frames per viewer: higher is better.
- **librtmp2-server vs the previous release:** both versions run alternately in the same job, by
  default five rounds each with a fresh server every time
  ([`scripts/bench_ab.sh`](../scripts/bench_ab.sh)). The table shows the medians. A change is marked
  🟢 or 🔴 if it is over 5 % and an exact rank-sum test gives p < 0.05, which takes at least four
  rounds. With this many metrics, one of them can still cross that line by chance; run the workflow
  again before acting on a single value.
- **Microbenchmarks:** the noise band is 5 % in the same job or when both runs used the same CPU
  model, vCPU count, rustc and runner image, and 10 % when the toolchain or image changed, plus the
  Criterion confidence intervals. Runs on different hardware are not compared.
- If the previous release could not be measured in the job, its recorded results are used under the
  same rules, with at least 10 % for the sweep.
- A _Comparable_ line above the tables states which case applies, and the header lists CPU model,
  vCPUs, RAM, kernel, rustc and runner image of the run. A GitHub-hosted runner is a shared VM:
  compare servers **within** a run, and look for consistent changes across runs rather than single
  values.
- The CI numbers are not comparable with the hand-run tables in `BENCHMARKS.md` (different machine).

## Statistics endpoints

`.github/workflows/stats-benchmarks.yml` compares two builds with
[`scripts/stats_bench.py`](../scripts/stats_bench.py). It runs by hand (_Actions → Stats benchmarks
→ Run workflow_, with the two refs to compare) and on pull requests that change the benchmark itself
(without the soak tests), and publishes nothing: the tables are in the job summary, the raw data in
the artifacts.

| Suite       | Contents                                                                                |
| ----------- | --------------------------------------------------------------------------------------- |
| `http`      | 1 to 5000 clients at 10 to 50000 requests per second, and the maximum rate per endpoint |
| `streaming` | Publishers and viewers over RTMP and RTMPS without statistics requests                  |
| `combined`  | Both at once, including reconnecting viewers                                            |
| `limit`     | 5000 viewers on one stream                                                              |
| `soak`      | Constant mixed load for 5, 30 and 60 minutes, sampled every minute                      |

Both builds run alternately in the same job; the tables show the median of the repeats with their
range. The load generator, ffmpeg and the viewers share the runner's CPUs with the server, so the
highest levels show what the whole machine can do. Offered and achieved request rates are both
listed.

To run it locally:

```bash
cargo build --release --bins --example stats_load
(cd ../librtmp2 && cargo build --release --example bench_relay)
scripts/stats_bench.py --server before=/path/to/old --server after=target/release/librtmp2-server \
    --suite http --repeat 3
```

## Data

Results are plain files on `main` (committed by
[`scripts/push-bench-data.sh`](../scripts/push-bench-data.sh)):

```text
bench/latest.json            newest run on main, overwritten on every merge
bench/releases/<tag>.json    one file per release; normal runs never rewrite it, a `release_tag` re-measurement with a complete sweep replaces it
```

openrtmp.org reads `latest.json` (this repo and librtmp2) to offer the newest CI run next to its
release snapshots.

[`scripts/bench_report.py`](../scripts/bench_report.py) collects Criterion output, fetches the
baselines, renders the Markdown and splices it into `BENCHMARKS.md` / the release notes;
[`scripts/bench_sweep.py`](../scripts/bench_sweep.py) parses the sweep log and the alternating
rounds. Both use only the Python
standard library.

## Notes

- The release tag is **not** moved after the benchmark finished: the Docker image and the release
  tarballs are built from the tagged commit, and re-pointing a published tag would make the tag
  disagree with them. The release numbers are therefore attached to the GitHub Release (and recorded
  under `bench/releases/` on `main`) instead of living in the tagged source tree.
- Pushing the `BENCHMARKS.md` and `bench/` updates to `main` needs `contents: write` and a `main`
  that accepts pushes from `github-actions[bot]`. If branch protection blocks it, the job prints a
  warning and the numbers are still in the job summary and, if the push worked, in `bench/`.
- A sweep takes a while (five servers, three load steps each, then the rounds against the previous
  release: about 45 minutes in total); a new merge to `main` cancels a
  still-running sweep of the previous merge.
