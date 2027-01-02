#!/usr/bin/env bash
# Measures two librtmp2-server builds alternately on the same machine, so their
# difference does not come from the hardware of two separate benchmark runs.
#
#   scripts/bench_ab.sh <base_binary> <head_binary> <rounds> <log_dir>
#
# Every measurement is a full librtmp2-server leg of run_rtmp_benchmarks.sh with
# a freshly started server. The order swaps every round (base head, head base,
# ...), so a machine that slows down over time affects both builds alike. Writes
# <log_dir>/<round>-base.log and <round>-head.log for `bench_sweep.py ab`.
# LIBRTMP2_DIR, LOAD_VIEWERS, PERF_STAT, ... are passed on to the sweep script.
set -euo pipefail

declare -A binary
binary[base]="$(realpath "${1:?base binary}")"
binary[head]="$(realpath "${2:?head binary}")"
rounds="${3:?rounds}"
logs="${4:?log directory}"
[[ "$rounds" =~ ^[1-9][0-9]*$ ]] || { echo "error: rounds must be a positive number" >&2; exit 2; }
mkdir -p "$logs"
# `bench_sweep.py ab` reads every log in there, also those of an earlier run.
if compgen -G "$logs/*-base.log" >/dev/null || compgen -G "$logs/*-head.log" >/dev/null; then
  echo "error: $logs already holds round logs" >&2
  exit 2
fi

failed=0
for ((round = 1; round <= rounds; round++)); do
  order="base head"
  ((round % 2)) || order="head base"
  for side in $order; do
    echo "--- round $round of $rounds: $side"
    work="$(mktemp -d)"
    # A failed leg only costs its own rows; the others are still compared.
    SERVER_BIN="${binary[$side]}" BENCH_SERVERS=lrtmp2-server \
      "$(dirname "${BASH_SOURCE[0]}")/run_rtmp_benchmarks.sh" "$work" \
      >"$logs/$round-$side.log" 2>&1 || { failed=1; tail -n 20 "$logs/$round-$side.log"; }
    rm -rf "$work"
  done
done
exit "$failed"
