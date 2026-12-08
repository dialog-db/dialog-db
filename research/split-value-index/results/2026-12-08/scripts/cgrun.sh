#!/usr/bin/env bash
# One overlap run under callgrind, its measured phase cut into the
# segments the harness closes (`dialog_perf_segment`), summarised to a
# TSV and the dump files removed.
#
#   cgrun.sh <out-dir> <scenario> <N> <K> <main|split> <round> [kinds]
#
# Seeding runs uninstrumented (--instr-atstart=no; the harness starts
# instrumentation just before the measured phase). Writes
# <out-dir>/<scenario>-n<N>-k<K>-<variant>-r<round>.{json,err,tsv}; the TSV
# holds one line per interval: label, collected, allocator, outside.
set -euo pipefail
out=$1 scenario=$2 n=$3 k=$4 variant=$5 round=$6 kinds=${7:-}
perf=${PERF_BIN:?set PERF_BIN to the perf binary}
name="$scenario-n$n-k$k-$variant-r$round"
dir=$(mktemp -d "$out/.$name.XXXX")
env=(DIALOG_PERF_K="$k")
[ "$variant" = split ] && env+=(DIALOG_TREE_VALUE_ORDER=1)
[ -n "$kinds" ] && env+=(DIALOG_PERF_ONLY="$kinds")
[ -n "${EXTRA_ENV:-}" ] && env+=($EXTRA_ENV)
start=$(date +%s)
env "${env[@]}" valgrind --tool=callgrind --instr-atstart=no \
  --collect-atstart=no --toggle-collect=dialog_perf_measured \
  --cache-sim=no --dump-before=dialog_perf_segment \
  --callgrind-out-file="$dir/cg" \
  "$perf" run "$scenario" --size "$n" >"$out/$name.json" 2>"$out/$name.err"
labels=$(grep '^segment ' "$out/$name.err" | cut -d' ' -f2 || true)
{
  i=1
  for label in $labels; do
    printf '%s\t%s\n' "$label" "$("$perf" callgrind "$dir/cg.$i" | cut -d' ' -f2- | tr ' ' '\t')"
    i=$((i + 1))
  done
  printf 'tail\t%s\n' "$("$perf" callgrind "$dir/cg" | cut -d' ' -f2- | tr ' ' '\t')"
} >"$out/$name.tsv"
rm -rf "$dir"
echo "$name $(( $(date +%s) - start ))s"
