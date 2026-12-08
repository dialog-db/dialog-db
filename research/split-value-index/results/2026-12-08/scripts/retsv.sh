#!/usr/bin/env bash
# Summarise the dumps a cgrun.sh run left behind (its summary step
# failed) into the TSV cgrun.sh writes, and remove them.
#   retsv.sh <out-dir>
set -euo pipefail
perf=${PERF_BIN:?set PERF_BIN to the perf binary}
for dir in "$1"/.*.*; do
  [ -f "$dir/cg" ] || continue
  name=$(basename "$dir"); name=${name#.}; name=${name%.*}
  # only a run that finished: valgrind wrote its summary to the .err
  grep -q 'Collected :' "$1/$name.err" || continue
  labels=$(grep '^segment ' "$1/$name.err" | cut -d' ' -f2 || true)
  {
    i=1
    for label in $labels; do
      printf '%s\t%s\n' "$label" "$("$perf" callgrind "$dir/cg.$i" | cut -d' ' -f2- | tr ' ' '\t')"
      i=$((i + 1))
    done
    printf 'tail\t%s\n' "$("$perf" callgrind "$dir/cg" | cut -d' ' -f2- | tr ' ' '\t')"
  } >"$1/$name.tsv"
  rm -rf "${dir:?}"
  echo "$name"
done
