#!/usr/bin/env bash
# The forced-run census (DIALOG_PERF_RUNS) of the tree each scenario leaves,
# per salt and size. Appends to $OUT/census.tsv: scenario, size, salt,
# region, frames, runs, entries, run entries, longest run (entries); and,
# for region `all`, leaves and leaves in runs in two more columns.
#
# Usage: census.sh <perf binary> <out dir> <salts, comma-separated, `-` for
#        none> [scenario:size ...] (default: every catalog scenario at its
#        catalog size)
set -uo pipefail
BIN=$1 OUT=$2 SALTS=$3; shift 3
mkdir -p "$OUT"
if [ $# -eq 0 ]; then
  set -- $("$BIN" list | awk '{print $1":"$3}')
fi
for salt in ${SALTS//,/ }; do
  for point in "$@"; do
    scenario=${point%%:*} size=${point##*:}
    log="$OUT/$scenario-$size-$salt.log"
    if [ "$salt" = "-" ]; then
      DIALOG_PERF_RUNS=1 "$BIN" run "$scenario" --size "$size" >/dev/null 2>"$log"
    else
      DIALOG_PERF_SALT=$salt DIALOG_PERF_RUNS=1 "$BIN" run "$scenario" --size "$size" >/dev/null 2>"$log"
    fi
    awk -v s="$scenario" -v z="$size" -v t="$salt" '
      /^runs\./ { split($1, p, "."); v[p[2], p[3]] = $2; seen[p[2]] = 1 }
      END {
        for (r in seen)
          printf "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\n", s, z, t, r,
            v[r, "frames"], v[r, "runs"], v[r, "entries"], v[r, "run_entries"],
            v[r, "longest"], v[r, "leaves"], v[r, "run_leaves"]
      }' "$log" >>"$OUT/census.tsv"
  done
done
