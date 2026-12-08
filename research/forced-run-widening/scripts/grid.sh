#!/usr/bin/env bash
# One callgrind run per point of the grid, four at a time. Each writes
# $OUT/<path>-<region>-L<run>-n<edits>-s<seed>.cg and a line to
# $OUT/points.tsv: path, region, run, edits, seed, collected instructions,
# merges, re-cuts, taken, root.
#
# Usage: grid.sh <harness binary> <out dir> <runs> <edits> <paths> <regions> <seeds>
# with the lists comma-separated, e.g.
#   grid.sh frc-main out 1200,2400,4800,9600 1,4,16,64,256 integrate,replay run,plain 1
set -euo pipefail
BIN=$1 OUT=$2
mkdir -p "$OUT"
one() {
  local path=$1 region=$2 run=$3 edits=$4 seed=$5
  local name="$path-$region-L$run-n$edits-s$seed"
  local log="$OUT/$name.log"
  FRC_RUN=$run FRC_EDITS=$edits FRC_PATH=$path FRC_REGION=$region FRC_SEED=$seed \
    valgrind --tool=callgrind --collect-atstart=no \
      --toggle-collect=forced_run_cost_measured --cache-sim=no \
      --callgrind-out-file="$OUT/$name.cg" \
      "$BIN" --ignored --exact tree::transient::forced_run_cost::forced_run_cost --nocapture \
      >"$log" 2>&1
  local ir; ir=$(grep -m1 '^totals:' "$OUT/$name.cg" | awk '{print $2}')
  local line; line=$(grep '^frc' "$log")
  local merges recuts taken root
  merges=$(sed 's/.* merges=\([0-9]*\).*/\1/' <<<"$line")
  recuts=$(sed 's/.* recuts=\([0-9]*\).*/\1/' <<<"$line")
  taken=$(sed 's/.* taken=\([0-9]*\).*/\1/' <<<"$line")
  root=$(sed 's/.* root=\(.*\)/\1/' <<<"$line")
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$path" "$region" "$run" "$edits" "$seed" "$ir" "$merges" "$recuts" "$taken" "$root" >>"$OUT/points.tsv"
}
export -f one
export BIN OUT
for seed in ${7//,/ }; do for run in ${3//,/ }; do for edits in ${4//,/ }; do
  for path in ${5//,/ }; do for region in ${6//,/ }; do
    echo "$path $region $run $edits $seed"
  done; done
done; done; done | xargs -P 4 -n 5 bash -c 'one "$@"' _
