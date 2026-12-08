#!/bin/sh
# The remaining measurements, one after another so they do not share the
# machine: commit A/B, catalog A/B (3 interleaved rounds, then one sweep
# of the build without the variant), then N = 100,000. Before it: the
# K sweep, `sweep.py runs/read overlap-read 1000 1,2,4,8,16,32 3 main,split`
# and the same at 10000 for K = 1,4,16 (3 runs) and 2,8,32 (1 run).
cd "$TMPDIR/split" || exit 1
export PERF_BIN=perf-split2
mkdir -p runs/catalog
python3 -I sweep.py runs/commit overlap-commit 1000,10000 1,16 3 main,split
for r in 0 1 2; do
  for v in main split; do
    dir="runs/catalog/$v-r$r"
    [ -d "$dir" ] && continue
    if [ "$v" = split ]; then
      DIALOG_PERF_RETIRED=1 DIALOG_TREE_VALUE_ORDER=1 ./perf-split2 sweep --no-callgrind --out-dir "$dir" 2> "$dir.log" || echo "FAILED $dir"
    else
      DIALOG_PERF_RETIRED=1 ./perf-split2 sweep --no-callgrind --out-dir "$dir" 2> "$dir.log" || echo "FAILED $dir"
    fi
    echo "catalog $v r$r done"
  done
done
[ -d runs/catalog/old-r0 ] || { ./perf-main sweep --no-callgrind --out-dir runs/catalog/old-r0 2> runs/catalog/old-r0.log || echo "FAILED old"; echo "catalog old done"; }
python3 -I sweep.py runs/read overlap-read 100000 1,16 1 main,split
echo queue done
# Run beside the queue in the sitting: the one-transaction seed, and the
# one-row commits from a later build that adds `overlap-append` (copied to
# perf-split3; the read and commit code is the same).
python3 -I sweep.py runs/commit1 overlap-commit 300 1,16 3 main,split
PERF_BIN=perf-split3 python3 -I sweep.py runs/append overlap-append 1000,10000 1,16 3 main,split
python3 -I assemble.py results.md
