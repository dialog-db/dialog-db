#!/bin/bash
# all.sh <dir> <program of 0.5.1> <program of this release> <prefix> : all paths
# absolute. <dir> holds what `grid.py lines` wrote. 0.5.1 writes the spaces once,
# then every row runs, four at a time, and the ends are judged.
HERE=$(cd "$(dirname "$0")" && pwd)
D=$1; OLD=$2; P=$3; O=$4; T=/dev/shm/g/spaces-$(basename $D); mkdir -p $T
if [ ! -e $T/done ]; then
  GRID_BASE=1 GRID_TO=$T bash "$HERE/ns.sh" 0 $OLD write --exact --nocapture > $D/base.log 2>&1 || exit 1
  split -n r/4 -d $D/old.txt $D/old.
  for i in 0 1 2 3; do [ -s $D/old.0$i ] && GRID_LINES=$D/old.0$i GRID_TO=$T bash "$HERE/ns.sh" $i $OLD write --exact --nocapture > $D/old$i.log 2>&1 & done; wait
  grep -h "GRIDVOID\|rror\|panicked" $D/old?.log | head; [ $(cat $D/old?.log | grep -c GRIDDONE) = 4 ] || { echo "0.5.1 did not finish"; exit 1; }
  cp $T/names-old.json $D/; touch $T/done
fi
rm -f $D/$O.?.out $D/new.0?; split -n r/4 -d $D/new.txt $D/new.
for i in 0 1 2 3; do GRID_OUT=$D/$O.$i.out GRID_LINES=$D/new.0$i GRID_TO=$T bash "$HERE/ns.sh" $i $P run --exact --nocapture > $D/$O.$i.log 2>&1 & done; wait
grep -h GRIDNAMES $D/$O.0.log | sed 's/^GRIDNAMES //' > $D/$O.names.json
echo "finished: $(cat $D/$O.?.log | grep -c GRIDDONE) of 4"; python3 -I "$HERE/grid.py" judge $D $D/names-old.json $D/$O.names.json $D/$O.?.out > $D/$O.txt; head -60 $D/$O.txt
