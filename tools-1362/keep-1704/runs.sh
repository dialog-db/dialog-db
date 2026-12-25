S=${S}
cd $S/keep-1688; cp p900 $S/keep-1704/p900; cp ph3 $S/keep-1704/ph3; python3 keys.py gen 2100 150 3 $S/keep-1704/p2100 >/dev/null; python3 keys.py gen 2600 80 2 $S/keep-1704/p2600x x > /dev/null
for w in f67 int; do for p in p900 ph3 p2100 p2600x; do bash $S/keep-1704/r.sh $w $p 900; done; done; echo KEYSEND
for w in f67 int; do bash $S/keep-1671/put50.sh $w; cp $S/zy-$w $S/zy4-$w; done; echo BUILT
run(){ w=$1; a=$2; n=$3; t=$4; for s in $(seq $a $((a+n-1))); do timeout 120 $S/zy-$w $s 1 3 2>&1 || echo "TIMEOUT $s"; done > $S/ci/p-$w-$t; }
for w in f67 int; do run $w 40001 50 whole; run $w 45001 120 fresh; done; echo RUNSEND
