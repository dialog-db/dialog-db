S=${S:?the directory of the worktrees}; t=$1; shift; cd $S/$t/rust/dialog-notation
for on in "" s c d k t sckdt; do ON=$on FROM=$1 TO=$2 STEPS=${3:-8} DUMP=$S/dump-$t timeout 560 $S/zv-$t zz_own::zz_own --exact --nocapture > $S/o-$t-$on.txt 2>&1 & done; wait
for on in "" s c d k t sckdt; do grep -a "TOTAL\|panicked\|Error" $S/o-$t-$on.txt; echo "   first order: wrong $(grep -c '^WRONG' $S/o-$t-$on.txt) order $(grep -c '^ORDER' $S/o-$t-$on.txt) live $(grep -c '^LIVE' $S/o-$t-$on.txt)"; done
