# run.sh <worktree> FROM COUNT [STEPS]: one, two and three levels
S=${S:?the directory of the worktrees}; t=$1; mkdir -p $S/dump-m-$t; cd $S/$t/rust/dialog-notation
for d in 1 2 3; do REFS=1 DUMP=$S/dump-m-$t DEEP=$d FROM=$((d*1000+$2)) TO=$((d*1000+$2+$3)) STEPS=${4:-12} timeout 560 $S/zm-$t zz_moves::zz_moves --exact --nocapture > $S/m-$t-$d.txt 2>&1 & done; wait
grep -ah "TOTAL\|^Error" -A3 $S/m-$t-?.txt | grep -v "^test\|^--\|^$" | cut -c1-420
grep -ah "^REF" $S/m-$t-?.txt | cut -c1-120 | sort | uniq -c | sort -rn | head -5
