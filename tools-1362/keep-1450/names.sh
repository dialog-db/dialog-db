# names.sh WORKTREE SEED COUNT [NAMINGS]: views whose premises form rings, each
# drawn as it is and with its variables named anew. What is drawn must be the same.
S=${S:?the directory of the worktrees}; K=$S/keep-1450; O=$S/out-1450; mkdir -p $O; n=$2; m=${4:-5}
python3 $K/rings.py $2 $3 $O/r-$n $O/rf-$n
python3 $K/names.py gen $O/r-$n 9 $3 $m $O/n-$n
cd $S/$1/rust/dialog-notation && FACTS=$O/rf-$n CASES=$O/n-$n $S/zv-$1 view::zz_own::zz_case --exact --nocapture > $O/no-$n 2>&1
python3 $K/names.py judge $m $O/n-$n $O/no-$n
