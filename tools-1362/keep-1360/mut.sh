S=${S:?the directory of the worktrees}; cd $S
x() { grep -oE "\(/[^)]*$1[^)]*\)" $2 | tr -d '()' | tail -1; }
Q=$(x '/dialog_query' mu1.log); R=$(x '/dialog_repository' mu1.log); L=$(x '/levels' mu2.log); V=$(x '/view-' mu2.log)
echo "$Q $R $L $V"
for m in base nofixed never noothers nowritten fixedwhole novalue manyattr manyfield optional nonested norootwhole negated foldtwice; do
 for p in "dialog-query $Q affected fold" "dialog-repository $R paging_tests" "dialog-notation $L" "dialog-notation $V"; do set -- $p; d=$1; b=$2; shift 2
  o=$(cd $S/wh/rust/$d; MU=$m timeout 120 $b $@ 2>&1); echo "$m $d $(basename $b | cut -c1-12) $(echo "$o" | grep 'test result' | cut -d. -f2 | cut -c1-40) $(echo "$o" | grep -E '^test .*FAILED' | awk '{print $2}' | sed 's/.*:://' | head -4 | tr '\n' ' ')"; done; done
