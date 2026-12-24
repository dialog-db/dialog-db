# run.sh WORKTREE SEED COUNT ORDERS FACTSEED [loops]: random views, drawn and judged
# run.sh WORKTREE hand: the cases by hand
# run.sh WORKTREE two: rows reached by two ways (hc10 to hc12), drawn and not judged
S=${S:?the directory of the worktrees}; K=$S/keep-1450; O=$S/out-1450; mkdir -p $O; t=$1
if [ "$2" = two ]; then for n in 10 11 12; do (cd $S/$t/rust/dialog-notation && FACTS=$K/hf$n.txt CASES=$K/hc$n.txt $S/zv-$t view::zz_own::zz_case --exact --nocapture 2>&1 | grep -a "=>"); done; exit; fi
if [ "$2" = hand ]; then n=hand; cp $K/hand.txt $O/c-hand; cp $K/hand-facts.txt $O/f-hand
else n=$2-$5$6; python3 $K/gen.py $2 $3 $4 $6 > $O/c-$n; python3 $K/facts.py $5 ${6:+2} > $O/f-$n; fi
sed 's/^[^\t(]*\t//' $O/c-$n > $O/b-$n
cd $S/$t/rust/dialog-notation && FACTS=$O/f-$n CASES=$O/b-$n $S/zv-$t view::zz_own::zz_case --exact --nocapture > $O/o-$t-$n 2>&1
python3 $K/nested.py $O/c-$n $O/f-$n $O/o-$t-$n 20
python3 - $O/c-$n $O/o-$t-$n <<'P'
import sys,re,collections   # the orders of one view must agree
g=collections.defaultdict(set); ids=[l.split('\t')[0] if '\t' in l else str(n) for n,l in enumerate(open(sys.argv[1]))]
for i,x in zip(ids,re.findall(r'   => (.*)',open(sys.argv[2],errors='replace').read())): g[i.split('.')[0]].add('refused' if x.startswith('REFUSED') else x)
print('views whose orders differ:',[k for k,v in g.items() if len(v)>1] if '.' in ids[0] else 'not asked')
P
