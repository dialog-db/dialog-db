S=$S; C=$S/keep-1450/cost
for f in "$@"; do for t in ${T:-r1650 base}; do cd $S/$t/rust/dialog-notation; echo "== $f $t"; N=${N:-15,30,60,120} VS=$C/$f.txt timeout 1500 $S/zn-$t view::zz_cost::zz_grow --exact --nocapture 2>&1 | grep -a "^GROW\|panicked\|Error" > $S/ci/g-$f-$t; python3 - $S/ci/g-$f-$t <<'P'
import re,sys,collections
d=collections.defaultdict(list)
for l in open(sys.argv[1]):
    m=re.match(r'GROW (\d+) (\d+): (?:first ([\d.]+) ms, change ([\d.]+) ms, page (\d+)|(.*))',l)
    d[m[1]].append((m[2],m[3],m[4],m[5]) if m[3] else l.strip()[:120]) if m else print(l)
for k,v in d.items(): print(k,' '.join(f"{int(x[0])*8}: {x[1]}/{x[2]}" if isinstance(x,tuple) else x for x in v))
P
done; done; echo GDONE
