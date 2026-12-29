#!/bin/bash
# mk.sh FIRST NAME: a space FIRST writes, then 0.9.5 opens and writes
A=/mnt; V=$1; export H=$A/$2; cd $A; rm -rf $H; mkdir -p $H/work
q(){ sed -E '/^(active space|site):/d'; }
q9(){ for c in task-item titled big-item item-state; do printf '%s ' "$c"; ./t.sh $1 --space garden query $c --json 2>&1 | q | python3 -c 'import sys,json
t=sys.stdin.read()
try:
  r=json.loads(t); print(json.dumps(sorted(({k:v for k,v in x.items()} for x in r),key=str)))
except Exception: print("ERR",t[:200])'; done; }
echo "# $V"; ./t.sh $V space new garden 2>&1 | q | tail -1
for f in mine rules data; do ./t.sh $V --space garden eval $A/$f.yaml 2>&1 | q | tail -1 | cut -c1-200; done
alpha(){ ./t.sh $1 --space garden query task-item --json 2>/dev/null | q | python3 -c 'import sys,json; print([x["this"] for x in json.load(sys.stdin) if x["title"]=="Alpha"][0])'; }
done_(){ I=$(alpha $1); printf 'item-state!:\n  this: %s\n  state: "done"\n' $I > $H.done.yaml; ./t.sh $1 --space garden eval $H.done.yaml 2>&1 | q | tail -1 | cut -c1-200; }
[ $V = 6 ] && { ./t.sh 6 --space garden eval $A/st.yaml 2>&1 | q | tail -1; done_ 6; }
echo "# as $V reads"; q9 $V
echo "# 9"; [ $V = 7 ] && { ./t.sh 9 --space garden eval $A/st.yaml 2>&1 | q | tail -1; done_ 9; }
printf 'task-item!: &delta\n  title: "Delta"\n  size: 77.0\n  label: "green"\n' > $H.delta.yaml; ./t.sh 9 --space garden eval $H.delta.yaml 2>&1 | q | tail -1 | cut -c1-200
echo "# as 9 leaves it"; q9 9 | tee $H.rows
find $H -type f | wc -l; du -sh $H | cut -f1
