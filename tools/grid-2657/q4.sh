# the branch form as Dialog's own call: alone (08), and with the cure of #2657 (09)
bash build.sh 08 30 grid08; bash build.sh 09 30 grid09
export GRID_SIDE=call
for d in two three; do for p in 08 09; do bash all.sh $d ./grid$p call$p > q.call$p.$d 2>&1; echo "$d $p done"; done; done
echo "queue 4 done"
