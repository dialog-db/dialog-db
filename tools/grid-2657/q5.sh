# the call alone, at its new head
export GRID_SIDE=call
for d in three two; do bash all.sh $d ./grid08 call08 > q.call08.$d 2>&1; echo "$d 08 done"; done
echo "queue 5 done"
