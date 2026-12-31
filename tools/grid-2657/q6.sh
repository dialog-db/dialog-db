# the cure at cef0293b7: with the call (09) and without (07)
bash build.sh 09 30 grid09; bash build.sh 07 30 grid07
until grep -q "queue 5 done" q5.out; do sleep 5; done
for d in two three; do GRID_SIDE=call bash all.sh $d ./grid09 call09 > q.call09.$d 2>&1; echo "$d 09 done"
bash all.sh $d ./grid07 cure2 > q.cure2.$d 2>&1; echo "$d 07 done"; done
echo "queue 6 done"
