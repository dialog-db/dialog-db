# r1.sh: first visits at three speeds by turns, then joining, reopening, reloading; main1 beside p6
: "${P:?the folder that holds run, fv and the checkouts}"; cd $P/run; exec > r1.log 2>&1; rm -f r1.done pages6.jsonl first6.out
for a in "main1 8845" "p6 8846"; do bash stack5.sh $a; timeout 280 node prep.mjs $a; done; sleep 10; cd $P/fv
NET=zstd node web.mjs 9001:1.6:100,9002:10:40,9003:50:20 $P/run/dist-main1 $(cat $P/run/s-main1/access.url) & a=$!
NET=packed node web.mjs 9011:1.6:100,9012:10:40,9013:50:20 $P/run/dist-p6 $(cat $P/run/s-p6/access.url) & b=$!
sleep 4; for u in 9001 9011; do curl -s --max-time 200 -o /dev/null http://localhost:$u/; done; sed 's/dist-\${d}/dist-${d==="main"?"main1":"p6"}/' fvwarm.mjs > fvwarm6.mjs; node fvwarm6.mjs
for i in 1 2 3 4 5; do for s in 3 2; do for v in 0 1; do echo "$i $v $s $(timeout 260 node firstvisit.mjs http://localhost:90$v$s $P/fv/st)"; done; done; done >> $P/run/first6.out 2>&1
for i in 1 2 3; do for v in 0 1; do echo "$i $v 1 $(timeout 260 node firstvisit.mjs http://localhost:90${v}1 $P/fv/st)"; done; done >> $P/run/first6.out 2>&1
kill $a $b; cd $P/run; date -u +%T
for i in $(seq 6); do for a in "main1 8845" "p6 8846"; do timeout 250 node visit.mjs $a 1 pages6.jsonl; done; done; date -u +%T; touch r1.done
