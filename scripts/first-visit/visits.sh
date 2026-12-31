#!/bin/bash
# visits.sh: first visits by turns, at 1.6 and 10 Mbit/s, one browser at a time
cd /home/user/pages/scripts; O=/home/user/out/visits; mkdir -p $O; rm -f $O/*
(setsid /home/user/tonk-new/target/debug/tonk-access-local > $O/access.log 2>&1 &); sleep 3; A=$(sed -n 's/^ACCESS_SERVICE_URL=//p' $O/access.log | head -1)
P=9200; for n in old before after; do E=packed; [ $n = old ] && E=zstd
 (SENT=1 NET=$E setsid node webm.mjs $P:1.6:100,$((P+1)):10:40,$((P+2)) /home/user/dist/$n $A > $O/web-$n.log 2>&1 &); sleep 1
 for f in $(cd /home/user/dist/$n && find . -type f -size +20k | sed 's/^.//'); do curl -s -o /dev/null http://localhost:$((P+2))$f; done; P=$((P+10)); done
echo WARM; date
for r in 1 2 3 4 5; do P=9200; for n in old before after; do node fvm.mjs http://localhost:$((P+1)) /home/user/bench/fvm | sed "s/^/10 $n /" >> $O/r.txt; P=$((P+10)); done; done
for r in 1 2 3; do P=9200; for n in old before after; do node fvm.mjs http://localhost:$P /home/user/bench/fvm | sed "s/^/1.6 $n /" >> $O/r.txt; P=$((P+10)); done; done
echo VISITS DONE; date
pkill -f "[w]ebm.mjs"; pkill -f "debug/[t]onk-access-local"; true
