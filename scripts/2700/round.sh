#!/usr/bin/env bash
# round.sh [runs]: joining, reopening, reloading, then first visits, main and new by turns. Results: pages.jsonl, first.out.
cd "$(dirname "$0")"; N=${1:-6}; rm -f pages.jsonl first.out
for a in "main 8830" "new 8831"; do bash stack.sh $a; timeout 280 node prep.mjs $a; done; sleep 20
for i in $(seq $N); do for a in "main 8830" "new 8831"; do timeout 250 node visit.mjs $a 1 pages.jsonl; done; done
NET=zstd node web.mjs 9001:1.6:100,9002:10:40,9003:50:20 "$PWD/dist-main" "$(cat s-main/access.url)" & a=$!
NET=packed node web.mjs 9011:1.6:100,9012:10:40,9013:50:20 "$PWD/dist-new" "$(cat s-new/access.url)" & b=$!
sleep 2; node fvwarm.mjs
for i in 1 2 3; do for s in 3 2 1; do for v in 0 1; do echo "$i $v $s $(timeout 260 node firstvisit.mjs http://localhost:90$v$s "$PWD/state")"; done; done; done > first.out 2>&1
kill $a $b $(cat s-*/access.pid s-*/proxy.pid); python3 sum.py pages.jsonl; cut -c1-160 first.out
