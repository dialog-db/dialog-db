#!/bin/bash
# stack2.sh <new|main> <port>: access service and proxy
: "${P:?the folder that holds run and the binaries}"; V=$1; PORT=$2; R=$P/run/s-$V; case $V in main*) B=$P/bin-main;; f9*|f10*|t1*|p*) B=$P/bin-f9;; *) B=$P/bin-new;; esac
mkdir -p $R; cd $R; : > access.log; : > requests.jsonl
ACCESS_PUBLIC_ORIGIN=http://localhost:$PORT setsid nohup $B/tonk-access-local > access.log 2>&1 & echo $! > access.pid
for i in $(seq 60); do A=$(sed -n 's/^ACCESS_SERVICE_URL=//p' access.log | head -1); [ -n "$A" ] && break; sleep .5; done
echo $A > access.url
setsid nohup $B/tonk-perf proxy --listen $((PORT+500)) --ucan $A --root $P/run/dist-$V --latency-ms ${LAT:-100} --log $R/requests.jsonl > proxy.log 2>&1 & echo $! > proxy.pid
cd $P/run; setsid nohup node front.mjs $PORT $P/run/dist-$V $((PORT+500)) ${LAT:-100} > $R/front.log 2>&1 & echo $! > $P/run/s-$V/front.pid
sleep 2; curl -s -o /dev/null -w "%{http_code}\n" http://localhost:$PORT/
