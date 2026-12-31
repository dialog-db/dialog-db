#!/usr/bin/env bash
# stack.sh <V> <port>: an access service of its own and a server of dist-<V> that holds each request LAT ms (100) and logs it.
cd "$(dirname "$0")"; H=$PWD; V=$1 PORT=$2; mkdir -p s-$V; cd s-$V; : > access.log; : > requests.jsonl
ACCESS_PUBLIC_ORIGIN=http://localhost:$PORT setsid nohup "$H/bin-$V/tonk-access-local" > access.log 2>&1 & echo $! > access.pid
for i in $(seq 60); do A=$(sed -n 's/^ACCESS_SERVICE_URL=//p' access.log | head -1); [ -n "$A" ] && break; sleep .5; done; echo "$A" > access.url
setsid nohup "$H/bin-$V/tonk-perf" proxy --listen $PORT --ucan "$A" --root "$H/dist-$V" --latency-ms ${LAT:-100} --log requests.jsonl > proxy.log 2>&1 & echo $! > proxy.pid
sleep 1; curl -s -o /dev/null -w "$V %{http_code}\n" http://localhost:$PORT/
