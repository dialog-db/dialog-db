# svc.sh STATE BIN: (re)start the service on STATE with BIN; its address stays 36841
[ -f $T/pid ] && kill -INT $(cat $T/pid) && sleep 3
ACCESS_PUBLIC_ORIGIN=http://127.0.0.1:36841 ACCESS_STATE_DIR=$1 setsid nohup $2 > $T/access.log 2>&1 & echo $! > $T/pid; sleep 4
grep -o "ACCESS_SERVICE_URL=.*" $T/access.log | cut -d= -f2 > $T/url; cat $T/url
