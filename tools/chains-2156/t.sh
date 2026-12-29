#!/bin/bash
# t.sh RELEASE ARGS... in home $H
R=$1; shift; cd $H/work; case $R in 6) B="/lib64/ld-linux-x86-64.so.2 $BIN/old6/tonk";; 7) B="$BIN/old7/tonk";; 9) B="$BIN/old/tonk";; esac
exec env -i PATH=/usr/bin:/bin HOME=$H HTTPS_PROXY=http://127.0.0.1:9 HTTP_PROXY=http://127.0.0.1:9 NO_COLOR=1 TONK_DAEMON=0 DO_NOT_TRACK=1 TONK_NO_UPDATE_CHECK=1 $B "$@"
