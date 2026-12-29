#!/bin/bash
# play.sh DIR "rel:step ..."; compares the files between steps
D=$1; rm -rf $D; mkdir -p $D
b5=./b5.bin; b6=./b6.bin
snap(){ (cd $D; find . -type f | sort | xargs md5sum); }
snap > $D.s0; n=0
for it in $2; do n=$((n+1)); r=${it%%:*}; st=${it#*:}; echo "######## $n $r $st"
 OUT=$D STEP=$st OTHER=aside$n SAY="said at $n" ${!r} --nocapture 2>&1 | grep -vE '^(running|test result|$)' | cut -c1-1500
 snap > $D.s1; diff $D.s0 $D.s1 | grep '^[<>]' | sed -E 's/^([<>]) [0-9a-f]+  /\1 /; s/[1-9A-HJ-NP-Za-km-z]{40,}/<h>/g; s/[0-9a-f]{64}/<h>/g' | grep -vE '/lock|\.lock' | sort | uniq -c; cp $D.s1 $D.s0
done
