# replay.sh NAME "5:step ..." : one store, a copy of its replica's file names after each step
S=/tmp/claude-0/s/632662052882/scratchpad; D=$S/reg/$1; rm -rf $D $D.at; mkdir -p $D $D.at; n=0
for it in $2; do n=$((n+1)); case ${it%%:*} in 5) b=$S/registry-wt-051.bin;; *) b=$S/registry-wt-2401.bin;; esac
cp -r $D/one/replica $D.at/$(printf %02d $n)-before 2>/dev/null
OUT=$D STEP=${it#*:} $b --nocapture 2>&1 | grep -E 'ERROR'; done; cp -r $D/one/replica $D.at/$(printf %02d $((n+1)))-before
