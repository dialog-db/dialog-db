S=/tmp/claude-0/s/610851845494/scratchpad; export RUST_MIN_STACK=67108864
for p in "probe-main n" "probe-integration i"; do set -- $p; ZZF=1 bash $S/steps.sh $1 rv-$2 zz_review
B=$(grep -oE "/?[^( ]*target/debug/[^)]*" $S/rv-$2.log | tail -1); case $B in /*) ;; *) B=/home/user/$1/$B;; esac; cp $B $S/bin-$2 || echo nobin $2; done
cd /home/user/probe-main/rust/dialog-repository
for t in zz_steps zz_sweep zz_merge; do for k in n i; do $S/bin-$k $t --nocapture --test-threads=1 > $S/f-$k-$t.log 2>&1; echo "$k $t $(tail -2 $S/f-$k-$t.log | head -1 | cut -c1-70)"; done; done; echo all
