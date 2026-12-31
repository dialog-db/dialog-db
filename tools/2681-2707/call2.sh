S=/tmp/claude-0/s/811115276875/scratchpad; cd $S/joined/rust/dialog-repository; export RUST_MIN_STACK=134217728 REVIEW_CALL=2; B=$S/bin/m1
run(){ p=$1; seeds=$2; x=$3; for d in 2 3; do env $x REVIEW_SEEDS=$seeds REVIEW_DEVICES=$d $B review::c1 --nocapture > $S/$p-$d-on.out 2>&1; env $x REVIEW_OFF=1 REVIEW_SEEDS=$seeds REVIEW_DEVICES=$d $B review::c1 --nocapture > $S/$p-$d-off.out 2>&1; done; }
run v1 0..300 A=1 & run v2 1000..1300 REVIEW_Y=1 & run v3 2000..2400 REVIEW_RULE=1 & wait
grep -h "^C1 .*devices=" $S/v?-?-*.out; grep -c "" $S/v1-2-on.out
for p in v1 v2 v3; do for d in 2 3; do echo $p-$d $(grep "^C1 .*devices=" $S/$p-$d-on.out) / off $(grep "^C1 .*devices=" $S/$p-$d-off.out); done; done
echo ALLDONE
