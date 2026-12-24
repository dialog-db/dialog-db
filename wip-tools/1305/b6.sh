S=/tmp/claude-0/s/610851845494/scratchpad; export ZZF=1 ZZG=2; bash $S/steps.sh probe-main q0 zz_steps_none
cd /home/user/probe-main/rust/dialog-repository; export RUST_MIN_STACK=67108864
B=$(ls -t /home/user/probe-main/target/debug/build/dialog-repository/*/out/dialog_repository-* | grep -v "\.d$" | head -1)
for t in 2 3 4 5 6 8; do ZZG=$t $B zz_review --nocapture --test-threads=1 > $S/sweep-N$t.log 2>&1; ZZH=1 ZZG=$t $B zz_review --nocapture --test-threads=1 > $S/sweep-H$t.log 2>&1; done; echo done
