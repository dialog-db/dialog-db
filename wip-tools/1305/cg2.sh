S=/tmp/claude-0/s/610851845494/scratchpad; cd /home/user/footprint; CARGO_BUILD_JOBS=4 CARGO_TARGET_DIR=$PWD/target cargo build --release -p dialog-perf > $S/pb-footprint.log 2>&1 || { grep -A8 "^error" $S/pb-footprint.log | head -40; }
target/release/perf sweep --only ${ONLY:-commit-hot-key,commit-rows} --out-dir $S/sw-foot3 > $S/sw.log 2>&1
target/release/perf compare --base $S/sw-perf-base $S/sw-foot3 2>&1 | grep -v "not measured" | head -30
