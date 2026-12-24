# soak.sh <worktree> <commit> <name>: that commit with the gate's branch merged in, against the gate's baseline
S=/tmp/claude-0/s/610851845494/scratchpad; cd /home/user/$1 || exit 1
git checkout -q -- . ; git checkout -q --detach $2 && git merge -q --no-edit origin/perf/round-trip-scenarios || { git status --short | grep '^[AU][AU]'; git merge --abort; exit 1; }
export CARGO_TARGET_DIR=$PWD/target CARGO_PROFILE_RELEASE_LTO=off CARGO_BUILD_JOBS=3
rm -rf target/soak-current
cargo run -q -p dialog-soak --release -- sweep --networks none --out-dir target/soak-current > $S/soak-$3.log 2>&1
cargo run -q -p dialog-soak --release -- compare soak/baseline target/soak-current > $S/soak-$3.cmp 2>&1
tail -70 $S/soak-$3.cmp | cut -c1-160
