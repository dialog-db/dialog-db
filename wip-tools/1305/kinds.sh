# msweep.sh <worktree> <name> : rounds of cold merges, trace on with ZZTRACE
S=/tmp/claude-0/s/610851845494/scratchpad; W=/home/user/$1; cd $W; export RUST_MIN_STACK=67108864 CARGO_TARGET_DIR=$W/target
D=rust/dialog-repository/src/repository; cp $S/merge_kinds.rs $D/branch/zz_merge_tests.rs
grep -q zz_merge_tests $D/branch.rs || echo -e '#[cfg(test)]\nmod zz_merge_tests;' >> $D/branch.rs
cargo test --config 'profile.dev.package.dialog-repository.opt-level=0' --config 'profile.dev.debug=0' --config 'profile.dev.incremental=false' -p dialog-repository --lib -- zz_merge_tests::zz_rounds --nocapture > $S/sweep-$2.log 2>&1; echo "$2 $?"; grep -E "^error" -A6 $S/sweep-$2.log | head -30
