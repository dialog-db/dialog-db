# usage: maint.sh tree
S=${S:?the directory holding the worktrees and these files}; T=$1; ONLY=${2:-maint_probe}; F=$S/$T/rust/dialog-repository/src/stack/derived_entry_tests.rs
cp $F $S/det.bak; cat $S/maint_probe.rs >> $F
cd $S/$T/rust; find dialog-*/src -name '*.rs' | xargs touch
export CARGO_TARGET_DIR=$S/w-target CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 RUST_MIN_STACK=33554432
timeout 3000 cargo test -p dialog-repository --lib --message-format short -- $ONLY --nocapture --test-threads 1 > $S/maint-$T.log 2>&1
cp $S/det.bak $F
grep -E "TIME|AGAIN|NORULE|^error|\.rs:[0-9]|panicked|test result" -A2 $S/maint-$T.log | grep -v "^--"
