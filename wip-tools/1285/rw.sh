# usage: rw.sh tree ; the probe on a tree, helpers of wb
S=${S:?the directory holding the worktrees and these files}; T=$1; D=$S/$T/rust/dialog-repository/src
cp $D/stack.rs $S/rw.st; cp $D/helpers.rs $S/rw.hh; cp $S/wb/rust/dialog-repository/src/helpers.rs $D/helpers.rs 2>/dev/null
cp $S/rewrite_probe.rs $D/stack/rewrite_probe.rs; cp $S/trips_probe.rs $D/stack/trips_probe.rs
printf '\n#[cfg(test)]\nmod rewrite_probe;\n#[cfg(test)]\nmod trips_probe;\n' >> $D/stack.rs
cd $S/$T/rust; find dialog-*/src -name '*.rs' | xargs touch
export CARGO_TARGET_DIR=$S/w-target CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 RUST_MIN_STACK=33554432
timeout 5000 cargo test -p dialog-repository --lib --message-format short -- rewrite_probe trips_probe --nocapture --test-threads 1 > $S/rw-$T.log 2>&1
cp $S/rw.st $D/stack.rs; cp $S/rw.hh $D/helpers.rs; rm $D/stack/rewrite_probe.rs $D/stack/trips_probe.rs
grep -aE "REWRITE|TRIPS|^error|\.rs:[0-9]+:[0-9]+: error|panicked|test result" $S/rw-$T.log
