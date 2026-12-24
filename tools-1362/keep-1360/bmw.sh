S=${S:?the directory of the worktrees}; t=$1; . $S/env.sh
cp $S/keep-1360/zz_mw.rs $S/$t/rust/dialog-notation/tests/zz_mw.rs
cd $S/$t/rust/dialog-notation && CARGO_TARGET_DIR=$S/t-$t cargo test --test zz_mw --no-run > $S/bmw-$t.log 2>&1
b=$(grep -o 'Executable.*(\(.*\))' $S/bmw-$t.log | sed 's/.*(\(.*\))/\1/' | tail -1); [ -n "$b" ] && cp $b $S/z-$t; echo "done $t rc $b"
