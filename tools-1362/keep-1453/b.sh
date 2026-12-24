S=${S:?the directory of the worktrees}; t=$1; . $S/env.sh; cd $S/$t/rust/dialog-notation; cp $S/keep-1453/zz_moves.rs tests/support/zz_moves.rs
grep -q zz_moves tests/view.rs || printf '\n#[path = "support/zz_moves.rs"]\nmod zz_moves;\n' >> tests/view.rs
CARGO_TARGET_DIR=$S/t-$t cargo test --test view --no-run > $S/bv-$t.log 2>&1
b=$(grep -o 'Executable.*(\(.*\))' $S/bv-$t.log | sed 's/.*(\(.*\))/\1/' | tail -1); [ -n "$b" ] && cp $b $S/zm-$t; echo "done $t $b"

