# b.sh WORKTREE: build the probes into it, as $S/zv-WORKTREE
S=${S:?the directory of the worktrees}; t=$1; . $S/env.sh; cd $S/$t/rust/dialog-notation || exit 1
cp $S/keep-1362/zz_own.rs tests/support/zz_own.rs
grep -q zz_own tests/view.rs || printf '\n#[path = "support/zz_own.rs"]\nmod zz_own;\n' >> tests/view.rs
python3 $S/keep-1362/soft.py $S/$t/rust/dialog-notation/tests/view.rs
CARGO_TARGET_DIR=$S/t-$t cargo test --test suite --no-run > $S/bv-$t.log 2>&1
b=$(grep -o 'Executable.*(\(.*\))' $S/bv-$t.log | sed 's/.*(\(.*\))/\1/' | tail -1)
[ -n "$b" ] && cp $b $S/zv-$t && echo "built $S/zv-$t" || { grep -A9 '^error' $S/bv-$t.log | head -30; exit 1; }
