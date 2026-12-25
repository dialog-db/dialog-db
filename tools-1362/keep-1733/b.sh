# b.sh TREE... -> $S/zk-TREE
. $S/env.sh 2>/dev/null; unset RUSTC_WRAPPER
for w in "$@"; do N=$S/$w/rust/dialog-notation; cp $S/keep-1733/zz.rs $N/tests/zz1733.rs; grep -q zz1733 $N/tests/suite.rs || printf '#[path = "zz1733.rs"]\nmod zz1733;\n' >> $N/tests/suite.rs; find $S/$w/rust -name '*.rs' -exec touch {} +; cd $S/$w; CARGO_TARGET_DIR=$S/t-tm cargo test --release -p dialog-notation --test suite --no-run -j4 > $S/bk-$w 2>&1; echo "$w $?"; grep -A9 "^error" $S/bk-$w | head -40; cp $(grep -o "/[^ ()]*/suite-[0-9a-f]*" $S/bk-$w | tail -1) $S/zk-$w; done; echo BUILTK
