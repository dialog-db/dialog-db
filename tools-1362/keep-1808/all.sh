. $S/ci/env.sh; unset RUSTC_WRAPPER
bash $S/keep-1808/b.sh f67 int
for w in f67 int; do cd $S/$w; find rust -name "*.rs" -exec touch {} +; CARGO_TARGET_DIR=$S/t-1704 cargo build --release -p dialog-soak --bin soak -j4 > $S/ci/bs-$w 2>&1; echo "soak $w $?"; grep -A7 "^error" $S/ci/bs-$w | head -30; cp $S/t-1704/release/soak $S/zk8-$w; done; echo ADONE
