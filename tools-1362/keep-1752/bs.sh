. $S/ci/env.sh; unset RUSTC_WRAPPER
for w in "$@"; do find $S/$w/rust -name '*.rs' -exec touch {} +; cd $S/$w; CARGO_TARGET_DIR=$S/t-tm cargo test --release -p dialog-repository --lib --no-run -j4 > $S/ci/bs-$w 2>&1; echo "$w $?"; grep -A9 "^error" $S/ci/bs-$w | head -60; cp $(grep -o "/[^ ()]*/dialog_repository-[0-9a-f]*" $S/ci/bs-$w | tail -1) $S/zs-$w; done; echo BUILTS
