export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 RUSTFLAGS="" RUSTUP_TOOLCHAIN=1.99
mkdir -p /tmp/ev; sh "$(dirname "$0")/put.sh" $1 $2; cd $1; CARGO_TARGET_DIR=$3 cargo test --locked -j4 -p dialog-soak --lib --no-run > /tmp/ev/b$4.log 2>&1 && cp $(ls -t $3/debug/deps/dialog_soak-* | grep -v '\.d$' | head -1) /tmp/ev/bin$4; echo done$? >> /tmp/ev/b$4.log
