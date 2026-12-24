K=/SCRATCH; cd $K/hang/rust
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=$K/wasmtarget CHROME=/opt/pw-browsers/chromium WBG_POOL_DIR=$K/wbg WASM_BINDGEN_TEST_TIMEOUT=120 PATH=$K/wasmtarget/debug:$PATH; mkdir -p $K/wbg
cargo test -p dialog-remote-s3 --lib --features $1 fetch -- --test-threads 1 > $K/out/h-$1$2.log 2>&1
grep -E "^error" -A9 $K/out/h-$1$2.log | head -${3:-30}; grep -E "^test .*(ok|FAILED)$|^test result" $K/out/h-$1$2.log
