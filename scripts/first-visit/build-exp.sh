#!/bin/sh
# usage: build-worker.sh <tonk checkout> <name>   -> /home/user/out/<name>/
set -e
T=/home/user/tools; O=/home/user/out/$2; mkdir -p $O; cd $1
export CARGO_TARGET_DIR=$1/target
cargo +1.99.0 build --offline --target wasm32-unknown-unknown --manifest-path rust/tonk-ui/Cargo.toml --bin worker --profile ${PROFILE:-wasm-worker-release} > $O/build.log 2>&1
cp target/wasm32-unknown-unknown/${PROFILE:-wasm-worker-release}/worker.wasm $O/raw.wasm
$T/wb/bin/wasm-bindgen --target web --no-typescript --out-dir $O --out-name worker $O/raw.wasm
# as Trunk calls it: the module's own target_features decide what is allowed
$T/binaryen/bin/wasm-opt -Oz $O/worker_bg.wasm -o $O/ship.wasm
# the same, with names, to count by
$T/binaryen/bin/wasm-opt -Oz -g $O/worker_bg.wasm -o $O/named.wasm
$T/brotli/bin/brotli -q 11 --lgwin=24 -f -k $O/ship.wasm -o $O/ship.br
gzip -9 -k -c $O/ship.wasm > $O/ship.gz
ls -l $O | awk '{print $5,$9}' > $O/sizes.txt
