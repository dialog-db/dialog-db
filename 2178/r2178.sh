# sh r2178.sh NAME ENV...: both builds beside each other
n=$1; shift
for w in fix base; do (cd /home/user/$w/rust/dialog-notation; env "$@" RUST_MIN_STACK=33554432 CARGO_MANIFEST_DIR=$PWD /home/user/tools/zo-$w.bin --nocapture > /home/user/tools/out/2178-$n-$w.txt 2>&1) & done; wait
