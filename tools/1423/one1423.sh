K=/SCRATCH
cd $K/keyed && CARGO_TARGET_DIR=$K/t1423 CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=3 cargo build --release -p dialog-perf > $K/out/p1423.log 2>&1; echo perf head $?; grep -A9 "^error" $K/out/p1423.log | head -30; cp $K/t1423/release/perf $K/pbins/head
rm -rf $K/sg-head; $K/pbins/head sweep --only subscribe-recursive --out-dir $K/sg-head >/dev/null 2>&1; $K/pbins/head compare $K/sgb $K/sg-head | grep recursive | head -1
