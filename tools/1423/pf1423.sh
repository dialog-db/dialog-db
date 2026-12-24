K=/SCRATCH
export CARGO_TARGET_DIR=$K/rtarget CARGO_INCREMENTAL=0
cd $K/keyed && cargo build --release -p dialog-perf > $K/out/p1423.log 2>&1; echo head $?; cp $K/rtarget/release/perf $K/pbins/head
git -C /CHECKOUT worktree add -f --detach $K/basewt origin/feat/notation-integration >/dev/null 2>&1
cd $K/basewt && cargo build --release -p dialog-perf > $K/out/pbase.log 2>&1; echo base $?; cp $K/rtarget/release/perf $K/pbins/base
for b in base head; do mkdir -p $K/pf-$b; (cd $K/pf-$b; valgrind --tool=callgrind --collect-atstart=no --toggle-collect=dialog_perf_measured --cache-sim=no --callgrind-out-file=$K/pf-$b/subscribe-recursive.callgrind $K/pbins/$b run subscribe-recursive 2>&1 | grep -i "collected"); done
