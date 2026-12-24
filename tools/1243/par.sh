#!/bin/bash
# par.sh <main|base> <in> <out>: build, then run in N processes
K=/SCRATCH; N=$(nproc)
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_OPT_LEVEL=0 RUST_MIN_STACK=33554432
case $1 in win) R=$K/win/rust; unset CARGO_PROFILE_DEV_OPT_LEVEL;; main) R=/CHECKOUT/rust;; base) R=$K/base/rust; export CARGO_TARGET_DIR=$K/btarget;; esac
cd $R; cp $K/gen/zz_gen.rs dialog-notation/tests/zz_gen.rs
B=$(cargo test -p dialog-notation --test zz_gen --no-run 2>&1 | tee $K/gen/$1.log | grep -o "target/debug/[^)]*zz_gen[^)]*" | tail -1); rm dialog-notation/tests/zz_gen.rs
case $B in "") grep -A9 "^error" $K/gen/$1.log; exit 1;; esac
case $1 in main) B=/CHECKOUT/$B;; win) B=$K/win/$B;; *) B=$K/b$B;; esac
python3 - $2 $N <<'P'
import sys
b=open(sys.argv[1]).read().split('\n----\n'); n=int(sys.argv[2])
for i in range(n): open(f'{sys.argv[1]}.{i}','w').write('\n----\n'.join(b[i::n]))
P
rm -f $3.*
for i in $(seq 0 $((N-1))); do ZZ_IN=$2.$i ZZ_OUT=$3.$i $B zz_gen --nocapture > $K/gen/p$i.log 2>&1 & done; wait
cat $3.[0-9]* > $3; echo "$1 done $(wc -l < $3)"; grep -h "panicked\|FAILED" $K/gen/p*.log | head -3
