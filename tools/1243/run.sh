#!/bin/bash
# run.sh <main|base> <in> <out>
K=/SCRATCH
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_OPT_LEVEL=0 RUST_MIN_STACK=33554432 ZZ_IN=$2 ZZ_OUT=$3
case $1 in main) R=/CHECKOUT/rust;; base) R=$K/base/rust; export CARGO_TARGET_DIR=$K/btarget;; esac
cd $R; cp $K/gen/zz_gen.rs dialog-notation/tests/zz_gen.rs
cargo test -p dialog-notation --test zz_gen > $K/gen/$1.log 2>&1; echo "$1 exit $?"
rm dialog-notation/tests/zz_gen.rs
