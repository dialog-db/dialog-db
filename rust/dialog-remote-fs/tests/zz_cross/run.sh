#!/bin/bash
# usage: run.sh <0.5 test binary> <this branch's test binary> <empty directory>
# The .txt files are the program for 0.5: copy one to
# rust/dialog-remote-fs/tests/zz_cross.rs in a checkout of that release, and
# build each with `cargo test -p dialog-remote-fs --test zz_cross --no-run`.
old=$1 new=$2; export CROSS_DIR=$3
run() { CROSS_NAME=$2 CROSS_STEPS=$3 "$1" --nocapture > "$CROSS_DIR/$2.txt" 2>&1; }
run "$old" old "write:Alice push mark:a wait:b pull write:Ann push mark:c wait:d pull write:Carol push pull mark:e" &
run "$new" new "wait:a pull push mark:b wait:c pull write:Bob push mark:d wait:e pull write:Dave push" &
wait
run "$old" old-joining "pull write:Eve push"
run "$new" new-joining "pull"
cat "$CROSS_DIR"/*.txt
