#!/bin/bash
# usage: run.sh <0.5 test binary> <this branch's test binary> <empty directory>
# The .txt files are the program for 0.5: copy one to
# rust/dialog-remote-fs/tests/zz_cross.rs in a checkout of that release, and
# build each with `cargo test -p dialog-remote-fs --test zz_cross --no-run`.
old=$1 new=$2 root=$3
run() { env CROSS_DIR=$D CROSS_NAME=$2 CROSS_STEPS="$3" $4 "$1" --nocapture > "$D/$2.txt" 2>&1; }

# Both write to one space in turn.
D=$root/turns; mkdir -p "$D"
run "$old" old "write:Alice push mark:a wait:b pull write:Ann push mark:c wait:d pull write:Carol push pull mark:e" &
run "$new" new "wait:a pull push mark:b wait:c pull write:Bob push mark:d wait:e pull write:Dave push" &
wait
run "$old" old-joining "pull write:Eve push"
run "$new" new-joining "pull"

# 0.5 is refused holding commits it had not pushed, and is upgraded.
D=$root/upgrade; mkdir -p "$D/disk"
run "$old" old "write:Alice push mark:a wait:b write:Carol write:Erin pull push" "CROSS_DISK=new TMPDIR=$D/disk" &
run "$new" new "wait:a pull write:Bob push mark:b" &
wait
run "$new" upgraded "look pull push write:Fay push" "CROSS_DISK=again TMPDIR=$D/disk"
run "$new" new-joining "pull"
run "$old" downgraded "look write:Gus push pull" "CROSS_DISK=again TMPDIR=$D/disk"
tail -n +1 "$root"/*/*.txt
