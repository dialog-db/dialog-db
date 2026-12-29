cd /home/user/tools
for d in pr base; do (cd h-$d && CARGO_TARGET_DIR=/home/user/target-$d cargo build --release 2>&1 | grep -E "^error|Finished" -A6 ); done
