#!/bin/sh
# usage: run.sh <revert> <filter...>
R="$1"; shift
cd /tmp/claude-501/rve/src/rust/dialog-repository
B=/tmp/claude-501/rve/target/debug/deps/dialog_repository-2cf07cc0cb037623
echo "== RVE_REVERT=$R $*"
RVE_REVERT="$R" "$B" "$@" --test-threads 3 > /tmp/claude-501/rve/run_$R.log 2>&1
grep -E "^test .*(ok|FAILED|ignored)$|test result" /tmp/claude-501/rve/run_$R.log
grep -E "^seed [0-9]+" /tmp/claude-501/rve/run_$R.log | sed -E 's/^(seed [0-9]+)[^)]*\(.*\): /\1: /' | cut -c1-330 | sort | uniq -c | head -${LINES_MAX:-14}
grep -E "panicked|assertion|left:|right:" -A2 /tmp/claude-501/rve/run_$R.log | grep -v "^seed" | cut -c1-400 | head -${PANIC_MAX:-8}
