#!/bin/sh
# Run one library test of dialog-repository many times under load and count
# the failures (#1387).
#   tools/race.sh [runs] [at once] [test]
set -eu
runs=${1:-1000}
jobs=${2:-32}
test=${3:-it_lands_or_refuses_writers_past_the_stacks_rerun_cap}
cd "$(dirname "$0")/../rust/dialog-repository"
binary=$(cargo test --release --lib --no-run --features integration-tests --message-format json 2>/dev/null |
    sed -n 's/.*"executable":"\([^"]*\)".*/\1/p' | tail -1)
[ -n "$binary" ] || { echo "the tests do not build" >&2; exit 1; }
failed=$(seq "$runs" | xargs -P "$jobs" -I{} sh -c \
    "RUST_MIN_STACK=33554432 timeout 120 '$binary' $test >/dev/null 2>&1 || echo failed" | wc -l)
echo "$failed of $runs failed"
