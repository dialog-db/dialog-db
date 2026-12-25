#!/usr/bin/env bash
# run.sh [DELAY_MS|none] [RUNS]: how many blocks a cold read fetches over a
# link that answers after DELAY_MS, and how many runs fail. See README.md.
set -euo pipefail
cd "$(dirname "$0")/../.."
[ "${1:-1}" = none ] || export WDELAY=${1:-1}
name=windows::it_moves_a_window_on_a_cold_replica
for _ in $(seq "${2:-40}"); do
  out=$(cargo test -q -p dialog-repository --features integration-tests \
    --lib "$name" -- --nocapture --test-threads=1 2>&1) || echo 'the test failed'
  grep -o 'WINDOW at 1500, layered false: kept ([0-9]*, [0-9]*), asked ([0-9]*, [0-9]*)' <<<"$out" ||
    echo 'it did not come to the last move'
done | sort | uniq -c
