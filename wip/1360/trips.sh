#!/usr/bin/env bash
# TEST_ARGS: more for cargo test, such as --release.
# trips.sh OUT [SIZE] [EVERY]: the trips and blocks of 40 polls of each movement,
# a file each in OUT. See README.md.
set -euo pipefail
out=$(mkdir -p "$1" && cd "$1" && pwd) size=${2:-800} every=${3:-1}
queries=win,keyed,join,max; [ "$size" -le 800 ] || queries=win,keyed
cd "$(dirname "$0")/../../rust/dialog-notation"
for how in one back tri walk rand stray; do
  ONLY=$queries SIZE=$size EVERY=$every SET=$how \
    cargo test ${TEST_ARGS:-} --test zz_cold zz_try -- --exact --nocapture 2>&1 |
    grep -aE '^(T|ERR)|panicked' > "$out/$size-$how-$every.txt"
done
