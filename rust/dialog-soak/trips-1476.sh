#!/usr/bin/env bash
# What a cold read over a stack costs at each commit given, as
# "rows, round trips, requests". Run it in a clean worktree of its own:
# it checks each commit out and lays the program over it.
#   bash trips-1476.sh 5d6a101 55297bab2
set -euo pipefail
tools=wip/tools-1476
git rev-parse -q --verify "$tools" >/dev/null || tools=origin/$tools
root=$(git rev-parse --show-toplevel)
cd "$root"
for commit in "$@"; do
  git checkout -q -f --detach "$commit"
  git show "$tools:rust/dialog-soak/src/optional_layer_tests.rs" > rust/dialog-soak/src/optional_layer_tests.rs
  printf '\n#[cfg(test)]\nmod optional_layer_tests;\n' >> rust/dialog-soak/src/lib.rs
  echo "== $(git log --oneline -1)"
  cargo test -q -p dialog-soak --lib optional_layer -- --nocapture | grep '^T .*\[0, 1, 2\]' || echo "no answer"
done
