#!/usr/bin/env bash
# Land one approved pull request on feat/notation-integration, as a squash.
#
#   scripts/land.sh <pull request> <full head hash> <file with the message body>
#
# It refuses when the head is not the one that was approved, when a check is
# not green, when one of the five test jobs, a gate or the guard of the gates'
# baselines has not passed on that head, when it does not merge cleanly, and
# when a test file of it would never run. It does not read the review: do that
# first (`.claude/rules/workstream.md`, "Review and merge"). The body is at
# most three lines (`.claude/rules/commit-messages.md`).
set -euo pipefail

[[ $# -eq 3 ]] || { sed -n '2,11p' "$0" >&2; exit 2; }
repo=repos/dialog-db/dialog-db
base=feat/notation-integration
number=$1 head=$2 message=$3

fail() { echo "not landed: $*" >&2; exit 1; }

[[ -s "$message" ]] || fail "$message is empty"
[[ "$(grep -c "" "$message")" -le 3 ]] || fail "$message has more than three lines (the title is added here)"
[[ "$(gh api "$repo/pulls/$number" --jq .head.sha)" == "$head" ]] || fail "the head has moved"
[[ "$(gh api "$repo/pulls/$number" --jq .base.ref)" == "$base" ]] || fail "it does not go into $base"

# `Deploy Site` runs on main only; every other check has to have succeeded.
# Of several runs of one check on this head the newest counts: a label starts
# `Baseline guard` again and cancels the run before it.
# A run cancelled before its tests started leaves one `Tests`, the matrix not
# yet expanded. It is left out where a newer run has the expanded ones,
# `Tests (test:…)`, each of which is counted by its own name. The run of a
# draft, which has no tests, leaves the same, skipped, and beside it a check
# that says so. Neither is a result, whichever run is the newer: a draft's can
# be run again after the tests. The tests are asked for by name below.
newest='[.check_runs|(map(select(.name|startswith("Tests ("))|.id)|max // 0) as $expanded
  |map(select((.name=="Tests" and (.conclusion=="skipped" or (.conclusion=="cancelled" and .id<$expanded)))|not))
  |map(select(.name!="Tests not run: this is a draft"))
  |group_by(.name)[]|max_by(.id)]'
checks="$repo/commits/$head/check-runs?per_page=100"

# The tests have to have run on this very head. A draft runs none until it is
# marked ready, and nothing red is not the same as tested. So with the gates
# and the guard: a change to the guide brings checks of its own, and a count
# alone would take those for them.
green=$(gh api "$checks" --jq "$newest"'[]|select(.conclusion=="success")|.name')
for tests in native:debug native:release web:debug web:release cross:integration; do
  grep -qxF "Tests (test:$tests)" <<<"$green" || fail "test:$tests has not passed on this head"
done
for gate in 'Perf gate' 'Replication gate' 'Baseline guard'; do
  grep -qxF "$gate" <<<"$green" || fail "$gate has not passed on this head"
done

runs=$(gh api "$checks" --jq "$newest|length")
bad=$(gh api "$checks" --jq \
  "$newest"'|map(select(.conclusion!="success" and (.name=="Deploy Site" and .conclusion=="skipped"|not)))|length')
[[ "$bad" == 0 && "$runs" -ge 12 ]] || fail "$bad of $runs checks are not green"

git fetch -q origin "$base" "$head"
tried=$(git merge-tree --write-tree "origin/$base" "$head") || fail "it conflicts with $base"

# A test file of dialog-notation that `tests/suite.rs` does not name never
# runs. Its own checks do not tell when they ran before that program landed.
tests=rust/dialog-notation/tests
if git cat-file -e "$tried:$tests/suite.rs" 2>/dev/null; then
  for file in $(git ls-tree --name-only "$tried" "$tests/" | grep '\.rs$'); do
    name=$(basename "$file" .rs)
    [[ "$name" == suite ]] || git show "$tried:$tests/suite.rs" | grep -qx "mod $name;" \
      || fail "$file is not named in $tests/suite.rs, so its tests would never run"
  done
fi

# Since #1420 a check takes the analyzer by shared reference and defines
# nothing until `applied`. A test written before that still compiles, and fails.
# (`fn check(&mut self` is a helper's own signature, and no such call.)
old=$(git diff "origin/$base" "$tried" -- 'rust/*.rs' | grep -cP '^\+.*\bcheck(_forms|_trees)?\(&mut (?!self\b)') || true
[[ "$old" == 0 ]] || fail "$old added lines check with \`&mut\`, as before #1420; the analyzer has to be told what landed"

if [[ "$(gh api "$repo/pulls/$number" --jq .draft)" == true ]]; then
  gh api -X POST "$repo/pulls/$number/ccr/ready_for_review" >/dev/null
fi
title="$(gh api "$repo/pulls/$number" --jq .title) (#$number)"
gh api -X PUT "$repo/pulls/$number/merge" -f merge_method=squash -f sha="$head" \
  -f commit_title="$title" -F commit_message=@"$message" --jq '"merged \(.merged) \(.sha)"'

git fetch -q origin "$base"
git log -1 --format='%h %s%n%b' "origin/$base"
if [[ "$(git rev-parse "origin/$base^{tree}")" == "$tried" ]]; then
  echo "landed as tried"
else
  echo "landed, but on a newer base than was tried: run the suites on $base" >&2
fi
