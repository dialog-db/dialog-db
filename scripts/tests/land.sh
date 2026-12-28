#!/usr/bin/env bash
# What scripts/land.sh makes of the checks of a head, without GitHub: `gh` and
# `git` are stand-ins. `gh` answers from a file, through jq as the real one
# does; `git` ends the script, so getting that far is "the checks are enough".
#
#   scripts/tests/land.sh
set -euo pipefail

here=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir "$work/bin"
echo "a line" >"$work/message"

cat >"$work/bin/gh" <<'GH'
#!/usr/bin/env bash
[[ "$1" == api && "$3" == --jq ]] || { echo "unexpected: gh $*" >&2; exit 9; }
case "$2" in
  */check-runs*) jq -r "$4" "$CHECKS" ;;
  */pulls/1) echo '{"head":{"sha":"abc"},"base":{"ref":"feat/notation-integration"}}' | jq -r "$4" ;;
  *) echo "unexpected: gh $*" >&2; exit 9 ;;
esac
GH
cat >"$work/bin/git" <<'GIT'
#!/usr/bin/env bash
echo "the checks are enough"
exit 7
GIT
chmod +x "$work/bin/gh" "$work/bin/git"

# check <what> <expected output> <name=conclusion>...: a later one is newer.
check() {
  local what=$1 expected=$2 said
  shift 2
  printf '%s\n' "$@" | jq -Rn \
    '{check_runs: [inputs|capture("^(?<name>.*)=(?<conclusion>.*)$")]|to_entries|map(.value+{id:(.key+1)})}' \
    >"$work/checks.json"
  said=$(PATH="$work/bin:$PATH" CHECKS="$work/checks.json" "$here/land.sh" 1 abc "$work/message" 2>&1) || true
  if [[ "$said" != "$expected" ]]; then
    echo "FAILED: $what" >&2
    echo "  expected: $expected" >&2
    echo "  said:     $said" >&2
    exit 1
  fi
  echo "ok: $what"
}

rest=(
  'Lint Nix=success' 'Lint Rust=success' 'Lints=success' 'Perf gate=success'
  'Replication gate=success' 'Delta report=success' 'Baseline guard=success'
  'Build Site=success' 'Deploy Site=skipped'
)
draft=('Tests=skipped' 'Tests not run: this is a draft=success')
ready=('Tests not run: this is a draft=skipped')
four=(
  'Tests (test:native:debug)=success' 'Tests (test:native:release)=success'
  'Tests (test:web:debug)=success' 'Tests (test:web:release)=success'
)
all=("${four[@]}" 'Tests (test:cross:integration)=success')
yes="the checks are enough"
no() { echo "not landed: $1"; }

check "every test has passed" "$yes" "${rest[@]}" "${all[@]}"
check "a draft marked ready, its tests passed" "$yes" "${rest[@]}" "${draft[@]}" "${ready[@]}" "${all[@]}"
check "a draft whose tests never ran" "$(no 'test:native:debug has not passed on this head')" \
  "${rest[@]}" "${draft[@]}"
check "the same without a word of its tests" "$(no 'test:native:debug has not passed on this head')" \
  "${rest[@]}" 'One=success' 'Two=success' 'Three=success' 'Four=success'
check "one configuration missing" "$(no 'test:cross:integration has not passed on this head')" \
  "${rest[@]}" "${four[@]}"
check "one that still runs" "$(no 'test:cross:integration has not passed on this head')" \
  "${rest[@]}" "${four[@]}" 'Tests (test:cross:integration)='
check "one that failed after it had passed" "$(no 'test:web:debug has not passed on this head')" \
  "${rest[@]}" "${all[@]}" 'Tests (test:web:debug)=failure'
check "one that passed after it had failed" "$yes" \
  "${rest[@]}" 'Tests (test:web:debug)=failure' "${all[@]}"
check "a run cancelled before its tests began" "$yes" "${rest[@]}" 'Tests=cancelled' "${all[@]}"
check "tests asked for again and not begun" "$(no '1 of 15 checks are not green')" \
  "${rest[@]}" "${all[@]}" 'Tests=cancelled'
check "a red gate beside green tests" "$(no '1 of 14 checks are not green')" \
  "${rest[@]}" "${all[@]}" 'Perf gate=failure'
