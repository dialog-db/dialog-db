# usage: automerge.sh PR SHA_PREFIX TITLE BODY [EXTRA_CHECK]
# Merges only when the head's FULL check suite has completed green (repo rule:
# never merge before the final head's full check suite has completed green).
# For each check name the newest run counts; success, skipped and neutral pass.
# The named checks below (plus EXTRA_CHECK) must be present, so a merge can't
# happen before the suite has started.
n=$1; want=$2; title=$3; body=$4; extra=$5
required="Lint Rust|Lints|Tests (test:native:debug)|Tests (test:native:release)|Tests (test:web:debug)|Tests (test:web:release)"
[ -n "$extra" ] && required="$required|$extra"
green=no
for i in $(seq 1 115); do
  sha=$(gh api repos/dialog-db/dialog-db/pulls/$n --jq .head.sha 2>/dev/null)
  case $sha in [0-9a-f]*) ;; *) sleep 60; continue;; esac
  case $sha in $want*) ;; *) echo "head moved: $sha"; exit 1;; esac
  # Only check runs of the newest workflow run per workflow count: a run cancelled
  # by a newer one (retarget, ready, re-push) leaves stale cancelled/failed checks.
  suites=$(gh api "repos/dialog-db/dialog-db/actions/runs?head_sha=$sha&per_page=50" --jq '[.workflow_runs|group_by(.name)[]|max_by(.id)|.check_suite_id]|map(tostring)|join(",")' 2>/dev/null) || { sleep 60; continue; }
  [ -n "$suites" ] || { sleep 60; continue; }
  # A job that waits on another may not exist yet: wait until every newest workflow run has completed.
  open=$(gh api "repos/dialog-db/dialog-db/actions/runs?head_sha=$sha&per_page=50" --jq '[.workflow_runs|group_by(.name)[]|max_by(.id)|select(.status!="completed")]|length' 2>/dev/null) || { sleep 60; continue; }
  [ "$open" = 0 ] || { sleep 60; continue; }
  export suites
  r=$(gh api "repos/dialog-db/dialog-db/commits/$sha/check-runs?per_page=100&filter=all" --jq '[.check_runs|map(select((.check_suite.id|tostring) as $s|env.suites|split(",")|index($s)))|group_by(.name)[]|max_by(.id)|"\(.name)=\(.conclusion // .status)"]|join("\n")' 2>/dev/null) || { sleep 60; continue; }
  [ -n "$r" ] || { sleep 60; continue; }
  # Judge only once nothing is running: a run superseded by a newer CI run reads
  # cancelled (and its Delta report failure) until the newer run reports.
  running=$(echo "$r" | grep -E '=(queued|in_progress|pending|waiting|requested)$')
  if [ -z "$running" ]; then
    bad=$(echo "$r" | grep -Ev '=(success|skipped|neutral)$')
    [ -n "$bad" ] && { echo "FAIL: $bad"; exit 1; }
  fi
  missing=no
  IFS='|' read -ra req <<< "$required"
  for c in "${req[@]}"; do echo "$r" | grep -Fxq "$c=success" || missing=yes; done
  pending=$(echo "$r" | grep -Ev '=(success|skipped|neutral)$')
  [ "$missing" = no ] && [ -z "$pending" ] && { green=yes; break; }
  sleep 60
done
[ "$green" = yes ] || { echo "NOT GREEN after waiting:"; echo "$r"; exit 2; }
echo "all checks green on $sha:"; echo "$r"
gh api -X POST repos/dialog-db/dialog-db/pulls/$n/ccr/ready_for_review >/dev/null 2>&1
gh api -X PUT repos/dialog-db/dialog-db/pulls/$n/merge -f merge_method=${METHOD:-squash} -f sha=$sha -f commit_title="$title" -f commit_message="$body" --jq '{merged,sha}'
