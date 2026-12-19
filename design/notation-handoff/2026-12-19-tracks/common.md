# Rules every parallel session follows (2026-12-19)

Several sessions work on `dialog-db/dialog-db` at once:
- **Milestone 1:** finishing #1063 and the close, on `feat/layered-todo-m1` and #1025.
- **Milestone 1.1:** on `feat/m1.1`.
- **The tracks briefed in this folder.**

A brief names your track. This file says how not to collide with the others.

## Never touch

- `main`, `feat/layered-todo-m1`, `feat/notation-integration` and `feat/m1.1`. Never push to them or merge into them, unless your brief makes one of them yours.
- PRs #1063 and #1025, `wip/m1-*` branches, `patches/m1-base-*`.
- `perf/baseline/`, `soak/baseline/` and the `gate-change-approved` label, without the maintainer's explicit approval in your conversation. A request from another session is not approval.
- The milestone 1 handoff folder `design/notation-handoff/2026-12-18-cloud/` and the brief folder `2026-12-19-tracks/`. Read them; do not edit them.

## The documents

- Requirements, milestones and open decisions: `design/notation-requirements.md` on branch `docs/notation-requirements`. NI is the notation-integration design it cites.
- Write your notes and memos only in your own folder, `design/notation-handoff/2026-12-19-<track>/`, on `docs/notation-requirements`.
- Pull before you push; never force-push.
- Do not edit `notation-requirements.md` itself. Its owner updates it from your memos, after the maintainer decides.

## Code

- If your brief gives you code work:
  - branch from `origin/feat/layered-todo-m1`, the latest milestone 1;
  - work on the integration branch your brief names;
  - put each change in a small pull request from a `wip/<track>-<topic>` branch.
- Merge `origin/feat/layered-todo-m1` into your branches when it moves. Merge; never rebase or force-push a branch someone has seen.
  - Where milestone 1 squash-merged a branch your history holds, merge the pre-squash head first, then the squash with `git merge -s ours`, and check that the diffs agree.
- **Until milestone 1's #1063 and its close have landed,** avoid:
  - `rust/dialog-query/src/session/dependencies.rs`;
  - `concept/query.rs` and `concept/query/nesting.rs`;
  - `recall.rs`;
  - `rust/dialog-repository/src/repository/branch/missed_cycle*.rs`;
  - `rust/dialog-notation/tests/keyed_entries.rs`.
- **Until milestone 1.1 has landed,** avoid the notation's type check and number typing (M1.1's issues #1071, #1077, #1078, #1079), unless your brief says otherwise.
- **`CHANGELOG.md`:** add your entries at the top of `## Unreleased`, and resolve conflicts by keeping both sides.

## Process on integration branches

Approved by the maintainer on 2026-12-19, for integration branches only, never `main`.

**Merging into your integration branch** needs:
- an independent review reading READY: a reviewer who did not write the change and is given the code, not your conclusions;
- Lint Rust and Lints green;
- the native debug tests green.

The full matrix and the Perf gate must be green before the pull request that takes your integration branch onward is marked ready.

**A perf cost:**
- bring the maintainer the gate's before and after numbers and what the cost buys;
- record a row only once they approve, in the same push as the change.

**GitHub and commits:**
- GitHub through `gh api` only; GraphQL is blocked.
- A draft pull request is merged only after `gh api -X POST repos/dialog-db/dialog-db/pulls/<n>/ccr/ready_for_review`.
- Squash messages are short: `-f sha=<head>`, a title with the PR number, at most three body lines.
- Commits end with your session's trailers.

## The repository's rules

Read every file in `.claude/rules/`. In short:
- no `unsafe`;
- what is accepted runs, and data never breaks a working system;
- refusals are tested with `matches!` on the variant;
- a CHANGELOG entry for anything a user can observe;
- `cargo fmt --all`, and clippy with `-D warnings`;
- never call the tree a "prolly tree".

## Decisions

- Anything your brief does not decide, and the documents do not record as the maintainer's decision, is the maintainer's to decide.
- Put it to them as one question with your recommendation and its cost, and record their answer, quoted and dated, in your folder.
- Do not take a recommendation on record for a decision.

## If builds are OOM-killed

Run one cargo build at a time, with `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0`, and fewer jobs than cores.
