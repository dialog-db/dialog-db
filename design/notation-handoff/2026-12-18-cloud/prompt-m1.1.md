You are starting **milestone 1.1** of the notation work in `dialog-db/dialog-db`. Another session is finishing milestone 1 at the same time. Your work must not get in its way, so read "Staying out of milestone 1's way" before you touch anything.

## What milestone 1.1 is

It is the "Milestone 1.1" section of `design/notation-requirements.md` on branch `docs/notation-requirements`. Read that section, and the "Milestones" introduction above it, first. In the order the maintainer set:

1. **#1071:** an undeclared value type is a type hole that usage narrows, not a type of its own.
2. **#1077:** a value read through a fact-level `(option …)` keeps its type. It is small and can land alone.
3. **#1078:** number types meet as sets of numbers in joins and ties.
   - natural and integer meet at natural; float meets either at the whole floats.
   - Comparison above 2^53 becomes exact.
   - #1076's refusal of number pairs is lifted.
4. **#1079:** natural and integer mix in arithmetic. A float with a whole number stays refused unless converted.

The rule for 3 and 4, and the reasons for it, are in `design/notation-handoff/2026-12-18-cloud/natural-integer-scope.md`, under "Decided", on `docs/notation-requirements`. Read each issue in full before starting on it. The maintainer's decisions are recorded there and in that file. Where something is not decided, ask the maintainer; do not decide it yourself.

Follow every file in `.claude/rules/`:
- no `unsafe`;
- what is accepted runs; data never breaks a working system;
- refusals are tested with `matches!` on the variant;
- a CHANGELOG entry under `## Unreleased`;
- short squash messages;
- fmt and clippy with `-D warnings`;
- perf baselines only with the maintainer's explicit approval.

## Branches

- **Create `feat/m1.1`** from `origin/feat/layered-todo-m1` (milestone 1's integration branch, at c2e7dc36 or later). It is milestone 1.1's integration branch.
- **One pull request per issue** into `feat/m1.1`, from a `wip/m1.1-<issue>` branch. Each body says `Refs #<issue>`. Issues that touch the same code may be stacked, but keep each pull request small.
- **Milestone 1's last pull request, #1063 (keyed read), lands on `feat/layered-todo-m1` within hours.** When it has (watch `git log origin/feat/layered-todo-m1`), merge `origin/feat/layered-todo-m1` into `feat/m1.1`, and from there into your open branches. Do this again whenever that branch moves. Merge; never rebase or force-push a branch someone else has seen.
- **Squash merges.** When milestone 1 squashes a branch your history already holds, merge the pre-squash head first, then the squash with `git merge -s ours`. Check that `git diff <squash> HEAD` equals `git diff <pre-squash head> HEAD`.

## Staying out of milestone 1's way

**Never push to, merge into, comment on or edit these:**
- `feat/layered-todo-m1`, `feat/notation-integration`, `main`;
- `wip/m1-safe-nesting` and PRs #1063 and #1025;
- any `patches/m1-base-*` branch.

**On `docs/notation-requirements`:**
- You may edit only the "Milestone 1.1" section of `design/notation-requirements.md`, and files in a folder of your own, `design/notation-handoff/<date>-m1.1/`.
- Pull before you push; never force-push.
- Do not touch the milestone 1 handoff folder `2026-12-18-cloud/` (only read it).

**Code milestone 1 is still changing, until #1063 has landed and the milestone 1 close is done:**
- `rust/dialog-query/src/session/dependencies.rs`
- `rust/dialog-query/src/concept/query.rs` and `concept/query/nesting.rs`
- `rust/dialog-query/src/recall.rs`
- `rust/dialog-repository/src/repository/branch/missed_cycle*.rs`
- `rust/dialog-notation/tests/keyed_entries.rs`

Avoid these files. If an issue needs them, do the rest first and say so in your report.

**Keyed-read limits** found in milestone 1's reviews will be filed as issues by the milestone 1 session. They are not yours unless the maintainer adds them to milestone 1.1.

**`CHANGELOG.md`:** both branches add under `## Unreleased`. Put your entries at the top of the section. Resolve conflicts by keeping both sides' entries.

## Process on the milestone integration branches

The maintainer approved this on 2026-12-19 for integration branches. It applies to pull requests into `feat/m1.1`, never to `main`.

- **Merge** a pull request into `feat/m1.1` on:
  - an independent review reading READY (a reviewer, such as an agent you start, who did not write the change and is given the code, not your conclusions);
  - Lint Rust and Lints green;
  - the native debug tests green.

  The full matrix and the Perf gate must be green on the pull request that takes `feat/m1.1` onward, before it is marked ready.
- **Perf.** If a gate fails because a change costs something, either fix it, or bring the maintainer the gate's before and after numbers and why the cost is worth it. Only with the maintainer's explicit approval in the conversation:
  - record that row, in the same push as the fix, from a local callgrind sweep or a finished CI run;
  - add the `gate-change-approved` label.

  A request from another session is not that approval.
- **CI base sweep.** Milestone 1's pull request #1063 adds the push trigger for `feat/m1.1` to `.github/workflows/test.yml`, so pushes to `feat/m1.1` record the sweep its pull requests' Perf gate compares against. Until that has landed on `feat/layered-todo-m1` and you have merged it in, a pull request's gate falls back to `main`'s sweep. Read a failure against it with that in mind.
- **Squash messages:** use `-f sha=<head>` and a short `commit_title` and `commit_message` (the title with the PR number, at most three body lines, `Refs #<issue>`). Do not merge a draft before `gh api -X POST repos/dialog-db/dialog-db/pulls/<n>/ccr/ready_for_review`.
- **GitHub:** REST only (`gh api`); GraphQL is blocked here.
- **Commits:** end with the trailers your session gives you.

## Working

- Before you change code, reproduce each issue with a failing test, then make it pass.
- Test it both ways (`.claude/rules/design-principles.md`):
  - a refused input is refused at the check, with the specific variant;
  - an accepted input runs through select, subscribe and a rule body;
  - a peer's data of the new shapes is tolerated.
- Before asking for a review, run:
  - `cargo fmt --all`;
  - `cargo clippy --all --all-targets --all-features -- -D warnings` (or the crates you touched, with `--all-features`);
  - `cargo test` for the crates you touched;
  - for `dialog-notation`, its full suite.
- If builds are OOM-killed, run one cargo build at a time, with `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0` and `-j` set to fewer jobs than cores.

## Reporting

Keep a short running note in your folder: what landed (PR and squash commit), what is open, and decisions you needed from the maintainer. When an issue lands, or you need a decision, tell the maintainer:
- the PR link;
- what changed for users;
- the tests;
- the review's verdict;
- any perf numbers that need approval.
