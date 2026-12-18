# Takeover, 2026-12-18 (second cloud supervisor)

Read `README.md` in this folder first. Everything in it was still true at
the takeover (heads checked against the remote). This note records only what
changed.

## What changed

- The first supervisor hit its limit. Its sessions, and every session in the
  README's "Sessions" table, cannot be reached from the new supervisor
  session. Don't count on the legacy worker, the reviewer, or the #1074
  worker answering.
- `wip/m1-1074` was never pushed. Whatever the #1074 worker did is lost, and
  #1074 starts again from `origin/wip/m1-h2-join` (4da817273).
- The scheduled check-in `trig_01GN6j75Fs4gYL2Adtq22NAL` and the #1073 PR
  subscription belong to the old session; nobody acts on them now.
- #1073 (all three findings) is still with the maintainer's own agent.
- The new supervisor session had no GitHub write or API access at takeover:
  it could clone and fetch, but not push, and not read issues or PR comments.

## What the #1074 cases are

The issue body was not readable here. The cases are in the reviewer's ignored
probe `it_answers_what_was_wrong_before_h2`
(`rust/dialog-notation/tests/h2_review.rs` on `review/h2-probes`, e2e1e1a6d):

| read | owner |
|---|---|
| `(select (?p :a/n ?v) (?q :r/f32 ?v))` → {n:1} | #1073, third finding |
| `(select (?p :a/n ?x) (?q :a/i ?y) (?x = ?y))`, and the reverse order | #1074 (a): refuse at the check (G6's variant), nothing written |
| `(select (?p :c/u {:v ?v}) (?q :r/f32 ?v))` with `(concept (?p :c/u {:v ?r}) (?p :a/any ?r))` → {x:2, x:4} | #1074 (b): must answer in both orders; find the root cause, fix the class |

The probe expects {n:1} for (a), written before the maintainer's decision.
The README's step 2 (refuse at the check) governs.

## Where the new supervisor's work is

Branch `wip/m1-1074`, from `wip/m1-h2-join`, in this container until GitHub
access lets it push. Progress is recorded below as it lands.

## Progress

- (none yet)
