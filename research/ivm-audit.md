# Incremental view maintenance audit

**Status: Exploring**, on the branch `research/ivm-audit`. The record of
what was read, probed and measured is the [journal](ivm-audit/journal.md).
The audit is [`ivm-audit/audit.md`](ivm-audit/audit.md); the first gap
closed, a premise query, is [`ivm-audit/premise-query.md`](ivm-audit/premise-query.md)
(on `perf/premise-query-maintained`, merged into this branch); the frame
budget is [`ivm-audit/frame-budget.md`](ivm-audit/frame-budget.md); DBSP
reassessed against both is [`ivm-audit/dbsp-reassessment.md`](ivm-audit/dbsp-reassessment.md).

## The question

Which standing queries does a subscription maintain from the change, and
which does it evaluate again whole on every commit that touches what they
read? For each gap, what prevents restriction, and what would close it?
And how far is a single-fact change from its subscription's delta, against
a 16 ms frame?

## The hypothesis

The maintainer's working assumption is that every standing query is
maintained incrementally. The hypothesis this topic tests is narrower: a
subscription over a concept query is maintained by re-deriving the
entities a change touches, and the shapes that are not concept queries
(a `PremiseQuery`, a fold asked as a plain query, a fold nested in a fold)
fall back to a whole evaluation per touched commit, because nothing names
the entities their rows are about.

## What it is measured against

`origin/main` as it is at the start of the topic, `853c04c`.

- **The audit** is evidence, not reading: every "recomputed whole" and
  every shape no test pins is demonstrated by a probe test that counts
  `Subscription::recomputes` and `Subscription::maintenances` over a
  sequence of commits
  (`rust/dialog-repository/src/repository/branch/subscription/audit_tests.rs`).
- **The first fix** (a `PremiseQuery` maintained like the equivalent rule)
  is measured by the Perf gate's scenarios against `origin/main`, built
  from separate target directories.
- **The frame budget** is measured on a release build, engine side, from
  a single-fact commit to the subscription's delta.

## Bars

- **Premise query, success:** over a sequence of commits (a fact added on
  each side of a two-entity join, a rename of the joined entity, a
  retraction removing the last derivation, an unrelated commit) the
  subscription equals a fresh select after each commit and `recomputes`
  stays at 1, on the volatile and the filesystem providers, through a
  branch and through a stack with a fact in `session:`. No existing
  scenario allocates more.
- **Premise query, failure:** a maintained result that differs from a
  fresh select on any step; or the change needs an allocation on the read
  path of a query that is not a premise query.
- **Frame budget:** a single-fact change to a view of 1,000 rows delivered
  within 16 ms, median and p99, release build. Below that, the topic names
  the costs that keep it there; it tunes nothing.

## Report

Not yet written.
