# Incremental view maintenance audit: journal

## Where things stand

**Exploring.** Part 1, the audit, is written
([audit.md](audit.md)) with a probe test per shape. A concept query is
maintained per touched head across every rule shape the engine accepts
(entity-local, joins, negation, formulas, ranges, `session:` rules,
cardinality-one elections); a recursive concept is continued
semi-naively. Recomputed whole on every touched commit: a `PremiseQuery`,
a fold subscribed as a plain query, the inner fold of a nested fold, and
a plain rule that reads a recursive concept. A deductive rule admits no
`reduce`. Next: Part 2, a `PremiseQuery` maintained like the rule its
body is.

## Datasets

None. Each probe builds its own handful of facts from fixed entity names.

## 2026-12-01 — Which shapes a subscription maintains

**Question.** For each query shape, which path does a poll take on an
unrelated commit, a commit that adds or changes a row, and one that
takes away a row's last derivation?

**Method.** `audit_tests.rs`: one test per shape, each a subscription
with `counting()` over a sequence of commits, classifying each poll by
the change in `recomputes` and `maintenances`, reporting the rows its
fact scans read, and asserting the subscription equals a fresh select
after every step. Run with
`cargo test -p dialog-repository --lib audit_tests -- --nocapture --test-threads=1`
at `853c04c` plus the probes, the `test` profile.

**Results.** Every probe passes, so after each step the subscription
equalled a fresh select. The raw lines:

```
PROBE cardinality-one read with a ranking | first poll | Recomputed | rows read 1 | rows moved 1
PROBE cardinality-one read with a ranking | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE cardinality-one read with a ranking | a newer claim outranks | Maintained | rows read 2 | rows moved 2
PROBE cardinality-one read with a ranking | the winner is retracted | Maintained | rows read 1 | rows moved 2
PROBE one deductive rule | first poll | Recomputed | rows read 1 | rows moved 1
PROBE one deductive rule | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE one deductive rule | add a row | Maintained | rows read 1 | rows moved 1
PROBE one deductive rule | change a row | Maintained | rows read 1 | rows moved 2
PROBE one deductive rule | retract the last derivation | Maintained | rows read 0 | rows moved 1
PROBE concept over stored fields | first poll | Recomputed | rows read 2 | rows moved 1
PROBE concept over stored fields | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE concept over stored fields | add a row | Maintained | rows read 2 | rows moved 1
PROBE concept over stored fields | change a row | Maintained | rows read 2 | rows moved 2
PROBE concept over stored fields | retract a row | Maintained | rows read 1 | rows moved 1
PROBE fold as a plain subscription | first poll | Recomputed | rows read 3 | rows moved 2
PROBE fold as a plain subscription | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE fold as a plain subscription | add a tag | Recomputed | rows read 4 | rows moved 2
PROBE fold as a plain subscription | retract the last tag | Recomputed | rows read 3 | rows moved 2
PROBE standing fold | add a tag | recomputes 2 | refolds 3
PROBE standing fold | retract the last tag | recomputes 2 | refolds 4
PROBE nested fold | first poll | recomputes 2
PROBE nested fold | add a tag | recomputes 3 | inner fold recomputes 2
PROBE nested fold | retract the last tag | recomputes 4 | inner fold recomputes 3
PROBE premise query joining two entities | first poll | Recomputed | rows read 2 | rows moved 1
PROBE premise query joining two entities | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE premise query joining two entities | add the person side | Recomputed | rows read 3 | rows moved 0
PROBE premise query joining two entities | add the company side | Recomputed | rows read 4 | rows moved 1
PROBE premise query joining two entities | rename the joined company | Recomputed | rows read 4 | rows moved 2
PROBE premise query joining two entities | retract the last derivation | Recomputed | rows read 2 | rows moved 1
PROBE premise query with a range comparison | first poll | Recomputed | rows read 1 | rows moved 1
PROBE premise query with a range comparison | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE premise query with a range comparison | add a row below the bound | Recomputed | rows read 2 | rows moved 0
PROBE premise query with a range comparison | cross the bound | Recomputed | rows read 2 | rows moved 1
PROBE recursive rule | first poll | Recomputed | rows read 780 | rows moved 780
PROBE recursive rule | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE recursive rule | add an edge | Maintained | rows read 40 | rows moved 40
PROBE recursive rule | retract an edge near the end | Maintained | rows read 76 | rows moved 78
PROBE recursive rule whose retraction rebuilds | first poll | Recomputed | rows read 857 | rows moved 780
PROBE recursive rule whose retraction rebuilds | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE recursive rule whose retraction rebuilds | add an edge | Maintained | rows read 43 | rows moved 40
PROBE recursive rule whose retraction rebuilds | retract an edge near the end | Maintained | rows read 818 | rows moved 78
PROBE rule joining two entities | first poll | Recomputed | rows read 2 | rows moved 1
PROBE rule joining two entities | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule joining two entities | add the person side | Skipped | rows read 0 | rows moved 0
PROBE rule joining two entities | add the company side | Maintained | rows read 4 | rows moved 1
PROBE rule joining two entities | rename the joined company | Maintained | rows read 6 | rows moved 2
PROBE rule joining two entities | retract the last derivation | Maintained | rows read 0 | rows moved 1
PROBE rule reading a formula | first poll | Recomputed | rows read 1 | rows moved 1
PROBE rule reading a formula | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule reading a formula | add a row | Maintained | rows read 1 | rows moved 1
PROBE rule reading a formula | change a row | Maintained | rows read 1 | rows moved 2
PROBE rule reading a formula | retract a row | Maintained | rows read 0 | rows moved 1
PROBE rule reading a recursive concept | first poll | Recomputed | rows read 12 | rows moved 6
PROBE rule reading a recursive concept | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule reading a recursive concept | rename an ancestor | Recomputed | rows read 12 | rows moved 6
PROBE rule reading a recursive concept | add an edge | Recomputed | rows read 20 | rows moved 4
PROBE rule with a negated premise | first poll | Recomputed | rows read 1 | rows moved 1
PROBE rule with a negated premise | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule with a negated premise | add a row | Maintained | rows read 1 | rows moved 1
PROBE rule with a negated premise | the negated fact arrives | Maintained | rows read 4 | rows moved 1
PROBE rule with a negated premise | the negated fact goes | Maintained | rows read 2 | rows moved 1
PROBE rule with a negated premise | retract the last derivation | Maintained | rows read 0 | rows moved 1
PROBE rule with a range comparison | first poll | Recomputed | rows read 1 | rows moved 1
PROBE rule with a range comparison | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE rule with a range comparison | add a row below the bound | Maintained | rows read 1 | rows moved 0
PROBE rule with a range comparison | cross the bound | Maintained | rows read 1 | rows moved 1
PROBE rule with a range comparison | retract a row | Maintained | rows read 0 | rows moved 1
PROBE attribute query | first poll | Recomputed | rows read 1 | rows moved 1
PROBE attribute query | unrelated commit | Skipped | rows read 0 | rows moved 0
PROBE attribute query | add a row | Maintained | rows read 1 | rows moved 1
PROBE attribute query | change a row | Maintained | rows read 1 | rows moved 2
PROBE attribute query | retract a row | Maintained | rows read 0 | rows moved 1
PROBE rules in the session layer | first poll | Recomputed | rows read 2 | rows moved 1
PROBE rules in the session layer | a primary commit outside the cover | Skipped | rows read 0 | rows moved 0
PROBE rules in the session layer | a primary commit adds a row | Maintained | rows read 2 | rows moved 1
PROBE rules in the session layer | a session write adds a row | Maintained | rows read 2 | rows moved 1
PROBE rules in the session layer | a session write renames the joined company | Maintained | rows read 17 | rows moved 6
PROBE rules in the session layer | a session retraction removes the last derivation | Maintained | rows read 0 | rows moved 1
```

**Decision.** The table in audit.md section 2 is these lines. Two
findings the brief did not expect: a deductive rule with `reduce` is
refused at compile (`ReduceInOpenRule`), so "a rule with a reduce" is not
a shape a subscription meets; and a recursive concept's retraction that
the retained fixpoint declines is rebuilt from nothing yet counted as a
maintenance (818 rows read against 76 for a continued retraction, same
chain of 40), so `recomputes` under-counts for recursion.

## How to reproduce

```
cd rust
CARGO_TARGET_DIR=target cargo test -p dialog-repository --lib audit_tests -- --nocapture --test-threads=1
```
