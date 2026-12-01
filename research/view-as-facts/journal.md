# Journal: a view as facts

## Where things stand

**Shelved.** The facts model is correct and its deltas are the size of
the change, but it is slower than the best existing implementation on
every scenario, end to end: one tag in 512 cards about 5.3 ms (nested
fold 4.5 ms, #909's projection about 0.95 ms), first render 42.7 ms
(12.2 ms), the three-level view 20.5 ms (7.4 ms). Its poll evaluates the
node rule over all the data on every commit. The report is in the
topic's file.

## Datasets

Both scenarios are generated in code by the harness, from fixed
entity names: no file. The 512-card one names its cards
`id:card-000` to `id:card-511`, each titled `Card <n>` and tagged
`todo`, in one notebook `id:work`.

## 2026-11-30 — What main can express before anything is written

**Question.** Which of the pieces a view as facts needs does main have?

**Method.** Read the code on main (853c04c9e).

**Results.**

- **Placing a conclusion in a layer.** An attribute's descriptor takes
  `"in": "<layer>"`. On main it appears only in the heads of inductive
  rules (`assert!`), which write facts when a command fires
  (`stack.rs`, the `session:state` counter). A deductive rule derives
  when it is read and writes nothing. Whether a deduced attribute with
  `"in"` is read from that layer is not settled by reading. The spike
  tries it.
- **Deriving a node's entity.** Main has no formula that makes an
  entity from values. `entity/derive` (`formula/entity.rs`) exists only
  on `feat/notation-poc`. A node is one per placement (a card under two
  notebooks is two nodes), so it needs an entity of its own. A composite
  value cannot stand in for it, because a node's facts are facts of an
  entity, and a concept reads them back per entity. A concept of
  several many-valued fields on one entity crosses them: the first
  version of `it_reports_a_repeat_nested_under_a_repeat` gave four
  bylines for two authors that way.
- **Reading one layer.** An attribute query has a `layer` term (the
  fifth argument of `AttributeQuery::new`), so a read can be scoped to
  one layer.

**Decision.** The spike borrows `entity/derive` from
`feat/notation-poc` for the measurements, since the model cannot be
written on main without it, and says so in the report. Not decided
otherwise.

## 2026-11-30 — The bars move to end to end, before any measurement

**Question.** What does "no worse" mean here?

**Method.** The maintainer, relayed by the coordinating session before
any number was taken: "view as a channel MUST be at least as fast and
efficient as what we were doing before, if it requires more work like
taking facts and then translating them into tree or what not would make
things slower and worse".

**Results.** The bars in the topic's file changed:

- The measurement is end to end, from a commit to the renderer's list of
  edits. The engine's poll alone no longer counts.
- "Before" is the best existing implementation per scenario: #909's
  projection where it applies, and the nested fold of #916.
- The first render of the 512-card notebook is a third scenario.
- Slower or larger on any scenario is failure, and there is no middle.

**Decision.** The bars are moved before measuring. No result was in when
they changed.

## 2026-11-30 — The benchmark operations, and an ordered stream, before any measurement

**Question.** What else must the measurement cover?

**Method.** The maintainer, relayed before any number was taken:
"bloom does not guarantee an order, we on the other hand could imply
that messages arrive in order if that helps us optimize", and "we need
this to be competing on performance with solidjs and svelte and stuff,
so it should be blazing fast not just acceptable".

**Results.** The topic's file now has:

- the js-framework-benchmark's operations on a flat list of 1,000 rows,
  for both models, in microseconds split into commit, poll and edits;
- both models compared as ordered streams;
- "at least as fast as before" as the floor, with the gap to a
  fine-grained framework's single-row update named, with its causes.

**Decision.** The bars are moved before measuring.

## 2026-12-01 — The node facts are correct, kept incrementally, and their deltas are the size of the change

**Question.** Do node facts derived by deductive rules hold what a fresh
evaluation gives after each commit? What does each subscription's delta
hold, and does any commit evaluate a query again whole?

**Method.** `view_facts_tests.rs`, on c4c9c1dee with `entity/derive`
borrowed. Three deductive rules derive card nodes (the entity derived
from the card and its notebook, with its parent notebook, its card and
its title), card tags (one row per tag, on the card node) and byline
nodes (the entity derived from the card node and the author, with its
parent card node, its author and the author's name). Each is read by an
ordinary `Branch::subscribe` of a concept query. After every commit, each
subscription's rows are compared with a select of the same query, by
entity and field values. Debug, test profile, one run (these are counts,
not timings).

**Results.** All rows equal a select after every commit of both
scenarios. Rows in each delta, as asserted + retracted, and whole
evaluations:

| commit | card nodes | card tags | byline nodes | evaluated again |
|---|---|---|---|---|
| first poll (3-level) | 4 + 0 | 0 + 0 | 4 + 0 | each once |
| Bob added to three | 0 | 0 | 1 + 0 | 0 |
| Ann renamed Anne | 0 | 0 | 3 + 3 | 0 |
| one moved home to work | 1 + 1 | 0 | 2 + 2 | 0 |
| Bob taken from one | 0 | 0 | 0 + 1 | 0 |
| shared taken out of home | 0 + 1 | 0 | 0 + 1 | 0 |
| first poll (512 cards) | 512 + 0 | 512 + 0 | 0 | each once |
| one tag on card 17 | 0 | 1 + 0 | 0 | 0 |

**Decision.** Three of the bars hold: correct, a delta in the size of the
change, and no whole evaluation per commit. That includes the byline
rule, which joins a card to another entity's name and concludes for a
derived entity. I had expected that rule to defeat per-entity
maintenance; it does not. The cost bar, end to end against #909's
projection and the nested fold, is not measured yet.

Commits: `c4c9c1dee`, and the test as committed with this entry.

## 2026-12-01 — "No recompute" was not "incremental": the node rules are evaluated over every card

**Question.** What does the facts model's poll cost for one tag on one
of 512 cards, and where does it go?

**Method.** `dialog-perf/examples/view_bench.rs`, release, one run
under callgrind (`--toggle-collect=dialog_perf_measured`, only the
poll counted), the counting allocator for allocations.

**Results.**

| phase | instructions | outside the allocator | allocations |
|---|---|---|---|
| commit | 1,362,881 | 1,031,545 | 1,077 |
| poll (three subscriptions) | 34,339,934 | 26,860,740 | 28,567 |
| edits | 3,783 | 2,309 | 7 |

91% of the poll is `Subscription::maintain` calling
`Subscription::evaluate` on the card tags' concept query. Inside it,
`entity/derive` is called 2,563 times (5 per card, for all 512 cards),
costing 10.1M instructions, 7.5M of them base58 encoding.

**Decision.** This contradicts the previous entry's "kept
incrementally". The subscription did not count a recompute, but its
maintenance evaluated the rule over every card: the work is in the size
of the data, not of the change. The delta it reported was one row; the
work to find that row was all 512. A rule that concludes for an entity
it derives cannot be restricted to the entity the commit touched (the
card), since the conclusion is about another entity (the node). The
recompute counter does not show this. The previous entry's delta counts
stand; its claim about incremental work does not.

## 2026-12-01 — End to end, the facts model is slower on every scenario

**Question.** Is the facts model at least as fast as the best existing
implementation, end to end, on each scenario?

**Method.** `view_bench` for the facts model (this branch) and the
nested fold (`harness/nested_fold_view_bench.rs`, built on `4fab7e5ce`):
release, each in its own target directory. The edit outputs were
diffed and are equal. Wall time: `view_bench wall <scenario> 7`, three
rounds interleaved with #909's own timing test, nothing else running.
Instructions and allocations: one callgrind run per phase. Raw output
in `results/`.

**Results.** See the report in the topic's file. End to end:

| scenario | facts | nested fold | #909 |
|---|---|---|---|
| one tag in 512 cards | ~5.3 ms | ~4.5 ms | ~0.95 ms |
| first render of 512 cards | ~42.7 ms | ~12.2 ms | |
| three-level view, five commits | ~20.5 ms | ~7.4 ms | |

**Decision.** Shelved. The facts model is slower on every scenario. The
cause is that a rule concluding for a derived entity is evaluated over
all the data on every commit.
