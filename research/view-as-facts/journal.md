# Journal: a view as facts

## Where things stand

**Exploring.** Nothing is measured yet. The topic's file sets the bars,
moved to end to end before any measurement (see the last entry). Built:
the node rules for both scenarios, as spike tests, with `entity/derive`
borrowed from `feat/notation-poc`. Next: correctness and the deltas,
then the end-to-end harness for all three models.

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
