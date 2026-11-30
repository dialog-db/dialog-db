# Journal: a view as facts

## Where things stand

**Exploring.** Nothing is built or measured yet. The topic's file sets
the bars. Next: write the two scenarios as rules deriving node facts,
on a branch from main, and find what main lacks for it.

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
