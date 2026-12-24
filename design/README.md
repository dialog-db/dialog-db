# Design

How we get from a complaint, a bug or a feature request to a problem worth
solving and an approach worth building, with the reasons written down.
Each topic is one file, `<topic>.md`: the top story, with its title,
description, problem and approach, and the phase it is in. Its working
material sits beside it in `<topic>/`. The
[`design` skill](../.claude/skills/design/SKILL.md) is how a topic is run;
the practice is Rich Hickey's
[Design in Practice](https://github.com/matthiasn/talk-transcripts/blob/master/Hickey_Rich/DesignInPractice.md).

A design topic decides what is worth building. A
[research](../research/README.md) topic measures a question a design topic
could not settle by reasoning; the two link to each other.

## Layout

```
design/
  README.md                 this index: every topic, with its phase
  <topic>.md                the top story: title, description, problem,
                            approach, and the phase it is in
  <topic>/
    journal.md              reflective inquiry, kept current, then an entry
                            per sitting, newest last
    claims.md               the claims ledger: what the topic rests on, each
                            a fact with evidence, a hypothesis with its test,
                            or an opinion with its owner
    glossary.md             terms the topic needs, defined once
    use-cases.md            what the user could accomplish were the problem
                            solved; How filled in the Design phase
    direction.md            the strategy decision matrix
    design-<decision>.md    one implementation decision matrix per decision
    diagrams/               of the problem first, then of the solution
```

## Phases

Every topic states one, at the top of its file:

- **Describing:** writing down the situation, without saying what the
  problem is.
- **Diagnosing:** from symptoms, or from a feature, to the cause.
- **Delimiting:** stating the problem succinctly, and its scope.
- **Directing:** use cases, approaches, a strategy decision matrix, a
  chosen direction.
- **Designing:** implementation decisions, each with its own matrix.
- **Building:** decided and being built; design continues as
  implementation decisions come up.
- **Landed:** merged. Terms that outlive the topic move to
  `notes/glossary.md`.
- **Dropped:** decided not to do, with why.

Backtracking moves a topic to an earlier phase and says so in its journal.

## Topics

- [When a computed number misses the fact it should match](decimal-arithmetic.md)
  **Building.** Exact arithmetic and local precision checks are in progress.
  The [comparison](decimal-arithmetic/direction.md) explains the choice.

- [A composite value that holds a syntax tree and is read in place](composite-value.md):
  **Building.** A map, a record (the map whose keys are attributes) or a
  list, one canonical encoding with keys once, a size on every nested
  body and offsets on a long sequence, read as a view of its buffer, and
  named by its merkle reference.
- [A parameter holds one variable or one constant](patterns.md):
  **Building.** Patterns build and take apart the canonical composite
  values from #843 (#778); a rule that holds one runs in a query layer
  and is refused at commit. The [plan](patterns/plan.md) is the work.
- [A read follows the head it should have pinned](query-isolation.md):
  **Building.** Every unit of isolation (a query, a select, a poll, a
  transaction) reads one revision, and the types make a live read
  unwritable; the [journal](query-isolation/journal.md) records what the
  harness found on main.
- [The search tree's concerns are not expressed as capabilities](tree-node-reads.md):
  **Building.** The tree talks in nodes through capabilities it performs on
  the environment; caching, decoding and storage form belong to providers.
  The [plan](tree-node-reads/plan.md) is for whoever builds it.
- [A subscribed view answers its first tree and then its changes, from the engine's own maintenance](views.md):
  **Designing.** Per-level changes from a nested fold, a
  renderer-neutral mount layer of key-path edits, and appliers per
  target, decided 2026-11-30; the [plan](views/plan.md) is unbuilt.
- [A concept and a query are two ways to name a group of attributes](relations.md):
  **Describing.** The maintainer's proposal to drop concepts for declared
  attributes, queries, `deduce` and `assert`; the sketches are kept as
  given, and nothing is decided.
- [A definition lives only in the analyzer that read it](stored-definitions.md):
  **Designing.** A concept, query, view or macro written in the notation
  is a `definition:` made of its canonical form, a `source:` holding what
  was written and what each name meant, and a `binding:` that names it,
  all under `dialog.`; the stored shape, retraction and macros are with
  the maintainer. The [worked example](stored-definitions/worked-example.md)
  shows each form and the facts it leaves.
- [Macros as rules](macros.md): **Designing.** A slim set of primitive forms (`rule`, two
  kinds of application, the write relations) and every other form a macro
  that is a rule. The [core forms](macros/primitive.md) are defined and
  run on Dialog-DB ([`design/macros/poc.md`](https://github.com/dialog-db/dialog-db/blob/research-data/design/macros/poc.md) on `research-data`) as a proof of concept; syntax is not
  stored yet.
- [A replica cannot read or write what it held once a pull moves its head](held-across-pull.md):
  **Building.** A head adopted by root leaves every changed leaf by
  reference, so reads and writes of keys the replica held wait on the
  remote. A download can bring along only what the replica holds, and a
  pull can retry when a commit overtakes it.
- [A typed variable over a field of no declared type fails the query](typed-read-of-untyped-field.md):
  **Building.** A value of another type than the variable's failed a
  plain concept read and was passed over by every other read. Every read
  now takes it for a fact of another attribute: passed over, not elected
  among, and absent to a variable that may be.
- [Importing a large dataset into dialog](large-transactions.md):
  **Delimiting.** As one commit an import holds every new node in memory
  until it seals; as many commits it writes the same nodes again and
  again. The objective is confirmed; its bounds (how large, on what
  machine, within what memory and time) are not yet stated.
- [A consumer that can only query cannot draw a branch's search tree](tree-exploration.md):
  **Building.** The one embedder that shows the tree reads blocks
  through machinery of its own. A node is a handle that five accessors
  read, the environment decoding once; what a replica holds is learned
  and changed by commands. Built on top of the session stack.
- [Writers on separate branches wait on one another in the file archive](file-writers.md):
  **Building.** One file, an extent per writer: processes on separate
  branches write without waiting on one another, as they do on main.
- [A commit that lost its branch's race replays even when nothing it read changed](replay-avoidance.md):
  **Describing.** Split out of file-writers: capturing what a transaction
  considered, so a replay is skipped when nothing it read overlaps.
- [A read does not say which layers it reads, so nothing can observe that changing](layer-resolution.md):
  **Directing.** Which layers a read covers, what a layer name stands
  for and which layer's value wins are chosen outside the query. The
  [matrix](layer-resolution/direction.md) compares the status quo,
  internal and external layers, and a composite whose members and order
  are facts.
- [A window whose bounds a fact holds reads its whole list](window-bounds.md):
  **Directing.** A range comes only from a constant in the rule, so a
  window held as a fact reads every member at a first poll and more at
  a scroll. A list is a keyed collection, and a scan takes its range
  from the incoming row (B, not built). How a window and a scroll are
  said is in `window-bounds/sketch.md`, awaiting confirmation.
