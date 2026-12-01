# Research

What we explore before we commit to it, and the measurements that decide
it. Each topic is one file, `<topic>.md`: the idea, its status and, once
the research is done, its report. While the research runs, its working
material sits beside it in `<topic>/`. The
[`research` skill](../.claude/skills/research/SKILL.md) is how a topic is
run. A research topic usually answers a question a
[design topic](../design/README.md) could not settle by reasoning.

## Layout

```
research/
  README.md               this index: every topic, with its status
  <topic>.md              the topic: the idea (question, hypothesis, what
                          success and failure look like), its status, and
                          the report once the research is done
  <topic>/                the working material, while the research runs
    journal.md            what was tried, measured and decided, newest last
    evaluation.md         the axes a decision is measured on, and where each stands
    design.md             the current decision, once there is one
    spike.md              a first round of measurements in full, if there was one
    results/              reports of runs, with their tables and charts
```

A topic has the working files it needs; a proposed one has none, and one
in progress always has a journal.

## Statuses

Every topic states one, at the top of its file:

- **Proposed:** written down, not yet picked up.
- **Exploring:** measuring whether the idea is worth building.
- **Building:** decided; being built, with the measurements that settle the
  open choices.
- **Evaluating:** built; being measured against what it would replace.
- **Landed:** merged. The topic's file ends with its report; what is worth
  keeping as reference moves to `notes/`.
- **Shelved:** not worth it. The topic's file ends with its report, saying
  why.

The status is given here, at the top of the topic's file and, while it
runs, in the journal's "Where things stand"; they change together.

## Topics

- [Incremental view maintenance audit](ivm-audit.md): **Exploring.** Which
  standing queries a subscription maintains from the change and which it
  evaluates again whole, by query shape, pinned by probe tests; then the
  first gap closed (a premise query), the engine-side cost of a change
  against a 16 ms frame, and fan-out, many open views, a window and an
  outline measured against it.
- [Graph queries](graph-queries.md): **Proposed.** A concept's entity field
  names the concept it points to, so a concept describes a graph, a query
  returns it and a subscription follows changes anywhere in it.
- [Read stream size](read-stream-size.md): **Landed**, on
  [dialog-db/dialog-db#784](https://github.com/dialog-db/dialog-db/pull/784)
  over [#806](https://github.com/dialog-db/dialog-db/pull/806). A concept
  read's stream, moved on every read, shrinks from 12 KB to under 2 KB; the
  paths a plain read does not take are boxed, and a test holds the size.
- [Zero-copy answers](zero-copy-answers.md): **Evaluating**, on
  [dialog-db/dialog-db#825](https://github.com/dialog-db/dialog-db/pull/825)
  (the binary answer frame on
  [#831](https://github.com/dialog-db/dialog-db/pull/831)). A query's
  answer read in place from the leaves to the page: late materialization,
  a join keyed on stored bytes, optional fields left-merged, and a binary
  answer frame.
- [Single-file format](single-file-format.md): **Building**, on
  [dialog-db/dialog-db#733](https://github.com/dialog-db/dialog-db/pull/733).
  A replica's blocks in one append-only file, every token stored once.
