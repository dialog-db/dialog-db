# A read does not say which layers it reads, so nothing can observe that changing

Phase: **Directing.** See the [design index](README.md) for what the
phases mean, the [journal](layer-resolution/journal.md) for where the
topic stands, the [claims ledger](layer-resolution/claims.md) for what it
rests on and the [direction matrix](layer-resolution/direction.md) for the
approaches under comparison.

## Description

A stack reads and writes several layers: the primary (`memory:`), its own
in-memory layer (`session:`), session layers and durable layers a schema
declares, and channels. On 2026-12-08 a review of
dialog-db/dialog-db#994 (an `active:` alias layer, so the notation's short
write form had a layer to name) found that a rule could read through the
alias and that a read whose layer variable was bound to it had no sound
meaning. Looking for what that read should mean turned up the following,
each observed by a test on main (`625cb310`) or on the notation branch:

- The notation's one-shot `answer` and every read of its `Live` went
  through the bare branch. A read naming a stack layer answered nothing,
  with no error (#1000: 8 of 11 layer cases failed).
- A read naming no layer reads every stream the stack built when it
  opened. Which streams those are is decided in Rust; no fact the query
  reads says so. The selection (`dialog.session/layer`) plays no part in
  reads, only in where a write naming no layer lands.
- A layer cannot be added to a stack once it is open: it is not listed, a
  write into it is refused, a read of it is empty. The maintainer says
  this was not a decision.
- A durable layer moved by another stack or handle is not read until this
  stack dispatches; a dispatch that rewrites a layer's pointer left the
  stack's cached pointer stale (fixed in #1001).
- A subscription observes layers through three separate side channels in
  its poll: a flag for queries that read the branch head, one sequence per
  memory layer sized when the subscription was created, and one head per
  durable layer.
- A read whose layer is a variable bound from a data row, the selection
  row included, is followed correctly when that row changes, at commit
  time and through a live subscription.

## Problem

A read's sources are chosen outside the query: which layers a read with no
layer covers, which store and revision a layer name stands for, and which
layer wins when two hold a value for one single-valued attribute. Because
no fact the evaluation reads records those choices, a change to any of
them is invisible to the engine unless a purpose-built check exists for
that case, and an author cannot say or change them in the language.

## Approach

Not decided. The direction the maintainer and the agent lean to, to be
tested by the matrix and one measurement: every read names its source; the
default source of a read is a **composite** whose membership and order are
facts; a write with no layer lands in the **active** layer, which is a
fact too; channels need no declaration, so a layer nothing declares is a channel
(open if the Rust side opened it; otherwise writes go nowhere and reads
are empty); and a fact that decided what an evaluation read is recorded in that
evaluation's demand cover.

**2026-12-08.** Naming a layer behaves as if a premise resolving it against the layers the stack holds stood before the read or write. A layer that does not exist resolves to nothing: a query returns nothing, a rule does not fire, and the resolution is a dependency a subscription observes. Authors do not write the premise. A direct write from Rust into a layer that does not exist is refused. Main's layer kinds, declarations and naming checks are unchanged.
