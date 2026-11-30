# A view as facts

**Status: Exploring.**

## The question

Can a rendered view be flat facts that rules derive, one set per
rendered node, so that a renderer reads it with an ordinary
subscription whose asserted and retracted rows are its edits, instead
of a standing nested fold that reports changes level by level?

## The idea

The maintainer, on how a view reaches a renderer: "Makes me wonder if
UI should be separate channel like `view:` instead of `control:` that
way renderer is just separate effect handler that reads from `view:`
channel and renders it on the screen ... reminds me of bloom".

Read that way, a view is not a nested value. Each rendered node is an
entity with facts of its own: its parent node, its place among its
siblings, and the value of each of its holes. Rules derive them from the
application's facts. A renderer subscribes to those facts. A change
anywhere in the tree then moves the facts of the nodes it touches and
nothing else, because each node is its own row, with no nested fold and
no per-level reporting built for it.

The alternative it is measured against is a standing nested fold
(`feat/nested-fold`, dialog-db/dialog-db#916), with per-level changes
built on top of it (the held follow-up, `feat/nested-fold-levels`).

## Hypothesis

Node facts derived by deductive rules, read by an ordinary
subscription, give a delta proportional to the change, are kept
incrementally across the joins a view needs, and cost no more per poll
than the nested fold on the same data.

## Measured against

End to end, from a commit to the list of tree edits a renderer applies
(insert a node, set a hole, move a node, remove a node), so each model
is charged for everything between the two. The facts model pays for
turning asserted and retracted node facts into edits: grouping a node's
facts, finding its parent and its place, pairing a retract and an
assert into a move. The nested fold pays for whatever it needs to reach
the same list.

"Before" is the best existing implementation on each scenario:

- #909's tree projection (`origin/feat/tree-edit-subscriptions`), where
  it applies, reproduced rather than quoted (0.83 ms median poll was
  reported for the 512-card one-tag case);
- the nested fold as it is on #916 (`feat/nested-fold`), with its record
  delta turned into the same edits.

Each runs in its own target directory, in one container, in one
sitting.

## Scenarios

1. The three-level one: notebooks home and work; card one in home (Ann,
   Bob), card shared in home and work (Ann), card three in work (no
   author); then, one commit each, Bob added to three, Ann renamed
   Anne, one moved from home to work, Bob taken from one, shared taken
   out of home.
2. One tag added to one of 512 cards in one notebook.
3. The first render of that 512-card notebook.

## Reported per scenario

Instructions and allocations (callgrind, as the perf harness counts
them, outside the allocator), wall time (median of at least five runs),
rows the engine read, rows in the delta, and memory held while standing
(for the facts model, the number of node facts it keeps).

## Success

All of:

- **Correct**: after every commit of every scenario, the edits the
  model produces, applied to what the renderer held, give the tree a
  fresh render gives.
- **At least as fast and as lean as before on every scenario**, end to
  end: instructions, allocations, wall time and memory held each at or
  below the best existing implementation's, within the spread between
  runs.

## Failure

The maintainer's words: "view as a channel MUST be at least as fast and
efficient as what we were doing before, if it requires more work like
taking facts and then translating them into tree or what not would make
things slower and worse".

So any of these ends the spike with that answer:

- slower, or holding more, than the best existing implementation on any
  scenario, beyond the spread between runs; the report says by how much
  and what causes it, and neither side is tuned alone to change it;
- a wrong tree after any commit;
- the view cannot be written on main at all (the report names what is
  missing; the measurements run with it borrowed for the spike only).

There is no middle.

## What the spike also reports

What the engine lacks for this model, each found by trying it:

- whether a deductive rule's conclusion can be placed in a named layer
  (`view:`), and read from it;
- whether a rule can derive a node's entity from data, and with what;
- whether a subscription can be scoped to one layer;
- whether maintenance stays incremental across the joins a node needs;
- how the order of siblings is carried.
