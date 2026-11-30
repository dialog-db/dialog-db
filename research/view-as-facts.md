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

The same scenarios, on the same data, as:

- **main's nested fold**: `Branch::subscribe_nested_fold` over the
  three-level fold of `it_reports_a_repeat_nested_under_a_repeat`
  (authors per card per notebook), and the two-level one of the
  512-card case, on #916's head;
- where it can be reproduced, #909's tree projection (0.83 ms median for
  the 512-card case on its branch).

The baseline is #916's head, since the nested fold is not on main.

## Scenarios

1. The three-level one: notebooks home and work; card one in home (Ann,
   Bob), card shared in home and work (Ann), card three in work (no
   author); then, one commit each, Bob added to three, Ann renamed
   Anne, one moved from home to work, Bob taken from one, shared taken
   out of home.
2. The 512-card one: one notebook, 512 cards with a tag each, then one
   tag added to one card.

## Success

All of:

- **Correct**: after every commit of both scenarios, the facts the
  subscription holds equal a fresh evaluation of the same rules.
- **A delta in the size of the change**, counted in rows the
  subscription reports:
  - one tag on one of 512 cards: at most 2 rows;
  - Ann renamed: at most 2 rows for each of her 3 rendered bylines;
  - one moved between notebooks: the moved node's rows and its
    children's only, none of any other card's.
- **Incremental**: no commit evaluates the view's query again whole (the
  subscription's recomputes do not grow per commit).
- **Cost**: the 512-card poll costs at most the nested fold's, in
  instructions outside the allocator and in allocations, measured in
  the same sitting, three runs each.

## Failure

Any of:

- a wrong answer after any commit;
- a delta that grows with the size of the subject: 512 rows or more for
  one tag;
- a whole evaluation per commit;
- the view cannot be written on main at all. Then the report names what
  is missing, and the measurements run with the missing piece borrowed
  for the spike only.

## The middle

Correct, with small deltas, but a poll that costs more than the nested
fold's: the maintainer weighs the cost against a renderer with no
per-level machinery.

## What the spike also reports

What the engine lacks for this model, each found by trying it:

- whether a deductive rule's conclusion can be placed in a named layer
  (`view:`), and read from it;
- whether a rule can derive a node's entity from data, and with what;
- whether a subscription can be scoped to one layer;
- whether maintenance stays incremental across the joins a node needs;
- how the order of siblings is carried.
