# A view as facts

**Status: Shelved.**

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

4. The operations of the js-framework-benchmark, on a flat list of rows,
   each row an entity with an id and a label held as facts:
   - create 1,000 rows;
   - replace all 1,000;
   - update the label of every 10th row;
   - select one row (that row's state changes, and the previously
     selected one's too);
   - swap two rows;
   - remove one row;
   - append 1,000 rows to 1,000;
   - clear.

Both models are compared as ordered streams: the maintainer, "bloom
does not guarantee an order, we on the other hand could imply that
messages arrive in order if that helps us optimize". Neither needs
per-node versions or a merge that ignores order, and the facts model is
not credited for tolerating reordering. A generation counter is only
loss detection.

## Reported per scenario

Instructions and allocations (callgrind, as the perf harness counts
them, outside the allocator), wall time (median of at least five runs),
rows the engine read, rows in the delta, and memory held while standing
(for the facts model, the number of node facts it keeps).

For the benchmark operations, the engine's cost from a commit to the
edit list in microseconds (the median of many runs), with instructions
and allocations, split three ways: the commit itself, the
subscription's poll, and turning the delta into edits. For each part:
whether it is O(change), O(view) or O(data). A single label update that
costs time in proportion to the 1,000 rows is what to find, with the
callgrind top functions for that update and what in the engine causes
it (the query evaluated again, rules assembled per poll, an allocation
per row, the demand cover).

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

"At least as fast as before" is the floor, not the goal: the maintainer,
"we need this to be competing on performance with solidjs and svelte
and stuff, so it should be blazing fast not just acceptable".
Fine-grained frameworks do a single-row update in a handful of
microseconds of their own work. The report names the gap to that
honestly, and its causes. The spike tunes nothing; its output is the
measured gap and where it comes from.

## What the spike also reports

What the engine lacks for this model, each found by trying it:

- whether a deductive rule's conclusion can be placed in a named layer
  (`view:`), and read from it;
- whether a rule can derive a node's entity from data, and with what;
- whether a subscription can be scoped to one layer;
- whether maintenance stays incremental across the joins a node needs;
- how the order of siblings is carried.

## Report

**Shelved: the facts model is slower than the best existing
implementation on every scenario, so the spike ends with that answer,
as the bars say.** It is correct, and its deltas are the size of the
change, but the work to find them is the size of the data.

### What was built

- Three deductive rules derive the view's node facts: a card node
  (`entity/derive(card, notebook)`, with its parent, its card and its
  title), a card's tags (one row each, on the card node), and a byline
  node (`entity/derive(card node, author)`, with its parent, its author
  and the author's name, a fact of another entity).
- The renderer reads them with three ordinary subscriptions and turns
  their deltas into tree edits.
- The same scenarios run as a standing nested fold (#916, at
  `4fab7e5ce`, with a premise query standing for the three-level view's
  innermost level), whose record deltas the renderer diffs into the
  same edits.
- Both harnesses print the same edit list for every step of every
  scenario. That was checked by diffing their outputs.

Main cannot write the model: a rendered node needs an entity derived
from data, and main has no formula that makes one. `entity/derive` was
borrowed from `feat/notation-poc` for the spike.

### End to end, wall time

Microseconds, median of 7 runs per round, three rounds interleaved
(facts, nested fold, #909), release, one container. The range is over
the three rounds.

| scenario | facts | nested fold (#916) | #909 projection (poll only) |
|---|---|---|---|
| one tag in 512 cards: commit | 664–726 | 478–547 | |
| one tag in 512 cards: poll | 4,504–4,755 | 1,921–2,036 | 432–532 |
| one tag in 512 cards: edits | 5 | 1,875–2,174 | (in its poll) |
| **one tag, end to end** | **~5,300** | **~4,500** | **~950** with a commit like the others' |
| first render of 512 cards: poll | 40,518–44,745 | 10,794–11,697 | |
| first render: edits | 1,448–1,801 | 1,124–1,146 | |
| **first render, end to end** | **~42,700** | **~12,200** | |
| three-level view, five commits: commits | ~3,200 | ~2,400 | |
| three-level view: polls | ~17,300 | ~4,900 | |
| three-level view: edits | ~60 | ~100 | |
| **three-level view, end to end** | **~20,500** | **~7,400** | |

The #909 row is its own test's median poll over 16 single-tag changes
(three runs: 532, 432 and 435 µs), reproduced from
`origin/feat/tree-edit-subscriptions` in the same sitting. Its poll
emits the edits. Its commit was not measured apart, so its end-to-end
figure assumes a commit like the others' (about 0.5 ms).

```mermaid
xychart-beta
  title "One tag in 512 cards, end to end, us (median)"
  x-axis ["facts", "nested fold", "909 projection"]
  y-axis "us" 0 --> 6000
  bar [5300, 4500, 950]
```

```mermaid
xychart-beta
  title "First render of 512 cards, us (median)"
  x-axis ["facts", "nested fold"]
  y-axis "us" 0 --> 45000
  bar [42700, 12200]
```

### End to end, instructions and allocations

One run each under callgrind, only the named phase counted. For the
three-level view, the five commits summed.

| scenario | phase | facts: instructions | facts: allocations | nested fold: instructions | nested fold: allocations |
|---|---|---|---|---|---|
| one tag | commit | 1,362,881 | 1,077 | 1,276,314 | 988 |
| one tag | poll | 34,339,934 | 28,567 | 17,510,733 | 17,986 |
| one tag | edits | 3,783 | 7 | 25,996,079 | 18,620 |
| first render | poll | 263,178,065 | 259,288 | 90,375,259 | 128,135 |
| first render | edits | 8,352,099 | 10,251 | 15,256,700 | 17,499 |
| three-level | commits | 8,976,977 | | 6,453,082 | |
| three-level | polls | 94,219,586 | | 24,525,721 | |
| three-level | edits | 127,271 | | 636,875 | |

On one tag the facts model retires fewer instructions in all (35.7M
against 44.8M) and makes fewer allocations, but takes more time: its
poll is 4.5 ms against the nested fold's 2.0 ms poll plus 2.0 ms of
edits. Instructions do not decide this; wall time does.

### Rows

- **In the delta.** Facts: one tag 1 row; the rename 3 + 3; the move
  1 + 1 card nodes and 2 + 2 bylines. Nested fold: one notebook record
  retracted and one asserted per notebook a commit reaches (the
  512-card record on one tag).
- **Held while standing.** Facts: 1,025 node facts for the 512-card
  notebook (512 card nodes, 513 tags) and the renderer's map of 512
  node paths. Nested fold: one notebook record of 512 cards at its
  outer level, and each inner level's rows.
- **Read by the engine.** Not counted apart. The facts model's one-tag
  poll evaluates the tag rule over all 512 cards (below), which is the
  answer to "rows read" that matters.

### Where the time goes, and what is O(change)

- **Facts, poll: O(data).** 91% of the one-tag poll is
  `Subscription::maintain` calling `Subscription::evaluate` on the card
  tags' concept query. The rule body runs for every card:
  `entity/derive` is called 2,563 times (5 per card), 10.1M
  instructions, 7.5M of them base58 encoding the derived entity. The
  merge join of the rule's premises is 11.5M. A rule that concludes for
  an entity it derives cannot be restricted to the entity a commit
  touched, since its conclusion is about another entity. So it is
  evaluated again in full, and the subscription counts that as a
  maintenance, not a recompute. The recompute counter hides it.
- **Facts, edits: O(change).** 5 µs for one tag.
- **Facts, commit: O(change), and the same engine cost as the nested
  fold's** (about 0.5 to 0.7 ms per commit).
- **Nested fold, poll: O(view).** The card level folds one card again,
  but the outer level folds the 512-card notebook again and re-asserts
  its whole record.
- **Nested fold, edits: O(view).** Diffing the old and new 512-card
  record: 2.0 ms.
- **#909's projection: O(change)** on this case, 0.43 to 0.53 ms.

### The three-level view with a rule-derived innermost level

Asked: does the nested fold's failing three-level case pass if its
innermost level reads a rule-derived concept, as the byline node is,
instead of a premise query? From the facts runs, not from a run of that
variant:

- **The cross product.** It avoids it. A concept on a derived entity
  has one author and one name per node. The cross product came from a
  concept of several many-valued fields on the card itself.
- **The counter.** Its recomputes would not grow, so the test would
  pass as written.
- **The work.** It would not be incremental: the rule is evaluated over
  every card on each commit, as above. The test passes on a counter
  that does not measure the work.

### Against the bars

- **Correct:** yes. Both models give the same edits on every step.
- **At least as fast and as lean as before on every scenario:** no.
  Against the nested fold, the facts model is about 1.2 times slower
  end to end on one tag, 3.5 times on the first render and 2.8 times
  on the three-level view. Against #909's projection it is about 5
  times slower on one tag.
- **60 frames a second (16.7 ms):** the facts model's first render of
  512 cards takes 42.7 ms. The nested fold's takes 12.2 ms.

### Not done

- The js-framework-benchmark operations: not run, because a result of
  "slower" ends the spike.
- Whether a deduced attribute can be placed in and read from a `view:`
  layer: not tried.
- Sibling order: the rules carry no slot.

### A finding for the IVM audit: `recomputes` does not measure work

`Subscription::maintain` (rust/dialog-repository/src/repository/branch/subscription.rs)
evaluates a deductive rule that concludes for a derived entity in full
on every commit that touches what it reads, through
`Subscription::evaluate`, and counts that as a maintenance, not a
recompute. On one tag in 512 cards it is 91% of the poll (31.3M of 34.3M
instructions): the rule body runs for all 512 cards (`entity/derive`
called 2,563 times) to find the one row that changed. The subscription's
`recomputes()` stays where it was, so a test that asserts recomputes do
not grow passes while the work is the size of the data. Any claim of
incremental maintenance resting on `recomputes` alone needs the work
measured too.

### What would change the answer

Not tuning, and outside this spike: the facts model is only as fast as
the engine's maintenance of a rule that concludes for a derived entity.
Today that rule is evaluated whole. A delta plan that seeds the rule
with the changed facts (semi-naive evaluation) would make its poll
O(change). That is the IVM audit's subject (research/ivm-audit), not
this one's.
