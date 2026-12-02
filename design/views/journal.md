# Journal: views

|  | Understanding | Activity |
|---|---|---|
| **Status** | The direction is decided: per-level changes from a nested fold, key-path edits, order by key, moves that keep nodes, generations. Tonk's rule is read by another session. | Designing: generations decided; the [plan](plan.md) written; nothing built. |
| **Agenda** | Whether one nested fold expresses repeats nested under repeats and reports per-level changes; whether `insertBefore` drops focus; where event bindings live. | Plan step 1 in the engine, step 3 in the notation. Step 1 goes to the engine worker; step 3 waits on the base branch. |

## 2026-11-30, Directing: record the maintainer's direction and set it against three alternatives

**Asked.** None asked of the maintainer here. His decisions came
relayed by the coordinating session, and they are recorded as opinions
he owns.

**Learned.** The notation's current repeat picks one row by row order
(`view/tree.rs`, `shown`). The nested fold answers a one-tag change
with the whole notebook record. Path IDs for a pinned select hold
dormant edges for every other root.

**Decided.** Not decided. The proposed approach rests on two open
hypotheses: a nested fold expresses nested repeats, and the record diff
costs acceptably per change. Tonk's repeat rule was relayed, not read.

**Backtracked.** From Designing (path IDs, `c2a744b`) to Directing:
what the engine emits is being reconsidered.

## 2026-11-30, Designing: the maintainer's answers, the generation design and the plan

**Asked.** The relayed answers to the open questions: moves, per-level
changes, order, two-commit moves, generations.

**Learned.** Tonk's rule, as the tonk session read it, agrees with
examples (a) and (b). It adds two cases: holes in disjoint subtrees
repeat apart, and a many field with one value renders once. A
subscription observes its `Stamp`, whose overlay and memory sequences
restart with the process. A subscription keeps one answer, so the delta
from an old generation is not cheaply answerable. The hypothesis that
the mount layer's record diff costs too much is moot: per-level changes
are decided.

**Decided.** Everything in the top story's approach, on the
maintainer's opinions as relayed. The generation design proposes epoch
and counter, with full state as the first version's only recovery,
pending his confirmation.

**Backtracked.** None. The phase moved forward, from Directing to
Designing.

## 2026-11-30, Designing: generations decided

**Decided.** The generation is a counter from 0 per subscription,
incremented per broadcast, and recovery is resubscribing to the state
the subscription holds, in the maintainer's words. The coordinating
session added an epoch beside the counter, recorded as its addition and
not his. The applier owns focus and selection across a move ("Specifically
selection and is something I'd like to retain"). Plan step 7's test
stands.

## 2026-11-30, Designing: corrections on generations, cardinality and depth

**Decided.** These are the maintainer's corrections, relayed:
- A subscription is identified by the hash of its query. The epoch is
  struck.
- A reopened consumer gets the snapshot with the current generation.
- "We should always know cardinality."
- One fold takes any depth, and the lowering makes the levels.

**Learned.** A view reads cardinality from the lowered premise. A
concept or command line must write it. A line read directly in a query
may leave it out, and is read as many. No place leaves it unknown, so
the default stays, pinned by a test, and nothing is refused. Step 3's
tests are written as authors write: lines with `cardinality:`, and no
wrapper.

## 2026-11-30, Designing: snapshots at any time, dialog-html, laziness by state

**Decided.** The maintainer's words, relayed:
- A snapshot may come at any point, may reset the generation, and
  carries a lineage value. "Resubscribe" is struck as the recovery.
- An unwritten cardinality is many, and a pick of one value is the
  signal that a field is one. Step 3 already does not repeat a pick;
  no test pins `max` yet.
- HTML rendering moves to a new crate, `dialog-html`. The edits stay in
  the notation, for appliers other than HTML.
- Laziness is a condition the author writes, over a `session:` fact
  that a visibility event's command writes. There is one upstream
  channel. The reference hole is dropped from the first design.

**Agenda.** The lineage value, from the engine worker. Boundary step S3
(the driver subscribes through a `Stack`). Where event bindings live.

## 2026-11-30, Designing: step 4 held for a view-as-facts spike

**Decided.** These are the maintainer's words, relayed:
- `(max ?t)` does not change cardinality; the view only knows the read
  yields one row.
- A `dialog-tui` crate is expected beside `dialog-html`, noted and not
  scheduled.

**Not decided.** A view as facts in a `view:` channel, set beside the
current approach in direction. Step 4 is held until the engine
worker's spike, `research/view-as-facts`, reports. Steps 3, 6a and 7
survive either way.

## 2026-12-02, Directing: tonk's constructs in notation views

**Asked.** The coordinator asked which tonk-display constructs a
hand-ported library view cannot say, with approaches for each and the
boundary between the two systems ([tonk-constructs](tonk-constructs.md)).
The tonk port worker supplied the census and templates.

**Learned.**
- Three constructs are one mechanism: another branch (17 views), a view
  named by data (9) and the renderer's states (7). Together they are a
  mount element.
- `html:` (11) and static facets (7) are not blocked.
- Optional fields (11) wait only on the notation declaring them; the
  view path already carries absence.
- `data-on-…` is Datastar's handler syntax. So the policy's refusal of
  it is right, and only words that start with `on` (`data-online`) are
  false positives.

**Decided.** Nothing; each section lists what is the maintainer's.

**Agenda.**
- The tonk worker's answers: `data-on…` names; typed properties without
  `html:`; booleans tested by presence.
- The maintainer's choices in each section.

## 2026-12-02, Proposing: event bindings (wire version 3)

**Asked.** The coordinator asked for a contract in which the page holds
no command and no row value, with alternatives, before the build
([event-bindings](event-bindings.md)).

**Learned.**
- Event paths are not checked at definition. `.view…` reaches `window`,
  so a shared view can post what a viewer's page holds.
- `.currentTarget.dataset.subject` in the notebook fixture only reads
  back a row value the view wrote.
- `.detail.notebook` lets a custom element choose the entity a command
  acts on. Binding ids cannot close that; the command's authority check
  must.

**Decided.** Nothing; the note lists what is the maintainer's.

**Agenda.** The tests in the note, once the coordinator has read it.

## 2026-12-02, Deciding: event bindings after tonk's mechanism

**Asked.** The maintainer: "View template should contain mapping from
event to fields of the concept it needs to build which it can then build
and dispatch. Check how tonk does it." The coordinator read tonk's
`event!:` declarations and asked for the note to be revised against
them.

**Learned.**
- The notation already checks a binding's completeness when the view
  is defined: a declared command, every field of it and no other.
- A template here is already the renderer's own. Tonk's argument that
  named declarations give platform differences one home is weaker for
  us.
- `.currentTarget.dataset.subject` in the draft notebook reads what the
  element set itself, not a row value. The refusal names both routes.

**Decided.** The closed set of reads (built, at the coordinator's
ruling). Everything else in the note is recommended, not decided.

**Agenda.** The maintainer's choices: inline or named mapping, the
syntax of event options, who builds the command.

## 2026-12-02, Decided: named events; queries told apart by a constant

**Asked.** The coordinator relayed three of the maintainer's answers.

**Decided (the maintainer's).**
- "I think reusable events concepts make sense to me": a named event
  declaration, designed in [event-bindings](event-bindings.md) §1.
- Optional fields: tonk "simply omits fields that were optional and
  missing". This is the notation worker's.
- A query has one body. Queries told apart by a head constant are
  different queries. B of [tonk-constructs](tonk-constructs.md) #5 is
  restated in those terms.

**Learned.**
- A reusable declaration cannot name a row's variables, which each view
  names. So the declaration maps the event's reads, and the binding
  maps the row's values.
- `display.rs` still stores display members as definitions of one
  query.

**Agenda.**
- The maintainer: whether a call that leaves a family's constant a
  variable is a call of the family.
- The event declaration's syntax.

## 2026-12-02, Decided: inline bindings; the event key's spelling open

**Asked.** The maintainer, in order, via the coordinator:
1. "I think reusable events concepts make sense to me."
2. Later, with the inline and two named forms side by side: "I think
   inline version reads better to me although I would not go with
   :on/edit :on/change and instead use whichever spelling hiccup uses. I
   don't like :post though, if anything I'd call it :assert."
3. His lean on the spelling: `:onclick`, with no reason for `:on-click`
   or `:on {:click …}`. Not final.

**Decided (his).** Inline bindings, with options under `:assert`. Named
declarations are not built.

**Learned.**
- A command is not kept. What witnesses a command ran is what a rule
  writes of it, so a "nothing written" test needs a rule and a positive
  control.
- Asserting a command re-checks values against its declaration as it is
  now. So a plan's snapshot of a command's types cannot write under a
  replaced type.
- A command missing a required field is refused with a message naming
  its entity, not the field.

**Agenda.** The spelling, once he picks; then the reader change and its
tests.
