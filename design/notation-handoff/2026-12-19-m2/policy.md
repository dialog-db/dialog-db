# Milestone 2: the conflict policy and what an edit observes

> **Withdrawn, 2026-12-19.** The maintainer answered: the top shown layer wins, and a read without `:in` reads `:memory` (R45). Nothing is elected by observation. See `decisions.md` and `criteria.md`; this file is kept as the record of what was considered.

Track: milestone 2 design (`2026-12-19-tracks/m2-design.md`). Written
2026-12-19 against `origin/feat/layered-todo-m1` at `d9745ca` and
`design/notation-requirements.md` on `docs/notation-requirements` at
`9fcc0b3`. Nothing here is decided until the maintainer's answer is
recorded in `decisions.md`; a recommendation is not a decision.

## What is true today

**How a title is elected.** The notebook elects it, not the engine:
`:todo/visible-title` takes, per todo, the candidate of the highest
ranked visible layer, `(max ?rank)` (A3;
`rust/dialog-notation/tests/fixtures/layered-todo.clj`, lines 321-327).
The engine's own bare read of an unstarred claim across layers elects
by `Standing` (`rust/dialog-corpus/src/model/update.rs`, line 179): the
edition and hash of the revision that wrote the claim, then the
succession rank, then `Value::tiebreak`. The layer is "no part of the
order". Each durable layer is its own tree with its own editions, so
editions of two layers are not comparable: a title written at edition 40
of Review beats one at edition 2 of Base whoever wrote last (NI L14,
"Unequal durable histories"; NI §3 election table, "Open, for the
maintainer with L14").

**How an edit is written.** The page's rename control sends
`(:todo/rename! {:item ?todo :title .target.value})`. The host builds the
command from the row's values it holds and refuses an event from a page
that has not applied every op of the stream (`HostError::Behind`,
`examples/layered_todo/host.rs` line 589). The rule
`(assert (?todo :todo/title ?title :in ?layer) …)` writes into the edit
destination. The commit's succession (`branch/transaction/succession.rs`)
gives the new claim a `Cause` naming the claim it replaces **in that
layer's tree only** (`dialog-corpus/src/history/cause.rs`).

**What an edit knows about what the person saw:** nothing. No command
field, no rule premise and nothing stored says which layers were shown,
which candidates were on the page, or which title was drawn. The one
guard is coarse: a page behind the stream is refused outright.

So milestone 2 needs three things that do not exist: a standing that
compares candidates across layers, a record of what an edit observed,
and a way for what the page showed to reach the write.

## The scenario every option is run through

Fresh notebook under the option being tested. Stamps are a per-cell
counter (`storage.md`): one more than the highest stamp the writer's
replica holds for the cell, in any layer.

| Step | Write | Shown when written | Observed | Held but hidden | Stamp |
|---|---|---|---|---|---|
| a | Base "Milk" | Base | – | – | 1 |
| b | Draft "Oat milk" | Base, Draft | Milk | – | 2 |
| c | Review "Tea" | all three | Milk, Oat milk | – | 3 |
| 1 | Base "Coffee" | all three | Milk, Oat milk, Tea | – | 4 |
| 2 | Review "Juice" | Draft, Review | Oat milk, Tea | Coffee | 5 |

After step 2, with all three shown, the live candidates are Coffee
(Base), Oat milk (Draft) and Juice (Review); Milk and Tea were replaced
in their own layers. Oat milk is observed by both others. **Coffee and
Juice are both maximal: neither author saw the other's value.** Every
option agrees up to here; they differ only in how two maximal
candidates are ordered. Criterion 2 requires Coffee.

Criterion 4's edit: step 3, an edit X made with all three shown.
Criterion 5's case: replica R2, synced to step 1, writes Review "Matcha"
(stamp 5 on R2) while R1 writes Juice; and R1's page, drawn before
Matcha arrived, fires its rename after it arrived.

## The options

Every option below is a function of stored data alone (the candidates,
their records, their stamps), so two replicas that receive the writes
in opposite orders end with the same winner once both hold everything.
What differs between them in transit is which value shows meanwhile;
that is said per option. An option that used arrival order, or what
the reading replica holds rather than what the writer recorded, would
not converge; none of these do.

### A. Last by a common stamp

The maximal candidate with the highest stamp wins; ties by version and
value. This is R28's "last", given a clock that spans layers.

| Criterion | Result |
|---|---|
| 1 | met: Coffee observed Tea |
| 2 | **fails**: Juice (5) beats Coffee (4) |
| 3 | converges; R2 shows Juice before Coffee arrives, then still Juice |
| 4 | met, by stamp: X is latest |
| 5 | met only if observation is taken from the page (below); the stamp itself never counts anything as observed |

### B. Observation, then layer rank

Maximal by observation; among them, milestone 1's highest visible layer.

| Criterion | Result |
|---|---|
| 1 | met |
| 2 | **fails**: Review is above Base, so Juice |
| 3 | converges: ranks are synced data |
| 4 | met |
| 5 | as A |

It also keeps rank in the election, which the milestone removes
("upper-layer rank ceases to determine title precedence", NI).

### C. Observation, then the regular tie-break

Maximal by observation; among them, the existing `Standing` and value
order.

| Criterion | Result |
|---|---|
| 1 | met |
| 2 | **fails for half the value pairs**: Coffee wins only when its version or value happens to order above Juice's (NI already says this) |
| 3 | converges |
| 4 | met |
| 5 | as A |

### D. Observation, then the earlier stands

Maximal by observation; among them, the **lowest** stamp, then version
and value. A value stays until a write that observed it replaces it.

| Criterion | Result |
|---|---|
| 1 | met |
| 2 | met: Coffee (4) before Juice (5) |
| 3 | converges. R2 receiving Juice first shows Juice, then Coffee once Base arrives |
| 4 | met **only if an edit observes every eligible candidate**. If it observes the winner drawn only, X observes Coffee and not Juice, Juice (5) is earlier than X, and Juice wins: fails |
| 5 | met: Matcha and Juice are both maximal, the earlier stands, ties by version |

The cost is in true concurrency. A replica offline for a week writes
"Coffee" at stamp 4. Meanwhile another person makes twenty edits, each
observing the one before, ending at stamp 24, none of them seeing
Coffee. When the offline replica syncs, Coffee replaces all twenty: the
oldest unobserved write always wins. Dialog is built to sync replicas
that were apart, so this is the common case, not an edge.

### E. Observation; a write yields to what it hid; then last (recommended)

Three steps, each over what the one before leaves:

1. **Maximal by observation.** Drop every candidate another live
   candidate observed.
2. **A write yields to what it held and hid.** Drop a maximal candidate
   whose record lists another maximal candidate as held but hidden when
   it was written.
3. **Then last.** The highest stamp, then version, then value. If step 2
   dropped every candidate (a cycle, below), step 3 runs over step 1's
   set.

| Criterion | Result |
|---|---|
| 1 | met: Coffee observed Tea |
| 2 | met, by what the person did: Juice was written with Base hidden while the replica held Coffee, so Juice yields to Coffee |
| 3 | converges. R2 receiving Juice first shows Juice, then Coffee once Base arrives, since Juice's record already names Coffee as hidden |
| 4 | met by observation, whichever answer the observation question gets: X observed both, or X observed Coffee and is later than Juice, which it did not hide |
| 5 | met: Matcha is neither observed nor hidden by Juice (R1 never held it when the page was drawn), so step 3 orders them, by stamp then version, alike on both replicas |

The offline case of D: the twenty edits never held Coffee, so nothing
yields, and the last of them wins, as it would under R28's "last".

It reads the milestone's own sentence literally: "the title shown is
the one written last by a person who could see the others". A write
competes as "last" only against what its author could see or did not
yet have; against what they had and chose to hide, it stands aside.
Hiding a layer scopes your edits to what is shown.

**Its weak point: step 2 is not an order.** Three layers X, Y, Z. C is
in X. A is written into Y with X hidden (A yields to C). B is written
into Z with X shown and Y hidden: B observes C and yields to A. With all
three shown: B beats C, C beats A, A beats B. Step 2 drops all three
and step 3 picks the latest, B. That is deterministic, so replicas
agree, but no one rule explains it to the person. It needs three
layers and two different hide sets in sequence. A cycle can also be
forged by a peer; the same fallback covers it (`storage.md`).

### F. Expose the conflict

Not a policy on its own: it still needs a default winner from A to E.
It adds a read of the rivals, the maximal candidates the winner did not
observe, so the page can mark "Juice in Review was written without
seeing this". Under E this is a count or a starred read beside the
title (open decision 5's star would serve). It costs no stored data
beyond E's, since the rivals are step 1's set. I recommend it as a
later pull request, not as a milestone 2 criterion; it answers NI's
"or whether exposing the conflict meets the product requirement": it
does not by itself, since criterion 2 still needs a winner.

### Summary

| | 1 | 2 | 3 | 4 | 5 | True concurrency | Stored per edit |
|---|---|---|---|---|---|---|---|
| A last | yes | **no** | yes | yes | yes | last wins | stamp |
| B rank | yes | **no** | yes | yes | yes | top layer | record |
| C tie-break | yes | **half** | yes | yes | yes | arbitrary | record |
| D earlier stands | yes | yes | yes | only with every candidate | yes | **oldest wins** | record, stamp |
| E yields to the hidden, then last | yes | yes | yes | yes | yes | last wins | record with hidden set, stamp |

## What "observed" means

An edit is made from something the person saw: a row of a view, drawn
from the store at some moment, over some layers. What it observed is
fixed **when the row was drawn**, never when the edit commits:

- **Scope**: the layers the election ranged over for that row, the
  visible ones, whether or not each held a value.
- **Seen**: the candidates in those layers when the row was drawn, each
  by the version of the revision that wrote it (its `Standing`), which
  names one revision on one layer's line.
- **Hid**: the candidates of the cell in the stack's other layers at
  commit, which the person had hidden. These are taken at commit, not
  at drawing; a value that reached a hidden layer after drawing is one
  the person also chose not to see.

The row's election already has scope and seen (they are its input), so
it carries them as one opaque value beside the title. The host keeps a
row's values on its side and builds the command from them (as it does
today), so the token never goes to the browser and cannot be forged by
the page. The rename rule passes it to the write.

**Why a stale page or a concurrent remote edit is never counted as
seen.** Seen is the set the row was drawn from, so anything that
arrived after drawing is absent from it, whether it arrived by sync or
was written in another tab. A concurrent edit in a visible layer is
then neither seen nor hidden: step 3 orders it by stamp. A page behind
the stream is still refused by the host (`HostError::Behind`), which
also keeps a toggle built from row state honest; with the token, that
refusal is no longer what criterion 5 rests on, and whether to lift it
is a later question.

**Writes not made from a row** (a Rust write, an inductive rule firing
on what a commit touched) observe what their commit reads: every
candidate in every layer the stack holds, seen, nothing hidden. That is
what such a writer read.

**Closure, so a record stays small.** A record lists only candidates
live when it was written, at most one per layer for an uncontested
cell. When a hidden candidate was already observed by something the
edit saw, it is recorded as seen, not hidden (seen wins over hid). So
election never walks history: a record already says everything the
write superseded among what was live.

## Every eligible candidate, or only the winner drawn

**Every eligible candidate (recommended).** The person edited the
composed field, and the composed field is the election over every
visible candidate; the write replaces that field. Under D it is the
only answer that meets criterion 4. Under E both answers meet criterion
4, but differently: with every candidate, X wins because it observed
Juice; with the winner only, X wins because it is later than Juice,
which a concurrent edit later still than X would undo. It costs nothing
extra to know: the election has the candidates in hand.

**Only the winner drawn.** The honest reading of "saw": the person read
"Coffee", not "Juice". It leaves losers maximal after every edit, so a
cell stays contested until someone edits it in a view where the loser
happens to win. It records one version instead of k.

Under every-candidate, a loser the page never printed is counted as
seen. It is still never a concurrent or stale one: it was in the store
and in scope when the row was drawn, and the person's edit replaced
the field it lost in.

## "Don't we already have a tie-break for concurrent edits?"

The maintainer asked this on 2026-12-19 (requirements, open decision
12). The short answer: the tie-break we have is enough for what it is
for, and that isn't criterion 2.

- **What it does.** It orders two writes that are concurrent *in one
  layer's tree*, by edition and then by hash (`Standing`,
  `Value::tiebreak`). Every replica picks the same one, so it gives
  convergence (R26). Option C uses it, and so does step 3 of E.
- **Why criterion 2 needs more.** Coffee and Juice are not a
  concurrent pair inside one tree. They sit in two layers whose
  editions are unrelated, and the hash order between them is arbitrary,
  so the tie-break picks Coffee for some pairs of values and Juice for
  others. NI says the same: ordinary tie-breaking "cannot promise that
  'Coffee' wins for every pair of values". If R28's last-then-tie-break
  is meant to be the whole policy, then criterion 2 has to go, and it
  should be removed deliberately, not quietly fail.
- **What has to be added for criterion 2.** Two things. Each write
  records what it observed and what it hid, and there is a stamp
  across layers, so that "last" compares something meaningful between
  layers. Everything else is the existing tie-break.

So the real choice is between keeping criterion 2, which needs E or D,
and dropping it, which leaves R28 with a cross-layer stamp and no
observation records. Either is coherent. What isn't coherent is
keeping criterion 2 while assuming the existing tie-break covers it.

## Recommendation

1. Policy **E**: observation, then a write yields to what it held and
   hid, then last by a per-cell stamp.
2. **Every eligible candidate** in scope when the row was drawn is
   observed.
3. What is observed is fixed when the row is drawn and carried from the
   row to the write by the host, so stale and concurrent values are
   never seen.
4. Exposure of rivals (F) as a later pull request, not a criterion.

## Questions for the maintainer, in order

Each is put on its own; answers go to `decisions.md`, quoted and dated.

1. **The conflict policy (open decision 12).** E, D, or another?
   Recommended: E. Cost: each record also lists what its writer hid,
   and three layers hidden in a rotating pattern can tie in a cycle
   that falls back to last.
2. **What an edit observes.** Every eligible candidate in scope when the
   row was drawn, or only the winner drawn? Recommended: every eligible
   candidate. Cost: k versions a record instead of one.
3. **Whether this is the engine's "last" across layers.** R28 says an
   unstarred claim read bare elects across layers "by last, then the
   tie-break". Should E be that "last" for every unstarred claim, so
   the bare read and the notebook agree and NI's open point on two
   replicas writing two layers closes? Recommended: yes. Cost: any
   embedder relying on today's layer-edition order sees a different
   winner where editions disagree with stamps; it is a breaking
   change, with a CHANGELOG entry.
4. **The notation's spelling.** Proposed: a read elects across the
   layers a premise binds, `(?todo :todo/title ?title :in (last ?layer))`,
   the counterpart of the refused `:in (max ?layer)`, and gives the
   observation as a field, `:seen ?seen`; a write takes it,
   `(assert (?todo :todo/title ?title :in ?layer :seen ?seen) …)`.
   Recommended: these, or the maintainer's.
5. **Session layers.** A title can be written into `session:` (the claim
   names no layer). Recommended: session candidates take part like
   durable ones; a durable record names a session candidate only by its
   version, and a durable write that observed a session candidate also
   records what that candidate observed, so a replica without the
   session orders it from durable evidence alone (NI L14, "Session
   boundary"). Cost: a revision version of a session write, never its
   name or value, appears in synced data.
