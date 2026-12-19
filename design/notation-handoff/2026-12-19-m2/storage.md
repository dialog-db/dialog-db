# Milestone 2: storage for policy E

> **Withdrawn, 2026-12-19.** The maintainer answered: the top shown layer wins, and a read without `:in` reads `:memory` (R45). Nothing is elected by observation. See `decisions.md` and `criteria.md`; this file is kept as the record of what was considered.

The storage design for the recommendation in `policy.md` (E: observation,
then a write yields to what it hid, then last; every eligible candidate
observed). If the maintainer picks D, drop `hid` and reverse step 3;
everything else stands. Checked against `origin/feat/layered-todo-m1`
at `d9745ca`.

## What is written per edit, and where

A cardinality-one assertion through a stack writes, in the same mint of
the destination layer's tree, beside the claim and its same-layer
`Cause` (both unchanged):

**One observation record**, a fact in the destination layer:

| Part | Value |
|---|---|
| subject | an entity derived from `(entity, attribute, value)` of the claim, as `entity/from` derives one: one record a claim, so two claims a merge keeps live in one layer each keep their own |
| attribute | `dialog.observation/record`, cardinality one |
| value | bytes, below |

```text
record = format:u8 (=1)
         stamp:u64
         seen:  count:u16, Version × count   (sorted, deduplicated)
         hid:   count:u16, Version × count   (sorted, deduplicated, disjoint from seen)
```

A `Version` is `(origin, edition)` (`dialog-capability/src/history/version.rs`),
40 bytes, and names one revision on one layer's line, so it names a
candidate without its layer. The value of the claim is in the subject,
so the record need not repeat it.

- **stamp**: one more than the greatest stamp among every candidate of
  the cell the stack holds at commit, in every layer, hidden and
  session ones included; a candidate with no record counts as 0.
  Saturates at `u64::MAX`.
- **seen**: from the row's token when the write carries one (the
  candidates in scope when the row was drawn), else every candidate the
  commit reads; plus, by closure, every candidate live at commit that a
  seen candidate's record lists as seen.
- **hid**: the candidates live at commit in layers outside the token's
  scope, less those in seen. Empty for a write without a token.

The write also retracts the record of each claim its succession retracts
in the same layer, so a layer holds records only for its live claims.

**Nothing else changes**: no field is added to `Claim`, `Fact`,
`Cause`, a revision record or the primary's pointers. A write into a
layer whose cell has one candidate in every layer still writes a record
(its stamp is needed later), 1 + 8 + 2 + 2 + 40·k bytes plus the fact's
key; for the notebook's three layers about 135 bytes.

**The record is machinery.** It is under `dialog.`, written past the
commit gate as the stack writes a layer's pointer (`WriteScope`,
`dialog-corpus/src/tree.rs` line 1716). An application or a rule naming
it is refused at the check, at install and at the commit (R39); this
extends milestone 1.2's prefix list by one, which is that track's
mechanism, not a second one.

## The token, from row to write

The election (`:in (last ?layer)`, `policy.md` question 4) binds `?seen`
to an opaque bytes value: the scope (the layers the binding premise
produced, as `LayerId`s) and the versions of the candidates it ranged
over. It is a value of the row like any other; the host keeps it on its
side and puts it in the command it builds (`host.rs`, `fire`), so it
never reaches the browser. The rule passes it to the write
(`:seen ?seen`). At commit the stack decodes it, takes seen from it,
and computes hid, stamp and the closure from the commit's own reads.

A token that does not decode (a command sent by hand with garbage) is
refused at the commit with a specific variant, nothing written: its
author is there to act on it (design principle 1). It is not a peer's
data; that is the record, below.

## How election reads it

For one cell, over the eligible layers (every layer for a bare read,
those `?layer` ranges over for `:in (last ?layer)`):

1. The candidates, as today, each with its `Standing` (version, layer).
   **One candidate: done.** No record is read, so an uncontested cell,
   the common case, costs what it costs today.
2. Two or more: one point read of each candidate's record in its own
   layer (subject derived from the candidate's entity, attribute and
   value).
3. Step 1 of E: drop each candidate whose version is in another live
   candidate's seen. Step 2: drop each remaining one whose hid lists
   another remaining one. Step 3: greatest `(stamp, Standing, value)`.
   If step 2 empties the set, step 3 runs over step 1's; if step 1
   empties it (only a forged cycle can), over every candidate.

A candidate with no record (written before milestone 2, or by an older
replica) stands with stamp 0, seeing and hiding nothing: below every
milestone 2 write it did not see, and among records-less candidates
ordered as today.

**Subscriptions.** A record is written in the same mint as its claim,
so a subscription that already depends on the cell's claims sees both
in one change. The election's demand gains the record subjects of the
candidates it read; a record changes only with its claim, so this adds
no new invalidation, only rows to the demand cover.

## Cost

| | Today | Milestone 2 |
|---|---|---|
| Write, per cell | succession in the destination layer | the same, plus one point read of the cell in every other layer the stack holds (k − 1), one record read per live candidate (≤ k), one fact written |
| Read, uncontested cell | election over candidates | unchanged |
| Read, contested cell (c ≥ 2 eligible candidates) | election over candidates | plus c point reads and an O(c²) membership check over sets of at most k versions |
| Stored, per edit | the claim | plus about 13 + 40·k bytes |

k is the number of layers holding the cell, three in the notebook. The
write's extra reads are the ones milestone 1 already makes for a bare
read across layers. Before the pull request that turns the notebook to
it lands, the Perf gate's numbers decide whether the contested read
path needs a cache (a record is immutable per claim, so it caches by
the claim's version); any cost goes to the maintainer with before and
after numbers (`.claude/rules/perf-baselines.md`).

## What an older replica sees

**A milestone 1 replica** holding milestone 2 data:

- reads every claim as today and elects the notebook's title by
  `(max ?rank)`, so for a contested todo it may show another title than
  a milestone 2 replica. Mixed fleets disagree on display; they never
  fail.
- carries the records as facts it has no reader for. A layer merge
  integrates trees through `integrate` (`stack/durable.rs` `merge_two`,
  `branch/pull.rs`), not through the application write scope, so it does
  not refuse a `dialog.` fact; **to be pinned by a test in the first pull
  request**, since this note read the code and ran nothing.
- after milestone 1.2, refuses to write `dialog.observation/*` itself
  and, if 1.2 treats an unknown `dialog.` prefix from a peer as set
  aside, sets the records aside and reports them. That is harmless to
  its reads but noisy, so the prefix must be in 1.2's machinery list
  before 1.2 is released.

**A milestone 2 replica** holding milestone 1 data: candidates without
records stand at stamp 0 (above). Nothing is rewritten; the first edit
of a cell writes its first record. An older release can read what this
one writes (the claims are unchanged), and elects by its own rule.

Breaking for semver: the stored record and the change of election are
a storage and behaviour change, `feat!`, with a "Compatibility and
migration" bullet saying the above.

## How it syncs

The record is a fact of the destination layer's tree, written in the
same revision as its claim, so it travels with the layer and arrives
with its claim or not at all. A layer merge keeps it as it keeps any
fact. No record is written to the primary; the primary still carries
only the layer's pointer. Records of claims in a session layer stay in
the session store and are never synced, as session data is not.

A durable record may list a session candidate's version in `seen` or
`hid` (policy question 5). On another replica that version names
nothing live, so it is skipped: it neither supersedes nor yields. The
closure step (seen takes in what the observed session candidate itself
saw) is what lets that replica still order the durable write after the
durable titles the session candidate replaced.

## A peer's malformed observation

What a peer can write, and what this replica does (design principle 2;
each pinned by a test that plants the data as a peer does, both
providers):

| Peer's data | Treatment |
|---|---|
| A record that does not decode (unknown format byte, truncated, a count past the end, `seen` and `hid` overlapping, unsorted or duplicate versions) | Set aside: the candidate stands as if it had no record. Reported through `Stack::set_aside`, naming the layer, the subject and why. The cell and every other cell answer |
| A record with no claim of its subject in its layer | Inert: nothing reads it. Not reported |
| Versions naming no candidate this replica holds | Skipped, as any unresolved version is. Not malformed |
| A stamp of `u64::MAX`, or any stamp | Taken as written. A peer with write access to the layer can already win by observing, so a forged stamp grants nothing new; the next local stamp saturates and ties fall to `Standing` |
| Records forging a cycle of `seen` | Step 1 empties the set; election falls back to step 3 over every candidate. Deterministic, never loops: each step is one pass over at most k candidates |
| A record under the attribute, written by a peer's rule rather than its machinery | The same as any record: it is data. Where it came from cannot be told and need not be: the read side tolerates every value of it |

None of these can stop the replica from opening, committing or syncing,
or change what an unrelated cell elects. A record is read only for a
contested cell, and only that cell's election uses it.

## Not decided here

- Whether a page behind the stream keeps being refused once the token
  makes criterion 5 independent of it (`policy.md`).
- A layer of another repository (NI L0, 2026-12-11 proposal): the
  record and stamp do not depend on a shared primary, so they carry
  over; the pointer and its disclosure are that proposal's.
