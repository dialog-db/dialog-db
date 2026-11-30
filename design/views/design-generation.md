# Design: what a generation is

**Decision:** what each batch names, so that a receiver can tell it is
out of date. **For:** the maintainer's requirement (see
[claims](claims.md)) that a receiver can spot being out of date and ask
for the full state, or for the delta from the generation it holds.

A subscription observes a `Stamp`: the branch revision, the overlay
sequence, and each memory layer's sequence and each durable layer's
head. Overlay and memory sequences are in-process and restart with the
process.

| criterion \ approach | The stamp itself: the batch names the `Stamp` before and after | Epoch and counter: a random epoch per subscription, and a batch counter | Stamp plus epoch |
|---|---|---|---|
| a stale receiver notices | it compares the held stamp with the batch's `from` | it compares (epoch, counter) with the batch's `from` | it compares both |
| restart of the producer | 🔴 overlay and memory sequences restart from zero, so two different states can share a stamp | 🟢 a new epoch, which never matches | 🟢 the epoch differs |
| answering "the delta from the generation I hold" | names a state the engine can diff facts from (a tree diff between revisions, plus `Ephemeral::since` while the ring reaches back), but the subscription keeps only its latest answer, so the view delta still needs a re-evaluation at the old state | 🟡 names no state, only a position in this producer's stream | as the stamp, while the epoch matches |
| size on the wire | 🟡 a revision, plus a sequence and head per layer | two integers | the sum |
| covers a stack's memory layers | yes, they are in the stamp | yes, indirectly: every published batch advances the counter | yes |

**Decided (2026-11-30), as last corrected by the maintainer:**
"subscription could send a snapshot at any point and maybe even reset
the generation to 0 ... producer should be able to reset count or
compact by sending a snapshot ... Alternatively we send both revision
hash and generation number that way even consumers that missed
everything between resets would be able to spot they're out of date."

- A subscription is identified by the hash of its query.
- A batch carries `from: n` and `to: n+1`. A receiver whose held
  generation is not `from` knows it is out of date.
- A snapshot may arrive at any time. It replaces the receiver's whole
  state and its generation, which may be reset to 0. A producer uses a
  snapshot to recover from a failed batch, or to compact.
- Batches and snapshots also carry a lineage value derived from the
  data, so a receiver that missed everything between two resets still
  sees it is out of date. Which value that is (a revision hash, or
  something else) is the engine worker's proposal, still to come.
- Struck: the random epoch (the coordinating session's addition), and
  "a stale receiver resubscribes" as the recovery mechanism. A stale
  receiver waits for, or asks for, a snapshot.
- A delta from an older generation is not offered.
