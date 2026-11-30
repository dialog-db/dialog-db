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

**Decided (2026-11-30).** The maintainer's words: "when subscription
is created we start with generation 0 and with every broadcast we
increment it. If consumer misses a broadcast they know they're out of
date and can request a state or basically resubscribe ... we already
hold state for subscription so we can send it to new subscribers".

- The generation is a counter from 0 per subscription, incremented by
  each broadcast. Each batch carries `from: n` and `to: n+1`.
- A receiver whose held generation is not `from` resubscribes. The
  subscription sends the full state it already holds, at its current
  generation. A failed batch reseeds the same way. This replaces
  `Reset` from `c2a744b`.
- **Corrected by the maintainer, 2026-11-30:** "I imagined new
  consumer when subscribing gets full snapshot ... and along with it a
  generation number ... re-opening subscription would get generation 7
  and not 0 hence next broadcast of 8 would land just fine.
  Subscription should be identified by hash of the query you subscribe
  to not a some random ID."
  - The epoch is struck.
  - A subscription is identified by the hash of its query.
  - The snapshot a new or reopened consumer receives carries the
    current generation, so the next broadcast follows on from it.
- A delta from an older generation is not offered. The subscription
  retains one answer, and resubscribing is the recovery.
