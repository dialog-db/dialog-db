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

**Proposed:** epoch and counter for the first version. Each batch
carries `from: (epoch, n)` and `to: (epoch, n+1)`. A first poll, or a
reseed after a failed batch, is a full state with `from: none`. A
receiver whose held generation differs from `from` discards its tree
and asks for the full state. This replaces `Reset` from `c2a744b`.

"Delta from the generation I hold" is not cheaply answerable: the
subscription retains one answer. It is a later step if wanted. One way
would be to keep the stamp beside each generation and re-evaluate at
the old stamp, which works only while the ring reaches back. Full state
is the first version's only recovery.
