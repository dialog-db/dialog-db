### Proposed repair for #1577

The reported failures point to adjacent paths of different lengths after a delete. A subsequent edit can still read the entries, yet it cannot join the two sides. I propose to repair the shape when the edit first encounters that difference. Keep every readable entry and every pending write. Report the damaged part even if the repair succeeds.

### Can a replica encounter this?

A peer can supply a tree with small nodes. The root supplies its own sizes. [TransientTree::load](https://github.com/dialog-db/dialog-db/blob/1abcad2be7f86f35b99042677efa9f9fcbc5d8a1/rust/dialog-search-tree/src/tree/transient.rs#L319-L345) adopts the stored manifest unless the caller supplied a conflicting one. A replica using defaults for new trees can therefore edit a small-node tree. I have not yet demonstrated a full repository pull of a damaged fixture. At default sizes #1454 reports no reproduction through three million entries. That leaves larger trees open. Check the tree itself.

### How the edit works

1. Check the nodes the edit already opened, before it removes children or takes buffered writes. For a forced index run, look for a leaf among the index pieces. For a join, compare the facing paths down to their leaves. A link records a separator, a hash and a size estimate. It cannot tell us a child's height by itself.
2. If one leaf sits one level too high, put a temporary single-child index around it. Keep its left edge and start with an empty buffer. The existing `raise` helper does this for joins. Regroup the affected run under the original manifest. Preserve links outside it. Keep the order of buffered writes, with the parent's newer operation taking precedence over one lifted from below. Apply the caller's edit once. Publish only the finished root.
3. Record the old root, affected node, key interval, mismatch and outcome in the commit report. Make the finding queryable on the replica. Retain the old root as evidence. A repair sets aside the bad arrangement of links. It cannot recover a value already absent from the stored data.
4. If the shape is ambiguous, keep the original subtree reachable. Do not guess a winner between conflicting entries, treat a missing block as damage, or silently omit the range. Report that case separately. The first step after approval is to check whether every failing fixture fits the proposed repair. If a fixture differs, I will bring its shape back here before widening the repair.

### Why this approach?

Moving buffered writes alone leaves the paths at different heights. Rebuilding from a scan can drop a value the scan missed or resurrect one a lookup no longer sees. It can also fetch an entire subtree. Skipping a range loses unrelated facts. Aligning the open paths needs no extra fetch by design, but we must measure that on a cold replica.

### Acceptance

Import the old blocks through the peer path on volatile and filesystem storage. Reproduce each original error before the change. Check unrelated reads and the affected keys by lookup and scan. Write a newer value and retract it. Repeat direct and buffered commits, reopen, sync to a second replica and check the report. Compare with the known edit history and check the repaired shape after canonicalization. Include a missing-block control and an undamaged tree. Count cold trips before and after for the failing edit, a healthy edit, one fact, one rule, one layer and several. Stop on any increase.

I checked the open pull requests, related branches including `fix/damaged-tree-notes`, #1532 and #1351. I found no decision about this repair. I read the code and prior results only. I have not changed the tree or run a recovery experiment.

May I test this local repair first, report the damage and keep every range?

