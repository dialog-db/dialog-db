# A subscribed view answers its first tree and then its changes, from the engine's own maintenance

**Phase: Directing.** The direction below is proposed, not decided.

## Description

#909 added tree-edit subscriptions. A review of it found these
problems:
- One entity under two parents makes every poll fail.
- HTML node identity comes from counters and a pairing heuristic.
- A failed batch blocks the subscription.

`feat/tree-edits-by-path` (`c2a744b`) responded by naming nodes by their
path from the root and hinting moves. The maintainer then paused that
direction (2026-11-30) to reconsider what a view emits.

The maintainer has stated what he wants (see [claims](views/claims.md)):
a view subscription answers a rendered tree first, then updates as the
state changes. Those updates should come from the engine's incremental
view maintenance, not from a second engine. The output should be data,
so that renderers other than the DOM can use it, a TUI eventually.
Repeated parts are decided the way tonk decides them. Their order is a
function of the data. A keyed child that changes place keeps its node,
also across parents.

Today the notation renders `[:li ?title [:span ?name]]` with two authors
as one `li` holding one `span`, and which author it shows depends on row
order ([claims](views/claims.md)). The maintainer says this is wrong.

## Problem

An application cannot keep a rendered view of its data current without
re-rendering it or maintaining a second copy of it. The engine already
maintains the query's answer incrementally. But there is no
representation of a view's answer between the engine and a renderer
that has all four of these properties:
- the repeated parts are decided by the data's cardinality;
- the order of repeated parts is a function of the data;
- the identities let a renderer keep a node that moved;
- it is independent of any one rendering target.

## Approach

Proposed in [direction](views/direction.md), with the worked examples in
[examples](views/examples.md):
- The engine keeps a nested fold per subject.
- A renderer-neutral mount layer turns record changes into edits
  addressed by key path.
- One applier per target applies them.

Not decided.
