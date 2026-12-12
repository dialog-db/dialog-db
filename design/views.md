# A subscribed view answers its first tree and then its changes, from the engine's own maintenance

> **The principle, 2026-12-01.** The maintainer: "views should be
> fucking rules or queries and saved as everything else, why are you
> trying to make everything non standard bypassing general
> architecture". A view is an ordinary rule or query. It is defined,
> stored, synced, identified, upgraded and evaluated the way every other
> rule or query is. Nothing about views gets its own mechanism where the
> general one can be made to do the job. Where the general mechanism
> cannot do it today, that is a gap in the general mechanism to name and
> close, not a licence for a view-only path. Every decision below is
> held to this; [audit](views/audit.md) lists where the code departs
> from it.

**Phase: Designing.** The direction is decided (2026-11-30); the
[plan](views/plan.md) is the implementation, still unbuilt.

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

> **2026-12-12.** The general form of this approach, for any structured
> result and not only markup, its change notation, its hard cases and
> its build stages, is
> [differential subscriptions](views/differential-subscriptions.md).

Decided by the maintainer on 2026-11-30, with
[direction](views/direction.md) for the alternatives and
[examples](views/examples.md) for the worked cases:

- **Engine.** A view is a template plus a nested fold. The fold
  reports each change at the level it happened: the parent key path,
  the row key, the holes that changed, and whether the row was asserted
  or retracted.
- **Mount layer.** A renderer-neutral mount layer in the notation holds
  the plan and the ordered keys per repetition. It turns those changes
  into edits addressed by key path.
- **Order.** Repeats are ordered by key; unkeyed repeats by the value's
  identity key.
- **Moves.** A row with the same key leaving one place and arriving at
  another in one batch is a move, and the DOM applier keeps the node.
  A move split over two commits is rebuilt.
- **Generations.** Every batch names the generation it applies to and
  the one it produces ([design-generation](views/design-generation.md)).
- **Displays.** A view is an ordinary query, and a renderer chooses
  among its definitions by an ordinary head term, `display:`:
  - one name, a definition per display, told apart by a constant in its
    head;
  - a renderer asks with its own constant, and a view that does not
    care threads `display: ?d` to the views it collects.

  Within a display, tags and attributes are open data the renderer
  gives meaning to. The facet options considered first are superseded
  and kept as the record ([facets](views/facets.md)).
