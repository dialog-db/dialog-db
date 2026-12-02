# A view cannot show a maintained count beside another repeat

**Phase: Directing.** The problem and use cases are stated. The
[direction matrix](view-counts/direction.md) compares the status quo and
three approaches. The maintainer's decision is intentionally blank.

## Description

The frame path refuses every plan that shows `(count ...)` with
`LowerError::Counted`. The older patch path can show the count, but that
path is being removed. The engine can already keep a count as a fold;
the gap is where that fold's scalar belongs in a view frame.

Two ordinary views expose it:

- A channel directory repeats channels, shows each channel's message
  count, and may also repeat recent messages beneath the channel.
- A notebook page shows its block count in its heading and repeats the
  blocks in order beneath it.

In both, the host row already belongs to a chain. The counted read is a
second changing relation. A level has one child level, so making the
count another level either displaces the repeated children or requires
a second chain whose result sets a hole in the first chain's row. The
mount has no such cross-chain operation today.

## Problem

A view cannot keep an aggregate of related rows in a host row while it
also keeps that host's independently repeated children. The engine can
maintain both answers incrementally, but the frame and mount model has
no general relationship by which one maintained answer supplies a
field of a row owned by another answer. Consequently the frame path
rejects the view rather than give a renderer a wrong or stale count.

## Approach

Undecided. The [matrix](view-counts/direction.md) compares:

1. a count fold as a sibling chain that fills a hole of the host chain;
2. a count aggregate carried by the host level's own engine fold, when
   the counted read is that fold's input;
3. a general derived relation or concept that the view reads as an
   ordinary field, with no count-specific view mechanism.

**Maintainer decision:** _left blank for gozala._
