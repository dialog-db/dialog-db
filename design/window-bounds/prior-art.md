# Prior art: virtualized lists that load at both ends

Read 2026-12-02 from source and docs, for the maintainer's request to
compare prototypes with "prior art like virtuoso". Sources: react-virtuoso
at `1d77672`, TanStack/virtual at `d4a079b`, react-window v2.5.4, MDN,
caniuse, the CSS Scroll Anchoring draft. Every line is a fact read from
those unless marked (recollection). sapling's own design is in
sketch.md, "The size of what is not drawn".

## What each needs and does

| mechanism | react-virtuoso | TanStack Virtual | react-window v2 |
|---|---|---|---|
| needs a total count | yes (`totalCount`); advice for unknown: "just use a very high value" | yes (`count`) | yes (`rowCount`) |
| addresses rows by | index, shifted by `firstItemIndex` | index; a key for the size cache and the anchor | index |
| size of an unmeasured row | the last known size, a probe row's, or per-index estimates | `estimateSize(i)` | mean of the measured prefix |
| scrollable size | last offset + (count - last index) x last size | end of the last measurement, estimates for the rest | count x mean |
| layout | flow, padding top and bottom for the rows not drawn | absolute, `translateY` in one spacer | absolute in a spacer |
| measures with | ResizeObserver per row | ResizeObserver | ResizeObserver, opt-in |
| a row above the view changes size | `scrollBy` the delta, only while scrolling up | writes `scrollTop` in the same flush as the render | nothing |
| rows added above | index shift, a margin of N x default size, then `scrollBy` before paint | captures (key, offset within the row) before, finds the key after, writes the delta | nothing |
| stays at the bottom | `followOutput`, on a count increase while at bottom | `followOnAppend` with a threshold | nothing |
| browser scroll anchoring | turned off (`overflow-anchor: none`) | turned off in its examples | not used |
| a fast scroll | `scrollSeekConfiguration`: fixed-height placeholders by velocity, which also delays loads | an `isScrolling` flag only | nothing |
| what it asks for | indexes (`rangeChanged`, `startReached`, `endReached`) | indexes | indexes |
| triggers | scroll events | scroll and `scrollend` events | scroll events |

None of the three uses IntersectionObserver.

## Failures they admit

- virtuoso's docs call reverse scrolling "more of an art than science":
  images, iframes, height animations, margins on rows (ResizeObserver's
  `contentRect` leaves margins out), zero-height rows.
- Mobile Safari does not honour a scroll write during momentum. virtuoso
  holds the correction as a margin until the scroll stops; TanStack
  defers the write. WebKit also drops wheel distance after a write.
- A scroll write is clamped when the content has not grown yet, so the
  order of "grow, then scroll" matters within a frame.

## Browser facts

- `overflow-anchor`: Chrome 56, Firefox 66, Safari 27 (September 2026).
  Safari 26 and earlier lack it.
- Scroll anchoring picks no anchor at scroll offset 0, which is where
  rows added at the top land, and is suppressed when padding, margin,
  size or transform changes between the anchor and the scroller. A
  spacer made of padding or a transform defeats it. Both libraries turn
  it off for these reasons.
- `content-visibility: auto` with `contain-intrinsic-size` skips
  rendering but keeps every row in the DOM: it does not solve fetching,
  and memory stays in proportion to the list (recollection for the
  limits).

## What needs an index or a count, and what works with keys alone

Needs an index or a count: a scrollbar in proportion to the whole list;
mapping a scroll offset to a row; a drag of the scrollbar to the middle;
scroll-to-row; `endReached`; virtuoso's size tree; TanStack's
`estimateSize(i)`.

Works with ordered keys alone: the anchor restore (key and offset within
the row); a key-to-height cache; at-bottom detection by pixel distance;
loading when the loaded edge comes near; placeholders.

**Consequence for dialog.** Our list has ordered text keys, at best an
approximate count, and no cheap rank. None of the three maps a scrollbar
position to a key. The nearest fit: a dense index over the loaded window
only, with the keyed anchor restore when the window grows or shifts.
The scrollbar is then either relative to the window, or an approximation
(count x mean measured height) with a jump to the middle translated from
a fraction to a key by the data side. No library read here does that
last part.

## Mechanisms that do not depend on React

A key-to-height cache filled by ResizeObserver. Anchor capture and
restore around a DOM change, written before paint. `overflow-anchor:
none` with every correction done by hand. The correction rule: a first
measurement compensates when the row's top is above the fold, a later
one only when the row is wholly above it. An at-bottom threshold with
follow on append. Holding a scroll correction during iOS momentum.
Placeholders gated by velocity, which also throttle requests. Overscan
in pixels in the direction of the scroll. Scroll-to-target as a loop of
scroll, measure, retry.
