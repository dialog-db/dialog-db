# Sketch: how a window and a scroll are said

Status: **written by the coordinator on 2026-12-02 from the maintainer's
messages, awaiting his confirmation.** Each line of "What is agreed"
carries the message it comes from. Where the record has no message, the
line is under "Not agreed yet" and is nobody's decision.

The running copy of this sketch is
`rust/dialog-notation/tests/fixtures/chat.clj` on `feat/chat-fixture`
(edfb5937f), form (a). Where the two differ, this file is what the
fixture should be changed to.

## The sketch

A chat page shows 50 messages of a channel that has 10,000.

```clj
; 1. The list is a keyed collection of the channel: one entry per
;    message, the key in the attribute's name, so one channel's entries
;    sit side by side in key order. Entries are stored, written at
;    commit by the rule that posts a message.
(concept (chat/log ?c key: ?k message: ?m)
  (xyz.chat.channel.log/?k of: ?c is: ?m as: :entity cardinality: :many by: :position))

; 2. The window is two facts of the page in `session:`. Never committed
;    to the primary, never synced.
(concept (chat/window ?p from: ?lo to: ?hi)
  (xyz.chat.window/from of: ?p is: ?lo as: :text in: :session cardinality: :one)
  (xyz.chat.window/to   of: ?p is: ?hi as: :text in: :session cardinality: :one))

; 3. A scroll is a command, and a rule moves the window.
(concept (chat/scroll page: ?p from: ?lo to: ?hi)
  (xyz.chat.scroll/page of: ?e is: ?p   as: :entity in: :control cardinality: :one)
  (xyz.chat.scroll/from of: ?e is: ?lo  as: :text   in: :control cardinality: :one)
  (xyz.chat.scroll/to   of: ?e is: ?hi  as: :text   in: :control cardinality: :one))

(rule (assert (chat/window ?p from: ?lo to: ?hi))
  (chat/scroll page: ?p from: ?lo to: ?hi))

; 4. The data of the window, with no markup: which entries of the open
;    channel's log a page shows. This is the only place that reads the
;    window, and the only place whose scan the bounds narrow. Anything
;    can read it: a view, a count, a terminal renderer, a test.
;    Its concept is a keyed collection of the page, derived and never
;    stored: the same shape as the log it is a part of.
(concept (chat/shown ?p key: ?k message: ?m)
  (xyz.chat.shown/?k of: ?p is: ?m as: :entity cardinality: :many by: :position))

(rule (chat/shown ?p key: ?k message: ?m)
  (chat/page ?p channel: ?c)
  (chat/window ?p from: ?lo to: ?hi)
  (chat/log ?c key: ?k message: ?m)
  (<= ?lo : ?k)
  (< ?k : ?hi))

; 4b. The view of one shown message. It reads the data above and the
;     message, and knows nothing of bounds. Its head carries the key
;     because today a collected view stands in the order of its own
;     head (see "Not agreed yet", 7).
(query (chat/line ?m page: ?p is: {?k ?line})
  (chat/shown ?p key: ?k message: ?m)
  (chat/message ?m author: ?a text: ?x ...)
  (chat/person ?a name: ?name)
  (view ?line [:li {:data-key ?k} [:span ?name] [:span ?x]]))

; 5. The page's view. It reads the open channel, collects the lines of
;    the window, and binds two events inline. A binding's key is the
;    event's name after `on`; its value is the command to assert, with
;    fields from the row (`?p`, `?c`) or from the event (a path starting
;    with `.`). Where an option is needed the value is a map whose
;    `:assert` holds the command.
(query (chat/ui ?p is: ?ui)
  (chat/page ?p channel: ?c)
  (chat/channel ?c name: ?name ...)
  (chat/line _ page: ?p is: (distinct ?lines))
  (view ?ui
    [:section {:class "chat"}
      [:h2 "#" ?name]
      [:ol {:class "chat-log"
            :onscroll (chat/scroll page: ?p
                                   from: .detail.from
                                   to:   .detail.to)}
        ?lines]
      [:form {:onsubmit {:assert (chat/post channel: ?c
                                            page:    ?p
                                            text:    .currentTarget.elements.text.value
                                            at:      .timeStamp)
                         :prevent-default true}}
        [:input {:name "text"}]]]))
```

What happens on a scroll:

```
 front end                     session: layer            engine                          front end
 measures rows, picks the  ->  chat/scroll command   ->  the standing query's delta: ->  removes the rows
 keys it wants on screen       rule writes from/to       reads the entries that left     that left, inserts
 (pixels stay here)            (a commit to session:,    and entered, by the key range   the rows that came
                               nothing syncs)            the window's row carries
```

## The size of what is not drawn

Missing from the sketch above (maintainer, 2026-12-02: "This does not
handle virtual size of the chat which needs to be updating size of the
scrollable element as you scroll, which I believe sapling does").

What sapling does (fact: dialog-db/sapling, `project/design/PDD018
Ordered and Virtualized Views.md`, "Virtualization", "Spacers", "How the
Rows in View Hold Still"; `rust/sapling-renderer/src/plan/spacers.rs`):

- All of it is in the display, the element that draws the list. No
  query, rule or fact holds a size. "A template holds no script, so a
  view cannot bring a virtualizer of its own. So the display keeps the
  whole job."
- A spacer before the drawn rows and one after stand for the rows not
  drawn. A spacer's size is the measured sizes of rows it has seen, and
  the mean measured size for each place it has not.
- The display knows only the places it has met: the rows it holds, and
  for each segment it closed, its last count. It does not know the
  list's length. So the scrollable size grows as the person scrolls.
- The spacer above keeps extra room (16 times the list's box) so a
  segment loading above has somewhere to go, and takes up differences
  while a scroll is under way so the rows in view hold still. Scroll
  anchoring of the browser is turned off for rows and spacers.
- The author may give the spacer's element, and style it by
  `--sapling-spacer-virtual-size` and `--sapling-spacer-virtual-rows`,
  with a loading attribute for a skeleton.
- A count shown to a person (a channel's `head`) is a field a rule
  keeps. It is not what sizes the scrollbar.

What this means for the sketch, none of it agreed:

```
 in the data (the sketch above)        in the host's page applier, switched on by an attribute
 which keys are shown (chat/window)    measures each drawn row
 the rows between them (chat/shown)    keeps a spacer before and after, sized from what it measured
 their markup (chat/line)              remembers the keys and sizes of rows that left
                                       holds the rows in view still while rows arrive above
                                       decides the next from/to and fires the event the view binds
```

- The view's part is one attribute on the list element and one event
  binding. The fixture writes `:data-virtualize true`; the name and what
  it promises are not decided.
- The window is one range here, not sapling's cover of up to 16
  segments. What the spacers stand for is then the rows that left the
  window, by their remembered sizes, plus room. Hypothesis: that is
  enough for the scrollable size to grow as sapling's does. Not built.
- A size from the data (a count of entries before and after the window)
  would need a row's rank, which the search tree cannot give exactly
  (paged-views-spike.md, "what cannot work"). The tree's estimate of a
  subtree's size could give an approximate one. Not explored.
- This is the measuring and event-emitting behaviour "Not agreed yet",
  2, asks about. It adds to the page applier, measured today at 62 KB
  gzipped without it.

## Proposal: spacers in the view, a window that grows, counts from the data

Maintainer, 2026-12-02, after reading the section above. Not decided;
the consequences below are the coordinator's reading and are
hypotheses.

His words: "in the view we can place spacers and give them approximate
row sizes if nothing else. Also we could be increasing page size to
cover more rows instead of just moving the window when you scroll and at
some point we may also stop increasing window size and start sliding it
so we don't hold way too many records." And: "maybe size estimates
could be done in the rules but if not at least we can estimate number of
rows we don't see and renderer could extrapolate from rendered lines,
that might require some custom web component but it's job will be very
limited".

What it changes against sapling's way:

| | sapling | this proposal |
|---|---|---|
| the spacers | made and sized by the display | elements the view writes, before and after the lines |
| what a spacer stands for | the places the display has met | a number of rows the data gives: rows not shown above, rows not shown below |
| pixels | measured by the display | the one thing left to the page: rows times a row's size, a fixed estimate from the view or the mean of the drawn lines |
| a scroll | opens and closes segments | first makes the window larger, and past a cap slides it |
| script on the page | the whole display | a small element that sizes a spacer and says when it comes into view |

Consequences to check before any of it is taken as the design:

1. **The window is an edge and a count, not two keys.** "Increase the
   page size" is a count. A window said as "the `n` entries before key
   `end`" grows by arithmetic in a rule, with no read of keys by the
   page or by a rule. That would close "Not agreed yet", 1. It needs a
   read that stops after a count, in key order, backward: sound only in
   a query (terminal), not in a rule, so `chat/shown` would be a query
   with no view, not a rule. The reverse walk is `feat/reverse-key-read`;
   a count-limited premise in a query is not built.
2. **Sliding needs a key, and the page has it.** When the window slides,
   its new edge is the key of a row that is drawn (`data-key`), which
   the event can carry. Hypothesis: the edge is always a drawn row's
   key, in both directions.
3. **Rows not shown need a count.** A list with a counter a rule keeps
   (the chat's `head`) gives the total; the window gives how many it
   shows; the rows dropped by sliding are counted as they are dropped.
   A counter is low by the posts that collided across replicas
   (sapling, "Counts"), which an estimate can bear. A list with no
   counter has no cheap count: the search tree's subtree estimate is the
   unexplored source.
4. **Holding the view still.** When real rows replace part of a spacer
   their sizes differ from the estimate. The browser's scroll anchoring
   may take up the difference where it exists; sapling turns it off and
   does it by hand, for reasons its document gives. Not checked for a
   window that grows.
5. **This gives a scrollbar for the whole list**, which sapling's does
   not: its scrollable size is only what the display has met.

## What is agreed

| # | statement | from |
|---|---|---|
| 1 | The window (scroll position, cursor, size) is state in the session layer, and it drives a query. | maintainer, 2026-11-24: "state about size of the content, cursor within data scroll position all needs to be a state I think in session layer that can then drive rules to produce results and update view"; 2026-11-26: "Scroll state I imagine could be asserted into session: layer" |
| 2 | A window reads a fraction of the list, never the whole list. | maintainer, 2026-11-26: "the whole point of what chris does is to be able to load fraction of huge list on demand not scan the whole state" |
| 3 | The engine narrows a scan by a bound that an earlier premise binds (decision 1, column B of direction.md). | maintainer, 2026-11-26, answering "carrying a comparison into the scan when its bound is supplied by an earlier premise": "We should do this"; 2026-12-01: "plan was to address exactly that"; 2026-12-02: "I'm still not sure why it still has not happened" |
| 4 | The window is moved by a scroll event, from the notation, not from Rust. A line can say `in: :session`. | maintainer, 2026-11-26: "we need to be able to manipulate window on scroll events right ?", "why can't it say in: :session ?" |
| 5 | The live driver subscribes through the stack, so it sees `session:`. | maintainer, 2026-11-26: "sounds like it should be subscribing through stack" |
| 6 | A list is a keyed collection; the key is the variable in the attribute's name. | maintainer, 2026-12-01 (direction.md) |
| 7 | No custom web component draws the list; the notation's own views do. A limit or "N after k" is sound in a query because a query is terminal. | maintainer, 2026-11-26 (spike's brief; "queries are effectively views because they are terminal points therefor non monotone stuff was ok there") |
| 8 | The acceptance is `chat.clj`: sapling's chat with threads, paging and scrolling. | maintainer, 2026-12-01: "chat.clj should basically recreate saplings chat demo with threads and paging and scrolling" |
| 9 | An event is bound inline in the template. The options map's key for the command is `:assert`. The event key is `:onscroll`, `:onclick`: the event's name after `on`, accepted only with a binding form as its value. | maintainer, 2026-12-02: "inline version reads better to me", "I don't like :post though if anything I'd call it :assert", "I don't get why it has to be :on-click vs :onclick policy does not has to just refuse anything there but rather only support form we define" (the last is a lean, not yet a final word) |
| 10 | The data of the window (which messages are shown) is separate from the view that draws them. | maintainer, 2026-12-02: "it would be nice to separate data of chat massegase in the window from the view" |
| 11 | Not wanted: one live query per segment with constant bounds as the target shape; a row number or offset; layout state (pixels) in the session. | claims.md (maintainer, week of 2026-11-23); paginated-views.md |

## Where the build stands against it (2026-12-02)

| # | state | where |
|---|---|---|
| 1, 4 | `in: :session` on a line and a scroll command written in the notation: in the fixture; its test passes | `feat/chat-fixture` edfb5937f |
| 3 | **not built.** Started 2026-12-02 on `feat/runtime-key-bound` (not pushed yet), on the keyed path first (`ConceptQuery::key_bound` taking the interval from the incoming row). It was agreed on 2026-11-26 and not scheduled until now. | window worker |
| 2 | not met for the sketch. With constant bounds a 50-key window reads the same rows at 512 and at 10,000 (#950, not merged). With bounds held as facts, as in the sketch, the first read and every move still read the whole log. | #950; direction.md "The before" |
| 5 | 🔴 not so on dialog dbff0e0b (tonk worker, 2026-12-02, a test kept out of the tree): a fact staged through the stack into `session:` is not on the primary, but a view kept by `Live::new(branch)` does not draw it, because the stack's `session:` layer is its own store apart from the branch overlay (`stack.rs` ~517-540). And the commit still moved the branch's head (a new tree), by a write not yet identified. Both are with the window worker to answer from code. | tonk `scratchpad notation_tour-session-test.rs` |
| 6 | built (keyed collections on main; the key range is #950) | #950 |
| 8 | 🔴 the fixture has no threads; its header says sapling's chat has none | `chat.clj` header |
| 9 | not built in this spelling. The fixture writes `:on/scroll` and reads the page from `.currentTarget.dataset.page`; the sketch reads it from the row (`?p`). The post in the fixture also carries a nonce, an author and a time from `.detail`, which the sketch leaves out | `chat.clj` |
| 10 | not built: the fixture's `chat/line` reads the window and draws in one query | `chat.clj` |
| 11 | the fixture also carries the segment form as "form (b)", for comparison only | `chat.clj` |

## Not agreed yet

Each is open. None blocks statement 3.

1. **Who finds the next bounds.** The scroll command carries `from` and
   `to` as keys. The front end knows only the keys of rows it already
   holds, so scrolling past the loaded rows needs "the N keys below k".
   That read is being built as an engine API (`QueryLayer::keys`,
   `feat/reverse-key-read`). The notation has no spelling for it, and
   nothing says whether the front end calls it, or whether the command
   carries a key and a count and a rule finds the bound.
2. **What emits the scroll event.** `.detail.from` and `.detail.to` are
   not fields of a browser's scroll event. Something measures rows and
   dispatches a custom event, so `:onscroll` in the sketch is wrong as
   written: it names the browser's own event. Statement 7 says no custom component, so
   this is the renderer's own behaviour, switched on by an attribute.
   Which attribute, and what it promises, is not written anywhere.
3. **How often a scroll commits.** A write per scroll frame is a commit
   and a poll per frame. The front end has to write only when the wanted
   range leaves the loaded one, and show placeholders meanwhile (Chris,
   2026-11-24: the round trip "is often slower than the scroll").
4. **Written once, or once per list.** The sketch's window, scroll and
   query are chat's own. The spike had one `list/page` for every list,
   which needed members in a shared derived relation; a keyed collection
   has its domain in the attribute's name, so a query cannot take "which
   collection" as a value today.
5. **What a move costs after statement 3.** Hypothesis H2 (claims.md):
   about two windows of rows, the same at 512 and 10,000. Not measured.
   If it does not hold, the fact form is paid for at every scroll and
   this sketch is reopened.
6. **Threads.** What a thread is in the data (a keyed collection of the
   parent message?) and whether it has a window of its own.
7. **A message's view that does not know the window at all.** With the
   data separate, `chat/line` could be `(chat/line ?m is: ?line)`, the
   same view wherever a message is drawn, and the page would say the
   order: "these children stand in the order of `?k`, which I bind".
   The notation has no form for that (paginated-views.md, row 6), so
   the sketch's `chat/line` still names the page and the key.
8. **Whether the bounds narrow through the rule.** Hypothesis: the
   comparisons sit in `chat/shown`'s own body beside the window premise
   that binds them, so the run-time bound applies inside the rule, and a
   reader of `chat/shown` with the page bound reads a window's worth.
   Confirmed by the fixture written this way reading the same rows as
   the one-query form; refuted if a rule between the view and the log
   makes a poll or a move read the whole log.
9. **`chat/shown` as a derived keyed collection.** Hypothesis: a
   deductive rule can conclude entries of a keyed collection with
   `cardinality: :many` and a reader gets one row per key. direction.md
   records an open defect for derived entries under cardinality one
   (elected per entity, not per key); whether `:many` avoids it is not
   checked. Refuted if the fixture written this way loses or merges
   rows.
