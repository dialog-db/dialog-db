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

; 4. One standing query reads the window and the entries between its
;    bounds. It is written once and never re-asked.
(query (chat/line ?m page: ?p is: {?k ?line})
  (chat/page ?p channel: ?c)
  (chat/window ?p from: ?lo to: ?hi)
  (chat/log ?c key: ?k message: ?m)
  (<= ?lo : ?k)
  (< ?k : ?hi)
  (chat/message ?m author: ?a text: ?x ...)
  (chat/person ?a name: ?name)
  (view ?line [:li {:data-key ?k} [:span ?name] [:span ?x]]))

; 5. The page's view binds the scroll event to the command, inline.
;    (The event key and options are spelled as the event-bindings note
;    on the views branch ends up spelling them; `:on/scroll` is the
;    fixture's interim spelling.)
[:ol {:data-page ?p
      :on/scroll (chat/scroll page: .currentTarget.dataset.page
                              from: .detail.from
                              to:   .detail.to)}
  ?lines]
```

What happens on a scroll:

```
 front end                     session: layer            engine                          front end
 measures rows, picks the  ->  chat/scroll command   ->  the standing query's delta: ->  removes the rows
 keys it wants on screen       rule writes from/to       reads the entries that left     that left, inserts
 (pixels stay here)            (a commit to session:,    and entered, by the key range   the rows that came
                               nothing syncs)            the window's row carries
```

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
| 9 | Not wanted: one live query per segment with constant bounds as the target shape; a row number or offset; layout state (pixels) in the session. | claims.md (maintainer, week of 2026-11-23); paginated-views.md |

## Where the build stands against it (2026-12-02)

| # | state | where |
|---|---|---|
| 1, 4 | `in: :session` on a line and a scroll command written in the notation: in the fixture; its test passes | `feat/chat-fixture` edfb5937f |
| 3 | **not built.** Started 2026-12-02 on `feat/runtime-key-bound` (not pushed yet), on the keyed path first (`ConceptQuery::key_bound` taking the interval from the incoming row). It was agreed on 2026-11-26 and not scheduled until now. | window worker |
| 2 | not met for the sketch. With constant bounds a 50-key window reads the same rows at 512 and at 10,000 (#950, not merged). With bounds held as facts, as in the sketch, the first read and every move still read the whole log. | #950; direction.md "The before" |
| 5 | ? not verified on `feat/notation-poc` by the coordinator | - |
| 6 | built (keyed collections on main; the key range is #950) | #950 |
| 8 | 🔴 the fixture has no threads; its header says sapling's chat has none | `chat.clj` header |
| 9 | the fixture also carries the segment form as "form (b)", for comparison only | `chat.clj` |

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
   dispatches a custom event. Statement 7 says no custom component, so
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
