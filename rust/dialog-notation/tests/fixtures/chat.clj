; A chat: channels, the messages posted to each, and a window of a
; channel's log, paged as sapling's chat pages it. Ported from the
; inventory of dialog-db/sapling at a546aa9 (the chat of
; rust/sapling-test-support/src/chat_log.rs, its tests in
; rust/sapling/tests/chat_log.rs, PDD018 "Ordered and Virtualized
; Views"). This document was written from that inventory, not from the
; sapling files, which it could not read.
;
; A line starting `; GAP:` says what the notation has no spelling for,
; and a line starting `; CHANGED:` says where this document departs from
; sapling and why. There are no threads: sapling's chat has none.

; A channel. `head` counts the posts, `last` is the key of the newest
; entry of its log.

; GAP: a pick on a line. Sapling's `head` and `last` are `pick max`, so
; two posts in one tick keep the greater; `cardinality: :one` reads the
; newest claim.

; A channel: its name, how many posts it has had, and its newest key.
(concept (chat/channel ?c name: ?name head: ?head last: ?last)
  (xyz.chat.channel/name of: ?c is: ?name as: :text cardinality: :one)
  (xyz.chat.channel/head of: ?c is: ?head as: :natural cardinality: :one)
  (xyz.chat.channel/last of: ?c is: ?last as: :text cardinality: :one))

; A message posted to a channel. `time` is shown and orders nothing.
(concept (chat/message ?m channel: ?c author: ?a time: ?t text: ?x)
  (xyz.chat.message/channel of: ?m is: ?c as: :entity cardinality: :one)
  (xyz.chat.message/author of: ?m is: ?a as: :entity cardinality: :one)
  (xyz.chat.message/time of: ?m is: ?t as: :natural cardinality: :one)
  (xyz.chat.message/text of: ?m is: ?x as: :text cardinality: :one))

; A person, who posts.
(concept (chat/person ?p name: ?name)
  (xyz.chat.person/name of: ?p is: ?name as: :text cardinality: :one))

; The channel a page shows, kept in `session:`: never committed, never
; synced.
(concept (chat/page ?p channel: ?c)
  (xyz.chat.page/channel of: ?p is: ?c as: :entity in: :session cardinality: :one))

; A channel's log: an entry for each message, keyed by a position, so
; the entries of one channel sit side by side in key order. Sapling's
; log is `{"domain": "chat.channel.log", "keyed": "sequence"}` with
; `pick: all`.
(concept (chat/log ?c key: ?k message: ?m)
  (xyz.chat.channel.log/?k of: ?c is: ?m as: :entity cardinality: :many by: :position))

; The commands, each on the control layer for one tick.

; CHANGED: sapling's post reads the time and the person posting from the
; runtime. The notation has no clock or persona to read, so the post
; carries both, as table.clj's commands carry `time:`.

; Creating a channel, with its name.
(concept (chat/create channel: ?c name: ?name)
  (xyz.chat.create/channel of: ?e is: ?c as: :entity in: :control cardinality: :one)
  (xyz.chat.create/name of: ?e is: ?name as: :text in: :control cardinality: :one))

; Posting a message to a channel, from a page.
(concept (chat/post channel: ?c text: ?x page: ?p nonce: ?n author: ?a time: ?t)
  (xyz.chat.post/channel of: ?e is: ?c as: :entity in: :control cardinality: :one)
  (xyz.chat.post/text of: ?e is: ?x as: :text in: :control cardinality: :one)
  (xyz.chat.post/page of: ?e is: ?p as: :entity in: :control cardinality: :one)
  (xyz.chat.post/nonce of: ?e is: ?n as: :text in: :control cardinality: :one)
  (xyz.chat.post/author of: ?e is: ?a as: :entity in: :control cardinality: :one)
  (xyz.chat.post/time of: ?e is: ?t as: :natural in: :control cardinality: :one))

; Opening a channel on a page.
(concept (chat/open page: ?p channel: ?c)
  (xyz.chat.open/page of: ?e is: ?p as: :entity in: :control cardinality: :one)
  (xyz.chat.open/channel of: ?e is: ?c as: :entity in: :control cardinality: :one))

; A post is four rules, as in sapling: the message, its entry in the log,
; the channel's newest key, and its count. A message's entity is the one
; its post identifies; the page and the nonce keep two posts of the same
; text apart. Its key comes after the channel's newest, with nothing
; after it.

; CHANGED: sapling's four rules each name the message by hashing the post.
; Here `id` may name only the entity of its own rule's head ("?m is the
; entity of no head" is refused for the rules whose head is the channel),
; so one derived rule names the message a post makes, and the four read
; it. The command and the derived message hold for the same tick.

; The message a post makes, named by what the post says.
(rule (xyz.chat.posted ?m channel: ?c text: ?x author: ?a time: ?t)
  (chat/post channel: ?c text: ?x page: ?p nonce: ?n author: ?a time: ?t)
  (id ?m channel: ?c page: ?p nonce: ?n text: ?x))

; The message.
(rule (assert (chat/message ?m channel: ?c author: ?a time: ?t text: ?x))
  (xyz.chat.posted ?m channel: ?c text: ?x author: ?a time: ?t))

; The message's entry, after the channel's newest.
(rule (assert (chat/log ?c key: ?k message: ?m))
  (xyz.chat.posted ?m channel: ?c ...)
  (chat/channel ?c last: ?last ...)
  (dialog/position ?m after: ?last before: "" is: ?k))

; The channel's newest key is the entry's.
(rule (assert (xyz.chat.channel/last of: ?c is: ?k as: :text cardinality: :one))
  (xyz.chat.posted ?m channel: ?c ...)
  (chat/channel ?c last: ?last ...)
  (dialog/position ?m after: ?last before: "" is: ?k))

; The channel counts the post.
(rule (assert (xyz.chat.channel/head of: ?c is: (+ ?head : 1) as: :natural cardinality: :one))
  (chat/post channel: ?c ...)
  (chat/channel ?c head: ?head ...))

; Creating a channel has the same shape, first in its log, and only for
; a channel that has no count yet. It names the channel, counts nothing,
; and posts a message of the system's.

; CHANGED: sapling's create takes the channel alone; its name is written
; here by the same command, since the inventory does not say where
; sapling writes it.
; CHANGED: the system message's author and text are not in the
; inventory; `chat:system` and "created" stand in.

; The system's message a create makes, for a channel with no count yet.
(rule (xyz.chat.created ?m channel: ?c name: ?name)
  (chat/create channel: ?c name: ?name)
  (unless (chat/channel ?c ...))
  (id ?m channel: ?c created: ?name))

; The channel a create makes.
(rule (assert (chat/channel ?c name: ?name head: 0 last: ?k))
  (xyz.chat.created ?m channel: ?c name: ?name)
  (dialog/position ?m after: "" before: "" is: ?k))

; Its first entry.
(rule (assert (chat/log ?c key: ?k message: ?m))
  (xyz.chat.created ?m channel: ?c ...)
  (dialog/position ?m after: "" before: "" is: ?k))

; The system's message in it.
(rule (assert (chat/message ?m channel: ?c author: chat:system time: 0 text: "created"))
  (xyz.chat.created ?m channel: ?c ...))

; Opening a channel shows it on the page.
(rule (assert (chat/page ?p channel: ?c))
  (chat/open page: ?p channel: ?c))

; Paging, form (a): the window held as facts on the page, in
; `session:`, and one query that reads it. A scroll is a command that
; moves the window, so it is a commit.

; A page's window: the keys shown, `from:` included, `to:` excluded.
(concept (chat/window ?p from: ?lo to: ?hi)
  (xyz.chat.window/from of: ?p is: ?lo as: :text in: :session cardinality: :one)
  (xyz.chat.window/to of: ?p is: ?hi as: :text in: :session cardinality: :one))

; Scrolling a page to new bounds.
(concept (chat/scroll page: ?p from: ?lo to: ?hi)
  (xyz.chat.scroll/page of: ?e is: ?p as: :entity in: :control cardinality: :one)
  (xyz.chat.scroll/from of: ?e is: ?lo as: :text in: :control cardinality: :one)
  (xyz.chat.scroll/to of: ?e is: ?hi as: :text in: :control cardinality: :one))

; A scroll moves the window.
(rule (assert (chat/window ?p from: ?lo to: ?hi))
  (chat/scroll page: ?p from: ?lo to: ?hi))

; One message's line in a page's window, at its key. 20px high, as
; sapling draws it.
(query (chat/line ?m page: ?p is: {?k ?line})
  (chat/page ?p channel: ?c)
  (chat/window ?p from: ?lo to: ?hi)
  (chat/log ?c key: ?k message: ?m)
  (<= ?lo : ?k)
  (< ?k : ?hi)
  (chat/message ?m author: ?a text: ?x ...)
  (chat/person ?a name: ?name)
  (view ?line [:li {:class "chat-line" :style "height: 20px;" :data-key ?k}
                [:span {:class "chat-author"} ?name]
                [:span {:class "chat-text"} ?x]]))

; Paging, form (b): sapling's. The renderer keeps the window, as a cover
; of segments, and each segment is a query of its own with constant
; bounds. A scroll writes nothing; it opens and closes segments.

; GAP: a query whose bounds are its parameters. `(chat/segment ?c from:
; "a" to: "b" is: ?line)`, with `(<= ?lo : ?k)` in its body, is refused:
; a comparison binds nothing, and the query's head concludes `?lo`
; (design/macros/paged-views-spike.md, finding 2). The smallest change:
; where an ask gives a parameter as a constant, the view plan puts the
; constant into the query's body in place of concluding it. Until then
; a segment is written out with its constants, as sapling's renderer
; writes the rule of each segment; `chat/segment` below is one.

; One segment of a channel's log, with constant bounds, as the renderer
; would write it for the keys from "a" to "b".
(query (chat/segment ?c is: {?k ?line})
  (chat/log ?c key: ?k message: ?m)
  (<= "a" : ?k)
  (< ?k : "b")
  (chat/message ?m author: ?a text: ?x ...)
  (chat/person ?a name: ?name)
  (view ?line [:li {:class "chat-line" :style "height: 20px;" :data-key ?k}
                [:span {:class "chat-author"} ?name]
                [:span {:class "chat-text"} ?x]]))

; GAP: the read of keys, sapling's `POST …/keys {collection, this,
; count, below?}`: the N greatest keys below a key, from one reverse
; scan, which sizes a new segment. The engine on main has no reverse
; scan (P4), and the notation has no spelling for a read that stops
; after a count.
; GAP: virtualization: sapling's display keeps at most 16 segments, row
; heights, spacers and the scroll position. A view here is markup; what
; measures and scrolls is the renderer's.

; The views. A channel in the list: `#name` and its count, ordered by
; name.
(query (chat/channel-item ?c is: {?name ?item})
  (chat/channel ?c name: ?name head: ?head ...)
  (view ?item [:li {:class "chat-channel" :data-channel ?c}
                [:a {:on/click (chat/open page: .currentTarget.dataset.page
                                          channel: .currentTarget.dataset.channel)}
                  "#" ?name]
                [:span {:class "chat-count"} ?head]]))

; A page: the list of channels, and the open channel's name, its window
; in a 1000px box anchored at the end, and a form to post.

; GAP: the page's own entity in a handler. The click above reads
; `data-page`, which no element on the list sets; the page sets it below.
(query (chat/ui ?p is: ?ui)
  (chat/page ?p channel: ?c)
  (chat/channel ?c name: ?name ...)
  (chat/channel-item _ is: (distinct ?channels))
  (chat/line _ page: ?p is: (distinct ?lines))
  (view ?ui
    [:div {:class "chat-page" :data-page ?p}
      [:ul {:class "chat-channels"} ?channels]
      [:section {:class "chat-channel-view"}
        [:h2 "#" ?name]
        [:ol {:class "chat-log" :style "height: 1000px; overflow-y: auto;"
              :data-collection "log" :data-anchor "end" :data-virtualize true
              :on/scroll (chat/scroll page: .currentTarget.dataset.page
                                      from: .detail.from
                                      to: .detail.to)}
          ?lines]
        [:form {:class "chat-post"
                :on/submit (chat/post channel: .currentTarget.dataset.channel
                                      text: .detail.text
                                      page: .currentTarget.dataset.page
                                      nonce: .detail.nonce
                                      author: .detail.author
                                      time: .detail.time)
                :data-channel ?c :data-page ?p}
          [:input {:name "text"}]]]]))
