; The chat's lists: what repeats a part of a view once per row. Read
; after chat.clj.

; CHANGED: the old channel item read the page to open the channel on from
; `.currentTarget.dataset.page`, which no element of the list set. A
; handler holds only what its row binds (`design/views/event-bindings.md`,
; §2: "say the row's variable"), so the list is of a page, and the page
; is its subject.
; CHANGED: an item was a view of its own, of the page, and a rule folded
; the items into a stored list; a page's lines
; were folded the same way. The list now spreads its items, and the page
; its lines, each kept as the shape of its value.

; A page's list of channels, each `#name` and its count, and a click
; opens it on the page. A channel is told apart by itself, and the
; channels are a set, `... (distinct …)`, standing in the order of their
; entities: an order of its own is a keyed collection the list would read.
(concept :chat/channels :the xyz.chat/channels :as {:html any})

(view/html (?p :chat/channels ?view)
  (?p :page/channel _ :in :session)
  (?c :channel/name ?name :channel/head ?head)
  (?view = [:ul {:class "chat-channels"}
             ... (distinct [:li {:class "chat-channel"}
                     [:a {:onclick (:chat/open! {:page ?p :channel ?c})} "#" ?name]
                     [:span {:class "chat-count"} ?head]])]))

; CHANGED: the old page posted from a form whose submit read the text, the
; nonce, the author and the time from the event, `.detail.text` and the
; like, and the page from `.currentTarget.dataset.page`.
; The inline event read it needs is built,
; `:onsubmit {:assert (:chat/post! {:text .currentTarget.elements.text.value})}`
; (`design/views/event-bindings.md`, §1 and §2).
; WAITS: the agreed spelling of a page made of facts, which says what a
; post's page, author and nonce are. Until then the form is drawn with no
; handler.
; CHANGED: the old log's box said `data-collection`, `data-anchor "end"`,
; `data-virtualize` and an `on/scroll` that sent `chat/scroll` with the
; renderer's bounds, `.detail.from` and `.detail.to`.
; WAITS: the windowing work; what a long log asks of it is in the pull
; request that brings this file.

; A page: its list of channels, and the open channel's name, its lines,
; in the order of its log's keys, in a 1000px box, and a form to post.
(concept :chat/ui :the xyz.chat/ui :as {:html any})

(view/html (?p :chat/ui ?view)
  (?p :page/channel ?c :in :session)
  (?p :chat/channels {:html ?channels})
  (?c :channel/name ?name)
  (?c :channel/log {?k ?m})
  (?m :chat/line {:html ?line})
  (?view = [:div {:class "chat-page"}
             ?channels
             [:section {:class "chat-channel-view"}
               [:h2 "#" ?name]
               [:ol {:class "chat-log" :style "height: 1000px; overflow-y: auto;"}
                 ... (list ?line :by ?k)]
               [:form {:class "chat-post"}
                 [:input {:name "text"}]]]]))
