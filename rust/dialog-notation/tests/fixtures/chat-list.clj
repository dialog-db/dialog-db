; The chat's lists: what repeats a part of a view once per row. Read
; after chat.clj.

; CHANGED: the old channel item read the page to open the channel on from
; `.currentTarget.dataset.page`, which no element of the list set. A
; handler holds only what its row binds (`design/views/event-bindings.md`,
; §2: "say the row's variable"), so the list is of a page, and the page
; is its subject.
; CHANGED: an item was a view of its own, of the page, and a rule folded
; the items into a stored list, `(list ?item by: ?name)`; a page's lines
; were folded the same way. The list now repeats its item, and the page
; repeats its lines, each kept as the shape of its value.

; A page's list of channels, ordered by name: each `#name` and its count,
; and a click opens it on the page.
(claim (:chat/channels {:html any})
  {:the :xyz.chat/channels :cardinality :many})

(view (?p :chat/channels {:html ?view})
  (?p :page/channel _)
  (?c :channel/name ?name :channel/head ?head)
  (?view = [:ul {:class "chat-channels"}
             (... [:li {:class "chat-channel"}
                    [:a {:onclick (:chat/open {:page ?p :channel ?c})} "#" ?name]
                    [:span {:class "chat-count"} ?head]]
                  key: ?c by: ?name)]))

; CHANGED: the old page posted from a form whose submit read the text, the
; nonce, the author and the time from the event, `.detail.text` and the
; like, and the page from `.currentTarget.dataset.page`.
; WAITS: an inline event read in the handler,
; `:onsubmit {:assert (:chat/post! {:text .currentTarget.elements.text.value})}`
; (`design/views/event-bindings.md`, §1, decided 2026-12-02), on the
; agreed spelling of a page made of facts. Until then the form is drawn
; with no handler.
; CHANGED: the old log's box said `data-collection`, `data-anchor "end"`,
; `data-virtualize` and an `on/scroll` that sent `chat/scroll` with the
; renderer's bounds, `.detail.from` and `.detail.to`.
; WAITS: the windowing work; what a long log asks of it is in the pull
; request that brings this file.

; A page: its list of channels, and the open channel's name, its lines,
; in the order of its log's keys, in a 1000px box, and a form to post.
; The section shows the channel, `:data-channel ?c`, so the channel is
; the page's: a variable the page does not show and its lines reach as
; near as the page does is the lines', and the name read of it would
; then be no part of the page.
(claim (:chat/ui {:html any})
  {:the :xyz.chat/ui :cardinality :many})

(view (?p :chat/ui {:html ?view})
  (?p :page/channel ?c :chat/channels {:html ?channels})
  (?c :channel/name ?name)
  (?c :channel/log {?k ?m})
  (?m :chat/line {:html ?line})
  (?view = [:div {:class "chat-page"}
             ?channels
             [:section {:class "chat-channel-view" :data-channel ?c}
               [:h2 "#" ?name]
               [:ol {:class "chat-log" :style "height: 1000px; overflow-y: auto;"}
                 (... ?line key: ?m by: ?k)]
               [:form {:class "chat-post"}
                 [:input {:name "text"}]]]]))
