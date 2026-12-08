; The chat's lists: what repeats a part of a view once per row. Read
; after chat.clj.
;
; WAITS: #992 (`feat/notation-lists`). A list on screen is a deduction
; whose write folds its rows, `(list ?row by: ?key)`, and a view reads the
; folded value and puts it in its markup, as `haiku-list.clj` writes the
; todo list's rows there. This branch does not store a fold, so
; `tests/chat.rs` expands and resolves these forms and does not store
; them.

; A channel's lines, in the order of its log's keys. Derived, never
; written.
(claim (:channel/lines any)
  {:the :xyz.chat.channel/lines :cardinality :one})

(deduce {:when   #{(?c :channel/log {?k ?m})
                   (?m :chat/line {:html ?line})}
         :assert #{(?c :channel/lines (list ?line by: ?k))}})

; A page's list of channels, ordered by name, each an item of the page.
(claim (:page/channels any)
  {:the :xyz.chat.page/channels :cardinality :one})

(deduce {:when   #{(?p :chat/channel-item {:channel ?c :html ?item})
                   (?c :channel/name ?name)}
         :assert #{(?p :page/channels (list ?item by: ?name))}})

; CHANGED: the old page posted from a form whose submit read the text, the
; nonce, the author and the time from the event, `.detail.text` and the
; like, and the page from `.currentTarget.dataset.page`.
; WAITS: a named event declaration, `(event (on/post display: :html)
; (reads text: …))` (`design/views/event-bindings.md`, §1, decided
; 2026-12-02). A handler of the agreed spelling holds only what its row
; binds (`src/phase/handler.rs`), so the form is drawn with no handler.
; CHANGED: the old log's box said `data-collection`, `data-anchor "end"`,
; `data-virtualize` and an `on/scroll` that sent `chat/scroll` with the
; renderer's bounds, `.detail.from` and `.detail.to`.
; WAITS: the windowing work; what a long log asks of it is in the pull
; request that brings this file.

; A page: its list of channels, and the open channel's name, its lines in
; a 1000px box, and a form to post.
(claim (:chat/ui {:html any})
  {:the :xyz.chat/ui :cardinality :many})

(view (?p :chat/ui {:html ?view})
  (?p :page/channel ?c :page/channels ?channels)
  (?c :channel/name ?name :channel/lines ?lines)
  (?view = [:div {:class "chat-page"}
             [:ul {:class "chat-channels"} ?channels]
             [:section {:class "chat-channel-view"}
               [:h2 "#" ?name]
               [:ol {:class "chat-log" :style "height: 1000px; overflow-y: auto;"}
                 ?lines]
               [:form {:class "chat-post"}
                 [:input {:name "text"}]]]]))
