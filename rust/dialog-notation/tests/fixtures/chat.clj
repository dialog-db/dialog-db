; A chat: channels, the messages posted to each in the order of its log,
; the channel a page shows, and a window of a channel's log. The chat of
; `feat/chat-fixture` (edfb5937), which was written after sapling's chat,
; in the spelling agreed since: claims, commands, effects and
; views (`tests/fixtures/grocery.clj`, `tests/fixtures/haiku-todo.clj`).
; `tests/chat.rs` runs it.
;
; What repeats a part of a view once per row, the channel list and the
; page that holds it and the log, is in `chat-list.clj`.
;
; A line starting `; CHANGED:` says where this document departs from the
; old one and why; a line starting `; WAITS:` says what the old one did
; that the agreed spelling has no form for yet.


; ---- Data ----

; A channel's name.
(claim (:channel/name text)
  {:the :xyz.chat.channel/name :cardinality :one})

; How many posts a channel has had.
(claim (:channel/head natural)
  {:the :xyz.chat.channel/head :cardinality :one})

; The key of the newest entry of a channel's log.
(claim (:channel/last text)
  {:the :xyz.chat.channel/last :cardinality :one})

; A channel's log: a message at each key, so a channel's messages sit
; side by side in key order. One message per key.
(claim (:channel/log {text entity})
  {:the :xyz.chat.channel.log :cardinality :one})

; The channel a message was posted to.
(claim (:message/channel entity)
  {:the :xyz.chat.message/channel :cardinality :one})

; Who posted it.
(claim (:message/author entity)
  {:the :xyz.chat.message/author :cardinality :one})

; When. Shown, and orders nothing.
(claim (:message/time natural)
  {:the :xyz.chat.message/time :cardinality :one})

; What it says.
(claim (:message/text text)
  {:the :xyz.chat.message/text :cardinality :one})

; A person's name.
(claim (:person/name text)
  {:the :xyz.chat.person/name :cardinality :one})

; The channel a page shows. Kept in `session:`: never committed, never
; synced.
(claim (:page/channel entity)
  {:the :xyz.chat.page/channel :cardinality :one})

; A page's window: the keys of the log it shows, `from` included, `to`
; excluded. Kept in `session:` with the page.
(claim (:window/from text)
  {:the :xyz.chat.window/from :cardinality :one})
(claim (:window/to text)
  {:the :xyz.chat.window/to :cardinality :one})


; ---- Concepts ----

(claim (:chat/channel {:name text :head natural :last text})
  {:the :xyz.chat/channel})
; A channel, as one record.
(concept (?c :chat/channel {:name ?name :head ?head :last ?last})
  (?c :channel/name ?name :channel/head ?head :channel/last ?last))

(claim (:chat/message {:channel entity :author entity :time natural :text text})
  {:the :xyz.chat/message})
; A message, as one record.
(concept (?m :chat/message {:channel ?c :author ?a :time ?t :text ?x})
  (?m :message/channel ?c :message/author ?a :message/time ?t :message/text ?x))


; ---- Commands ----

; A post carries who posts and when: the notation reads no clock and no
; persona. A create and a post carry the key of the entry they make,
; `position`, as the todo list's create does.

; Creating a channel, with its name.
(claim (:chat/create {:channel entity      ; The channel.
                        :name text           ; Its name.
                        :position text})     ; The key of its first entry.
  {:the :xyz.chat/create})

; Posting a message to a channel, from a page.
(claim (:chat/post {:channel entity        ; The channel.
                      :text text             ; What it says.
                      :page entity           ; The page it was posted from.
                      :nonce text            ; Keeps two posts of one text apart.
                      :author entity         ; Who posts it.
                      :time natural          ; When.
                      :position text})       ; The key of its entry.
  {:the :xyz.chat/post})

; Opening a channel on a page.
(claim (:chat/open {:page entity :channel entity})
  {:the :xyz.chat/open})

; Moving a page's window to new keys.
(claim (:chat/scroll {:page entity :from text :to text})
  {:the :xyz.chat/scroll})


; ---- Rules ----

; CHANGED: the old fixture named a post's message in a derived rule,
; `xyz.chat.posted`, since `id` could name only the entity of its own
; rule's head. `entity-from` names an entity in any rule, so each rule
; derives the message itself, from what the old `id` took.

; A post makes its message. The page and the nonce keep two posts of one
; text apart.
(effect (_ :chat/post! {:channel ?c :text ?x :page ?p :nonce ?n :author ?a :time ?t})
  @name :chat/message

  ({:channel ?c :page ?p :nonce ?n :text ?x} entity-from ?m)
  (assert (?m :message/channel ?c :message/author ?a :message/time ?t :message/text ?x)))

; A post to a channel puts its message in the channel's log at the post's
; key, which is then the channel's newest, and counts it.
(effect (_ :chat/post! {:channel ?c :text ?x :page ?p :nonce ?n :position ?k})
  @name :chat/entry

  (?c :channel/head ?head)
  ({:of ?head :with 1} math-sum ?next)
  ({:channel ?c :page ?p :nonce ?n :text ?x} entity-from ?m)
  (assert (?c :channel/log {?k ?m}))
  (assert (?c :channel/last ?k))
  (assert (?c :channel/head ?next)))

; CHANGED: the system message's author and text are not sapling's, which
; the old fixture could not read: `chat:system` and "created" stand in, as
; they did there.

; Creating a channel that has no count yet names it, counts nothing, and
; posts the system's message first in its log.
(effect (_ :chat/create! {:channel ?c :name ?name :position ?k})
  @name :chat/create

  (unless (?c :channel/head _))
  ({:channel ?c :created ?name} entity-from ?m)
  (assert (?c :channel/name ?name :channel/head 0 :channel/last ?k))
  (assert (?c :channel/log {?k ?m}))
  (assert (?m :message/channel ?c :message/author chat:system :message/time 0
              :message/text "created")))

; Opening a channel shows it on the page.
(effect (_ :chat/open! {:page ?p :channel ?c})
  @name :chat/open

  (assert (?p :page/channel ?c :in :session)))

; Paging, held as facts: the window is facts on the page, in `session:`,
; and a concept and a view read it. A scroll is a command that moves the window, so
; it is a write.

; A scroll moves the window.
(effect (_ :chat/scroll! {:page ?p :from ?lo :to ?hi})
  @name :chat/scroll

  (assert (?p :window/from ?lo :in :session))
  (assert (?p :window/to ?hi :in :session)))


; ---- Views ----

; One message as a line, 20px high, as sapling draws it.
(claim (:chat/line {:html any})
  {:the :xyz.chat/line})

(view/html (?m :chat/line ?view)
  (?m :message/author ?a :message/text ?x)
  (?a :person/name ?name)
  (?view = [:li {:class "chat-line" :style "height: 20px;"}
             [:span {:class "chat-author"} ?name]
             [:span {:class "chat-text"} ?x]]))

; ---- Concepts of the page ----

; CHANGED: the old line of a page's window was a query of markup, one
; row a line; here the rows are records, a concept of many a page, and
; one page holds them.

(claim (:chat/visible* {:author text :key text :text text}) :xyz.chat/visible)
; The entries of the channel a page shows that its window holds: each
; key, who posted it and what it says. The window's bounds are facts on
; the page, in `session:`, which the premises read.
(concept (?p :chat/visible* {:key ?k :author ?name :text ?x})
  (?p :page/channel ?c :in :session)
  (?p :window/from ?lo :in :session)
  (?p :window/to ?hi :in :session)
  (?c :channel/log {?k ?m})
  (?lo <= ?k)
  (?k < ?hi)
  (?m :message/author ?a :message/text ?x)
  (?a :person/name ?name))

;
; CHANGED: the transcript was a query that read `:chat/visible` and
; bound its markup by `:html/render`. It is a view that reads the window
; and the log itself.

; The channel a page shows, its name and the lines its window holds, in
; key order.
(claim (:chat/transcript {:html any})
  {:the :xyz.chat/transcript})

(view/html (?p :chat/transcript ?view)
  (?p :page/channel ?c :in :session)
  (?p :window/from ?lo :in :session)
  (?p :window/to ?hi :in :session)
  (?c :channel/name ?name)
  (?c :channel/log {?k ?m})
  (?lo <= ?k)
  (?k < ?hi)
  (?m :message/author ?a :message/text ?x)
  (?a :person/name ?author)
  (?view = [:section {:class "chat-channel-view"}
             [:h2 "#" ?name]
             [:ol {:class "chat-log"}
               ... {?k [:li {:class "chat-line" :data-key ?k}
                      [:span {:class "chat-author"} ?author]
                      [:span {:class "chat-text"} ?x]]}]]))

; CHANGED: the old fixture's second way to page, sapling's, asked one
; query once for each segment with that segment's keys as constants, so a
; scroll wrote nothing. Bounds the asker supplies, which no premise
; binds, went with `query` (2026-12-13): a concept's premises bind every
; member of its record. The window above is how a page is paged.
