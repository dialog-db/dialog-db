; A chat: channels, the messages posted to each in the order of its log,
; the channel a page shows, and a window of a channel's log. The chat of
; `feat/chat-fixture` (edfb5937), which was written after sapling's chat,
; in the spelling agreed since: concepts, commands, rules and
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
(concept :channel/name :the xyz.chat.channel/name :as text)

; How many posts a channel has had.
(concept :channel/head :the xyz.chat.channel/head :as natural)

; The key of the newest entry of a channel's log.
(concept :channel/last :the xyz.chat.channel/last :as text)

; A channel's log: a message at each key, so a channel's messages sit
; side by side in key order. One message per key.
(concept :channel/log :the xyz.chat.channel.log :as {text entity})

; The channel a message was posted to.
(concept :message/channel :the xyz.chat.message/channel :as entity)

; Who posted it.
(concept :message/author :the xyz.chat.message/author :as entity)

; When. Shown, and orders nothing.
(concept :message/time :the xyz.chat.message/time :as natural)

; What it says.
(concept :message/text :the xyz.chat.message/text :as text)

; A person's name.
(concept :person/name :the xyz.chat.person/name :as text)

; The channel a page shows. Kept in `session:`: never committed, never
; synced.
(concept :page/channel :the xyz.chat.page/channel :as entity)

; A page's window: the keys of the log it shows, `from` included, `to`
; excluded. Kept in `session:` with the page.
(concept :window/from :the xyz.chat.window/from :as text)
(concept :window/to :the xyz.chat.window/to :as text)


; ---- Concepts ----

(concept :chat/channel :the xyz.chat/channel
  :as {:name text :head natural :last text})
; A channel, as one record.
(rule (deduce (?c :chat/channel {:name ?name :head ?head :last ?last}))
  (?c :channel/name ?name :channel/head ?head :channel/last ?last))

(concept :chat/message :the xyz.chat/message
  :as {:channel entity :author entity :time natural :text text})
; A message, as one record.
(rule (deduce (?m :chat/message {:channel ?c :author ?a :time ?t :text ?x}))
  (?m :message/channel ?c :message/author ?a :message/time ?t :message/text ?x))


; ---- Commands ----

; A post carries who posts and when: the notation reads no clock and no
; persona. A create and a post carry the key of the entry they make,
; `position`, as the todo list's create does.

; Creating a channel, with its name.
(concept :chat/create :the xyz.chat/create
  :as {:channel entity                      ; The channel.
       :name text                           ; Its name.
       :position text})                     ; The key of its first entry.

; Posting a message to a channel, from a page.
(concept :chat/post :the xyz.chat/post
  :as {:channel entity                      ; The channel.
       :text text                           ; What it says.
       :page entity                         ; The page it was posted from.
       :nonce text                          ; Keeps two posts of one text apart.
       :author entity                       ; Who posts it.
       :time natural                        ; When.
       :position text})                     ; The key of its entry.

; Opening a channel on a page.
(concept :chat/open :the xyz.chat/open :as {:page entity :channel entity})

; Moving a page's window to new keys.
(concept :chat/scroll :the xyz.chat/scroll :as {:page entity :from text :to text})


; ---- Rules ----

; CHANGED: the old fixture named a post's message in a derived rule,
; `xyz.chat.posted`, since `id` could name only the entity of its own
; rule's head. `entity-from` names an entity in any rule, so each rule
; derives the message itself, from what the old `id` took.

; A post makes its message. The page and the nonce keep two posts of one
; text apart.
(rule (_ :chat/post! {:channel ?c :text ?x :page ?p :nonce ?n :author ?a :time ?t})
  @name :chat/message

  ({:channel ?c :page ?p :nonce ?n :text ?x} entity-from ?m)
  (assert (?m :message/channel ?c :message/author ?a :message/time ?t :message/text ?x)))

; A post to a channel puts its message in the channel's log at the post's
; key, which is then the channel's newest, and counts it.
(rule (_ :chat/post! {:channel ?c :text ?x :page ?p :nonce ?n :position ?k})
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
(rule (_ :chat/create! {:channel ?c :name ?name :position ?k})
  @name :chat/create

  (unless (?c :channel/head _))
  ({:channel ?c :created ?name} entity-from ?m)
  (assert (?c :channel/name ?name :channel/head 0 :channel/last ?k))
  (assert (?c :channel/log {?k ?m}))
  (assert (?m :message/channel ?c :message/author chat:system :message/time 0
              :message/text "created")))

; Opening a channel shows it on the page.
(rule (_ :chat/open! {:page ?p :channel ?c})
  @name :chat/open

  (assert (?p :page/channel ?c :in :session)))

; Paging, held as facts: the window is facts on the page, in `session:`,
; and a concept and a view read it. A scroll is a command that moves the window, so
; it is a write.

; A scroll moves the window.
(rule (_ :chat/scroll! {:page ?p :from ?lo :to ?hi})
  @name :chat/scroll

  (assert (?p :window/from ?lo :in :session))
  (assert (?p :window/to ?hi :in :session)))


; ---- Views ----

; One message as a line, 20px high, as sapling draws it.
(concept :chat/line :the xyz.chat/line :as {:html any})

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

(concept :chat/visible :the xyz.chat/visible :as {:author text :key text :text text})
; The entries of the channel a page shows that its window holds: each
; key, who posted it and what it says. The window's bounds are facts on
; the page, in `session:`, which the premises read.
(rule (deduce (?p :chat/visible* {:key ?k :author ?name :text ?x}))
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
(concept :chat/transcript :the xyz.chat/transcript :as {:html any})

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
               ... (list [:li {:class "chat-line" :data-key ?k}
                      [:span {:class "chat-author"} ?author]
                      [:span {:class "chat-text"} ?x]] :by ?k)]]))

; CHANGED: the old fixture's second way to page, sapling's, asked one
; query once for each segment with that segment's keys as constants, so a
; scroll wrote nothing. Bounds the asker supplies, which no premise
; binds, went with `query` (2026-12-13): a concept's premises bind every
; member of its record. The window above is how a page is paged.
