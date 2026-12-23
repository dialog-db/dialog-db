; `chat.clj` with its window held as four facts, its ends as numbers and
; as keys, so a scroll changes four: for the comparison of #1352 alone.

; The chat of `dialog-notation/tests/fixtures/chat.clj`, for a prototype
; of steady scrolling (#1352). Its data, commands and effects are the
; same; what differs is the window and the page.
;
; A log is keyed by the post counter, as text of a fixed width: the `n`th
; entry is at `n` and `1000000 + n` written out, since a key starts with
; a letter. So the rows before a window are
; its first number, and nothing is counted.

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

; A page's window: the numbers of the rows it shows, `from` included,
; `to` excluded, and the keys they stand at. In `session:` with the page.
(claim (:window/from natural)
  {:the :xyz.chat.window/from :cardinality :one})
(claim (:window/to natural)
  {:the :xyz.chat.window/to :cardinality :one})
(claim (:window/low text)
  {:the :xyz.chat.window/low :cardinality :one})
(claim (:window/high text)
  {:the :xyz.chat.window/high :cardinality :one})

; The picture a message holds, by the number the page knows it by, or
; "" for none.
(claim (:message/picture text)
  {:the :xyz.chat.message/picture :cardinality :one})


; ---- Concepts ----

; A channel, as one record.
(claim (:chat/channel {:name text :head natural :last text})
  {:the :xyz.chat/channel})

(concept (?c :chat/channel {:name ?name :head ?head :last ?last})
  (?c :channel/name ?name :channel/head ?head :channel/last ?last))

; A message, as one record.
(claim (:chat/message {:channel entity :author entity :time natural :text text})
  {:the :xyz.chat/message})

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

; Moving a page's window: the numbers of the rows it shows, `from`
; included, `to` excluded, as the scroll box asks for them.
(claim (:chat/scroll {:page entity :from natural :to natural})
  {:the :xyz.chat/scroll})


; ---- Rules ----

; CHANGED: the old fixture named a post's message in a derived rule,
; `xyz.chat.posted`, since `id` could name only the entity of its own
; rule's head. `entity/from` names an entity in any rule, so each rule
; derives the message itself, from what the old `id` took.

; A post makes its message. The page and the nonce keep two posts of one
; text apart.
(effect (_ :chat/post! {:channel ?c :text ?x :page ?p :nonce ?n :author ?a :time ?t})
  :name :chat/message

  ({:channel ?c :page ?p :nonce ?n :text ?x} entity/from ?m)
  (assert (?m :message/channel ?c :message/author ?a :message/time ?t :message/text ?x)))

; A post to a channel puts its message in the channel's log at the post's
; key, which is then the channel's newest, and counts it.
(effect (_ :chat/post! {:channel ?c :text ?x :page ?p :nonce ?n :position ?k})
  :name :chat/entry

  (?c :channel/head ?head)
  ({:of ?head :with 1} math/sum ?next)
  ({:channel ?c :page ?p :nonce ?n :text ?x} entity/from ?m)
  (assert (?c :channel/log {?k ?m}))
  (assert (?c :channel/last ?k))
  (assert (?c :channel/head ?next)))

; CHANGED: the system message's author and text are not sapling's, which
; the old fixture could not read: `chat:system` and "created" stand in, as
; they did there.

; Creating a channel that has no count yet names it, counts nothing, and
; posts the system's message first in its log.
(effect (_ :chat/create! {:channel ?c :name ?name :position ?k})
  :name :chat/create

  (unless (?c :channel/head _))
  ({:channel ?c :created ?name} entity/from ?m)
  (assert (?c :channel/name ?name :channel/head 0 :channel/last ?k))
  (assert (?c :channel/log {?k ?m}))
  (assert (?m :message/channel ?c :message/author chat:system :message/time 0
              :message/text "created")))

; Opening a channel shows it on the page.
(effect (_ :chat/open! {:page ?p :channel ?c})
  :name :chat/open

  (assert (?p :page/channel ?c :in :session)))

; A scroll moves the window, and works out the keys at its ends.
(effect (_ :chat/scroll! {:page ?p :from ?from :to ?to})
  :name :chat/scroll

  ({:of ?from :with 1000000} math/sum ?first)
  ({:of ?to :with 1000000} math/sum ?past)
  ({:value ?first} text/from ?first-text)
  ({:value ?past} text/from ?past-text)
  ({:first "n" :second ?first-text} text/concatenate ?low)
  ({:first "n" :second ?past-text} text/concatenate ?high)
  (assert (?p :window/from ?from :in :session))
  (assert (?p :window/to ?to :in :session))
  (assert (?p :window/low ?low :in :session))
  (assert (?p :window/high ?high :in :session)))


; ---- Views ----

; The page: the open channel's name, and the rows its window holds in a
; box that keeps them still. The box is told how many rows stand before
; the window and after it, and says which rows it wants.
(claim (:chat/transcript {:html any})
  {:the :xyz.chat/transcript})

(view/html (?p :chat/transcript ?view)
  (?p :page/channel ?c :in :session)
  (?p :window/from ?from :in :session)
  (?p :window/to ?to :in :session)
  (?p :window/low ?low :in :session)
  (?p :window/high ?high :in :session)
  (?c :channel/name ?name)
  (?c :channel/head ?head)
  ({:of ?head :subtract ?to} math/difference ?after)
  (?c :channel/log {?k ?m})
  (?low <= ?k)
  (?k < ?high)
  (?m :message/author ?a :message/text ?x :message/picture ?picture)
  (?a :person/name ?author)
  (?view = [:section {:class "chat"}
             [:h2 "#" ?name]
             [:steady-scroll {:before ?from :after ?after :of ?name :follow "true"
                              :onwindow (:chat/scroll! {:page ?p
                                                        :from .detail.from
                                                        :to .detail.to})}
               ... {?k [:div {:class "row" :data-key ?k}
                      [:b ?author]
                      [:span ?x]
                      [:late-picture {:of ?picture}]]}]]))

(select (page:1 :chat/transcript {:html ?h}))
