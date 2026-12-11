; A chat: channels, the messages posted to each in the order of its log,
; the channel a page shows, and a window of a channel's log. The chat of
; `feat/chat-fixture` (edfb5937), which was written after sapling's chat,
; in the spelling agreed since: claims, commands, short-form rules and
; views (`tests/fixtures/grocery.clj`, `tests/fixtures/haiku-todo.clj`).
; `tests/chat.rs` runs it.
;
; What repeats a part of a view once per row, the channel list and the
; page that holds it and the log, is in `chat-list.clj`: a stored list is
; a fold, which this branch does not store.
;
; A line starting `; CHANGED:` says where this document departs from the
; old one and why; a line starting `; WAITS:` says what the old one did
; that the agreed spelling has no form for yet.


; ---- Standard library ----

; Markup a query binds. Nothing stores it.
(claim (:html/render any)
  {:the :dialog.html/render :cardinality :one})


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
  {:the :xyz.chat.channel/log :cardinality :one})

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
  {:the :xyz.chat.page/channel :cardinality :one :in :session})

; A page's window: the keys of the log it shows, `from` included, `to`
; excluded. Kept in `session:` with the page.
(claim (:window/from text)
  {:the :xyz.chat.window/from :cardinality :one :in :session})
(claim (:window/to text)
  {:the :xyz.chat.window/to :cardinality :one :in :session})


; ---- Concepts ----

; A channel, as one record.
(claim (:chat/channel {:name text :head natural :last text})
  {:the :xyz.chat/channel :cardinality :many})

(concept (?c :chat/channel {:name ?name :head ?head :last ?last})
  (?c :channel/name ?name :channel/head ?head :channel/last ?last))

; A message, as one record.
(claim (:chat/message {:channel entity :author entity :time natural :text text})
  {:the :xyz.chat/message :cardinality :many})

(concept (?m :chat/message {:channel ?c :author ?a :time ?t :text ?x})
  (?m :message/channel ?c :message/author ?a :message/time ?t :message/text ?x))


; ---- Commands ----

; A post carries who posts and when, as the old one did: the notation
; reads no clock and no persona.
; CHANGED: a create and a post carry the key of the entry they make,
; `position`, as the todo list's create does. The old fixture derived it,
; after the channel's newest key, with `(dialog/position ?m after: ?last
; before: "" is: ?k)`.
; WAITS: a formula of the agreed spelling that derives a position between
; two keys. `dialog/position` is a formula of the older spelling alone
; (`src/compile.rs`); the formulas a rule of the agreed spelling may apply
; are `entity/from`, the constraints and Dialog-DB's
; (`src/phase/resolve.rs`, `formula`).

; Creating a channel, with its name.
(command (:chat/create {:channel entity      ; The channel.
                        :name text           ; Its name.
                        :position text})     ; The key of its first entry.
  {:the :xyz.chat/create})

; CHANGED: what a post says is its `:body`, where the old post said
; `text:`. A send whose payload has a member named as a type word,
; `(:chat/post {:text "hi" …})`, is refused against its own command
; (`it_sends_a_command_whose_member_is_named_as_a_type_word`,
; `tests/chat.rs`).

; Posting a message to a channel, from a page.
(command (:chat/post {:channel entity        ; The channel.
                      :body text             ; What it says.
                      :page entity           ; The page it was posted from.
                      :nonce text            ; Keeps two posts of one text apart.
                      :author entity         ; Who posts it.
                      :time natural          ; When.
                      :position text})       ; The key of its entry.
  {:the :xyz.chat/post})

; Opening a channel on a page.
(command (:chat/open {:page entity :channel entity})
  {:the :xyz.chat/open})

; Moving a page's window to new keys.
(command (:chat/scroll {:page entity :from text :to text})
  {:the :xyz.chat/scroll})


; ---- Rules ----

; CHANGED: the old fixture named a post's message in a derived rule,
; `xyz.chat.posted`, since `id` could name only the entity of its own
; rule's head. `entity/from` names an entity in any rule, so each rule
; derives the message itself, from what the old `id` took.

; A post makes its message. The page and the nonce keep two posts of one
; text apart.
(assert (?m :message/channel ?c :message/author ?a :message/time ?t :message/text ?x)
  :name :chat/message

  (_ :chat/post {:channel ?c :body ?x :page ?p :nonce ?n :author ?a :time ?t})
  ({:channel ?c :page ?p :nonce ?n :text ?x} entity/from ?m))

; A post to a channel puts its message in the channel's log at the post's
; key, which is then the channel's newest, and counts it.
(assert* [(?c :channel/log {?k ?m})
          (?c :channel/last ?k)
          (?c :channel/head ?next)]
  :name :chat/entry

  (_ :chat/post {:channel ?c :body ?x :page ?p :nonce ?n :position ?k})
  (?c :channel/head ?head)
  ({:of ?head :with 1} math/sum ?next)
  ({:channel ?c :page ?p :nonce ?n :text ?x} entity/from ?m))

; CHANGED: the system message's author and text are not sapling's, which
; the old fixture could not read: `chat:system` and "created" stand in, as
; they did there.

; Creating a channel that has no count yet names it, counts nothing, and
; posts the system's message first in its log.
(assert* [(?c :channel/name ?name :channel/head 0 :channel/last ?k)
          (?c :channel/log {?k ?m})
          (?m :message/channel ?c :message/author chat:system :message/time 0
              :message/text "created")]
  :name :chat/create

  (_ :chat/create {:channel ?c :name ?name :position ?k})
  (unless (?c :channel/head _))
  ({:channel ?c :created ?name} entity/from ?m))

; Opening a channel shows it on the page.
(assert (?p :page/channel ?c)
  :name :chat/open

  (_ :chat/open {:page ?p :channel ?c}))

; Paging, held as facts: the window is facts on the page, in `session:`,
; and a query reads it. A scroll is a command that moves the window, so
; it is a write.

; A scroll moves the window.
(assert (?p :window/from ?lo :window/to ?hi)
  :name :chat/scroll

  (_ :chat/scroll {:page ?p :from ?lo :to ?hi}))


; ---- Views ----

; One message as a line, 20px high, as sapling draws it.
(claim (:chat/line {:html any})
  {:the :xyz.chat/line :cardinality :many})

(view (?m :chat/line {:html ?view})
  (?m :message/author ?a :message/text ?x)
  (?a :person/name ?name)
  (?view = [:li {:class "chat-line" :style "height: 20px;"}
             [:span {:class "chat-author"} ?name]
             [:span {:class "chat-text"} ?x]]))

; CHANGED: the old channel item read the page to open the channel on from
; `.currentTarget.dataset.page`, which no element of the list set. A
; handler holds only what its row binds (`design/views/event-bindings.md`,
; §2: "say the row's variable"), so an item is of a page, and the page is
; its subject.

; A channel in a page's list of channels: `#name` and its count, and a
; click opens it on the page.
(claim (:chat/channel-item {:channel entity :html any})
  {:the :xyz.chat/channel-item :cardinality :many})

(view (?p :chat/channel-item {:channel ?c :html ?view})
  (?p :page/channel _)
  (?c :channel/name ?name :channel/head ?head)
  (?view = [:li {:class "chat-channel"}
             [:a {:onclick (:chat/open {:page ?p :channel ?c})} "#" ?name]
             [:span {:class "chat-count"} ?head]]))


; ---- Queries ----

; CHANGED: the old line of a page's window was a query of markup, one
; row a line; here the rows are records and one page holds them.

; The entries of the channel a page shows that its window holds: each
; key, who posted it and what it says.
(query (?p :chat/visible {:key ?k :author ?name :text ?x})
  (?p :page/channel ?c :window/from ?lo :window/to ?hi)
  (?c :channel/log {?k ?m})
  (?lo <= ?k)
  (?k < ?hi)
  (?m :message/author ?a :message/text ?x)
  (?a :person/name ?name))

; The channel a page shows, its name and the lines its window holds, in
; key order.
(query (?p :chat/transcript ?view)
  (?p :page/channel ?c)
  (?c :channel/name ?name)
  (?p :chat/visible {:key ?k :author ?author :text ?x})
  (?view :html/render
    [:section {:class "chat-channel-view"}
      [:h2 "#" ?name]
      [:ol {:class "chat-log"}
        (... [:li {:class "chat-line" :data-key ?k}
               [:span {:class "chat-author"} ?author]
               [:span {:class "chat-text"} ?x]])]]))

; WAITS: the old fixture's second way to page, sapling's: one query asked
; once for each segment with that segment's keys as constants,
; `(select (chat/span channel:general from: "…" to: "…" is: ?s))`, so a
; scroll writes nothing. A query of the agreed spelling has no place for
; a parameter: its head is one relation of one subject, and a member of
; its record that no premise binds is refused when it is asked.
