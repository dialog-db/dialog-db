; A todo list, written in the relation notation as sketched on 2026-12-04.
; It runs: `dialog-notation` reads every form here through its phases
; (`tests/relations.rs`, `tests/pages.rs`). Read it with guide.md.


; ---- Standard library: what every space has ----

; How a command ended. Transient.
(concept :command/status :the dialog.command/status :as #[:done :failed])

; The path a page answers.
(concept :route/path :the dialog.route/path :as text)

; What the part of a page's path named in braces captured, by its name.
(concept :site/param :the dialog.site.param :as {keyword any})


; ---- Data ----

; What has to be done.
(concept :todo/title :the app.todo/title :as text)

; Whether it is still to do.
(concept :todo/status :the app.todo/status :as #[:todo :done])

; When it is due. Not every todo has one.
(concept :todo/due :the app.todo/due :as text)

; Labels. A todo can have several.
(concept :todo/tag :the app.todo/tag :as text)

; A list's todos, each at a position. One todo per position: putting
; another at the same position replaces it.
(concept :list/item :the app.list.item :as {text entity})

; A list's name.
(concept :list/name :the app.list/name :as text)


; ---- Concepts ----

(concept :todo/card :the app.todo/card
  :as {:due (option text) :status #[:done :todo] :tags any :title text})
; A todo as one record, with all its tags. The due date is left out when
; there is none.
(rule (deduce (?todo :todo/card {:title ?title :status ?status :due (option ?due) :tags (distinct ?tags)}))
  (?todo :todo/title ?title
         :todo/status ?status
         :todo/due (option ?due))
  (?todo :todo/tag* ?tags))

(concept :todo/open :the app.todo/open :as {:title text})
; The todos still to do.
(rule (deduce (?todo :todo/open {:title ?title}))
  (?todo :todo/title ?title :todo/status :todo))

(concept :list/entry :the app.list/entry
  :as {:position text :title text :todo entity})
; The todos of a list, with where each sits.
(rule (deduce (?list :list/entry* {:position ?position :todo ?todo :title ?title}))
  (?list :list/item {?position ?todo})
  (?todo :todo/title ?title))

(concept :list/remaining :the app.list/remaining :as {:count any})
; How many todos of a list are still to do.
(rule (deduce (?list :list/remaining {:count (count ?todo)}))
  (?list :list/item {_ _})
  (?list :list/item {_ ?todo})
  (?todo :todo/status :todo))


; ---- Commands ----
;
; A command is declared with `concept`, its facts kept in the
; channel. Sending one, `(:todo/create! {…})`, its name and its
; payload, writes its fact of the invocation, an entity derived from the
; relation and the payload. A rule's premise reads what was delivered as
; any fact, binding the invocation to work under it or writing `_` where
; it needs none.

; Add a todo to a list.
(concept :todo/create :the app.todo/create
  :as {:list entity                         ; The list it goes on.
       :title text                          ; What has to be done.
       :position text})                     ; Where in the list.

; Makes a new todo and puts it on the list. The todo is derived from the
; invocation, so sending the same command again makes the same todo.
(rule (?task :todo/create! {:list ?list :title ?title :position ?position})
  @name :todo/add

  ({:todo ?task} entity-from ?todo)
  (assert (?todo :todo/title ?title :todo/status :todo))
  (assert (?list :list/item {?position ?todo}))
  (assert (?task :command/status! :done)))

; Mark a todo done.
(concept :todo/complete :the app.todo/complete
  :as {:todo entity})                       ; The todo.

; No receipt is wanted, so the rule does not bind the invocation.
(rule (_ :todo/complete! {:todo ?todo})
  @name :todo/mark-done

  (assert (?todo :todo/status :done)))

; Rename a todo.
(concept :todo/rename :the app.todo/rename
  :as {:todo entity                         ; The todo.
       :title text})                        ; Its new title.

(rule (?task :todo/rename! {:todo ?todo :title ?title})
  @name :todo/retitle

  (assert (?todo :todo/title ?title))
  (assert (?task :command/status! :done)))


; ---- Pages ----
;
; A page is a view: the markup of a subject, kept as the shape of its
; value. A view reads facts and the rules that derive them, and each
; page reads what it shows itself.

; A list and its todos, in the order of their positions, each a link to
; its page.
(concept :list/page :the app.list/page :as {:html any})

(view/html (?list :list/page ?view)
  (?list :list/name ?name)
  (?list :list/item {?position ?todo})
  (?todo :todo/title ?title)
  (?view = [:section
             [:h1 ?name]
             [:ul ... (list [:li [:a {:href ["/todos/" ?todo]} ?title]] :by ?position)]]))

; One todo, and a button that marks it done.
(concept :todo/page :the app.todo/page :as {:html any})

(view/html (?todo :todo/page ?view)
  (?todo :todo/title ?title :todo/status ?status)
  (?view = [:article
             [:h1 ?title]
             [:p ?status]
             [:button {:onclick (:todo/complete! {:todo ?todo})} "Done"]]))


; ---- Data to start with ----

(assert (list:home :list/name "Home"))

(assert (:todo/create! {:list list:home :title "Buy milk" :position "a"}))
(assert (:todo/create! {:list list:home :title "Call the plumber" :position "b"}))
