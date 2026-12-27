; A todo list, written in the relation notation as sketched on 2026-12-04.
; It runs: `dialog-notation` reads every form here through its phases
; (`tests/relations.rs`, `tests/pages.rs`). Read it with guide.md.


; ---- Standard library: what every space has ----

; How a command ended. Transient.
(claim (:command/status [:done :failed])
  {:the :dialog.command/status :cardinality :one})

; The path a page answers.
(claim (:route/path text)
  {:the :dialog.route/path :cardinality :one})

; What the part of a page's path named in braces captured, by its name.
(claim (:site/param {keyword any})
  {:the :dialog.site.param :cardinality :one})


; ---- Data ----

; What has to be done.
(claim (:todo/title text)
  {:the :app.todo/title :cardinality :one})

; Whether it is still to do.
(claim (:todo/status [:todo :done])
  {:the :app.todo/status :cardinality :one})

; When it is due. Not every todo has one.
(claim (:todo/due text)
  {:the :app.todo/due :cardinality :one})

; Labels. A todo can have several.
(claim (:todo/tag* text)
  {:the :app.todo/tag :cardinality :many})

; A list's todos, each at a position. One todo per position: putting
; another at the same position replaces it.
(claim (:list/item {text entity})
  {:the :app.list.item :cardinality :one})

; A list's name.
(claim (:list/name text)
  {:the :app.list/name :cardinality :one})


; ---- Concepts ----

(claim (:todo/card {:due (option text) :status [:done :todo] :tags any :title text})
  {:the :app.todo/card})
; A todo as one record, with all its tags. The due date is left out when
; there is none.
(concept (?todo :todo/card {:title ?title :status ?status :due (option ?due) :tags (distinct ?tags)})
  (?todo :todo/title ?title
         :todo/status ?status
         :todo/due (option ?due))
  (?todo :todo/tag* ?tags))

(claim (:todo/open {:title text})
  {:the :app.todo/open})
; The todos still to do.
(concept (?todo :todo/open {:title ?title})
  (?todo :todo/title ?title :todo/status :todo))

(claim (:list/entry* {:position text :title text :todo entity})
  {:the :app.list/entry})
; The todos of a list, with where each sits.
(concept (?list :list/entry* {:position ?position :todo ?todo :title ?title})
  (?list :list/item {?position ?todo})
  (?todo :todo/title ?title))

(claim (:list/remaining {:count any})
  {:the :app.list/remaining})
; How many todos of a list are still to do.
(concept (?list :list/remaining {:count (count ?todo)})
  (?list :list/item {_ _})
  (?list :list/item {_ ?todo})
  (?todo :todo/status :todo))


; ---- Commands ----
;
; A command is declared with `command`, a claim of facts kept in the
; channel. Sending one, `(:todo/create! {…})`, its name and its
; payload, writes its fact of the invocation, an entity derived from the
; relation and the payload. A rule's premise reads what was delivered as
; any fact, binding the invocation to work under it or writing `_` where
; it needs none.

; Add a todo to a list.
(claim (:todo/create {:list entity       ; The list it goes on.
                        :title text        ; What has to be done.
                        :position text})   ; Where in the list.
  {:the :app.todo/create})

; Makes a new todo and puts it on the list. The todo is derived from the
; invocation, so sending the same command again makes the same todo.
(effect (?task :todo/create! {:list ?list :title ?title :position ?position})
  @name :todo/add

  ({:todo ?task} entity-from ?todo)
  (assert (?todo :todo/title ?title :todo/status :todo))
  (assert (?list :list/item {?position ?todo}))
  (assert (?task :command/status! :done)))

; Mark a todo done.
(claim (:todo/complete {:todo entity})   ; The todo.
  {:the :app.todo/complete})

; No receipt is wanted, so the rule does not bind the invocation.
(effect (_ :todo/complete! {:todo ?todo})
  @name :todo/mark-done

  (assert (?todo :todo/status :done)))

; Rename a todo.
(claim (:todo/rename {:todo entity       ; The todo.
                        :title text})      ; Its new title.
  {:the :app.todo/rename})

(effect (?task :todo/rename! {:todo ?todo :title ?title})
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
(claim (:list/page {:html any})
  {:the :app.list/page})

(view/html (?list :list/page ?view)
  (?list :list/name ?name)
  (?list :list/item {?position ?todo})
  (?todo :todo/title ?title)
  (?view = [:section
             [:h1 ?name]
             [:ul ... {?position [:li [:a {:href ["/todos/" ?todo]} ?title]]}]]))

; One todo, and a button that marks it done.
(claim (:todo/page {:html any})
  {:the :app.todo/page})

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
