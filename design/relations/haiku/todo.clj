; 2026-12-07: a command is declared with `command`, sent by its name and
; its payload, and received as an ordinary fact whose subject is the
; invocation, bound or `_`. See design/stored-definitions/journal.md,
; 2026-12-07.
; 2026-12-06: commands claimed with no subject, sent by asserting them and
; received by reading them; `:perform!`, `:invoke!` and the library rule
; removed; the standard library is under `dialog.`; claims of
; `:site/param` and `:html/render` added. See
; design/stored-definitions/journal.md, 2026-12-06, "the check-in after
; the first night". This file is the notation branch's fixture
; rust/dialog-notation/tests/fixtures/haiku-todo.clj, and that branch
; accepts every form of it.

; A todo list, written in the relation notation as sketched on 2026-12-04.
; Read it with guide.md, beside this file.


; ---- Standard library: what every space has ----

; How a command ended. Transient.
(claim (entity :command/status [:done :failed])
  {:the :dialog.command/status :cardinality :one :in :control})

; The path a page answers.
(claim (entity :route/path text)
  {:the :dialog.route/path :cardinality :one})

; What the part of a page's path named in braces captured, by its name.
(claim (entity :site/param {keyword any})
  {:the :dialog.site/param :cardinality :one})

; Markup: what a page or a view shows. A query binds it, and nothing
; stores it.
(claim (entity :html/render any)
  {:the :dialog.html/render :cardinality :one})


; ---- Data ----

; What has to be done.
(claim (entity :todo/title text)
  {:the :app.todo/title :cardinality :one})

; Whether it is still to do.
(claim (entity :todo/status [:todo :done])
  {:the :app.todo/status :cardinality :one})

; When it is due. Not every todo has one.
(claim (entity :todo/due text)
  {:the :app.todo/due :cardinality :one})

; Labels. A todo can have several.
(claim (entity :todo/tag text)
  {:the :app.todo/tag :cardinality :many})

; A list's todos, each at a position. One todo per position: putting
; another at the same position replaces it.
(claim (entity :list/item {text entity})
  {:the :app.list/item :cardinality :one})

; A list's name.
(claim (entity :list/name text)
  {:the :app.list/name :cardinality :one})


; ---- Queries ----

; A todo as one record, with all its tags. The due date is left out when
; there is none.
(query (?todo :todo/card {:title ?title :status ?status :due (option ?due) :tags (distinct ?tags)})
  (?todo :todo/title ?title
         :todo/status ?status
         :todo/due (option ?due)
         :todo/tag (distinct ?tags)))

; The todos still to do.
(query (?todo :todo/open {:title ?title})
  (?todo :todo/title ?title :todo/status :todo))

; The todos of a list, with where each sits.
(query (?list :list/entry {:position ?position :todo ?todo :title ?title})
  (?list :list/item {?position ?todo})
  (?todo :todo/title ?title))

; How many todos of a list are still to do.
(query (?list :list/remaining ?count)
  (?list :list/item {_ ?todo})
  (?todo :todo/status :todo)
  (?count count ?todo))


; ---- Commands ----
;
; A command is declared with `command`, a claim of facts kept in the
; control layer. Sending one, `(:todo/create {…})`, its name and its
; payload, writes its fact of the invocation, an entity derived from the
; relation and the payload. A rule's premise reads what was delivered as
; any fact, binding the invocation to work under it or writing `_` where
; it needs none.

; Add a todo to a list.
(command (:todo/create {:list entity       ; The list it goes on.
                        :title text        ; What has to be done.
                        :position text})   ; Where in the list.
  {:the :app.todo/create})

; Makes a new todo and puts it on the list. The todo is derived from the
; invocation, so sending the same command again makes the same todo.
(assert* [(?todo :todo/title ?title :todo/status :todo)
          (?list :list/item {?position ?todo})
          (?task :command/status :done)]
  :name :todo/add

  (?task :todo/create {:list ?list :title ?title :position ?position})
  ({:todo ?task} entity/from ?todo))

; Mark a todo done.
(command (:todo/complete {:todo entity})   ; The todo.
  {:the :app.todo/complete})

; No receipt is wanted, so the rule does not bind the invocation.
(assert (?todo :todo/status :done)
  :name :todo/mark-done

  (_ :todo/complete {:todo ?todo}))

; Rename a todo.
(command (:todo/rename {:todo entity       ; The todo.
                        :title text})      ; Its new title.
  {:the :app.todo/rename})

(assert* [(?todo :todo/title ?title)
          (?task :command/status :done)]
  :name :todo/retitle

  (?task :todo/rename {:todo ?todo :title ?title}))


; ---- Pages ----

; A list and its todos.
(query (?site :list/page ?view)
  :route/path "/lists/{list}"
  (?site :site/param {:list ?list})
  (?list :list/name ?name)
  (?list :list/remaining ?count)
  (?list :list/entry {:todo ?todo :title ?title})
  (?view :html/render
    [:section
      [:h1 ?name]
      [:p ?count " to do"]
      [:ul (... [:li [:a {:href (str "/todos/" ?todo)} ?title]])]]))

; One todo.
(query (?site :todo/page ?view)
  :route/path "/todos/{todo}"
  (?site :site/param {:todo ?todo})
  (?todo :todo/card {:title ?title :status ?status})
  (?view :html/render
    [:article
      [:h1 ?title]
      [:p ?status]
      [:button {:onclick (:todo/complete {:todo ?todo})} "Done"]]))


; ---- Data to start with ----

(assert (list:home :list/name "Home"))

(assert (:todo/create {:list list:home :title "Buy milk" :position "a"}))
(assert (:todo/create {:list list:home :title "Call the plumber" :position "b"}))
