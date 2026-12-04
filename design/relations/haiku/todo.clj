; A todo list, written in the relation notation as sketched on 2026-12-04.
; Nothing here runs: no implementation reads this notation yet. Read it
; with guide.md, beside this file.


; ---- Standard library: what every space has ----

; A command being performed: one entry per command name, holding the
; payload it was invoked with. Transient.
(claim (entity :perform! {keyword any})
  {:the :tonk.command/perform :cardinality :many :in :control})

; How a command ended. Transient.
(claim (entity :command/status [:done :failed])
  {:the :tonk.command/status :cardinality :one :in :control})

; Every invocation becomes a task. The task is an entity derived from the
; command's name and its payload, so the same invocation is the same task.
(assert (?task :perform! {?name ?payload})
  :name :command/perform

  (:invoke! ?name ?payload)
  ({?name ?payload} entity/from ?task))

; Words the command palette knows a command by.
(claim (entity :palette/verb text)
  {:the :tonk.palette/verb :cardinality :many})

; The grammatical slot each member of a command's payload fills.
(claim (entity :palette/role {keyword [:object :goal :source]})
  {:the :tonk.palette/role :cardinality :one})

; The path a page answers.
(claim (entity :route/path text)
  {:the :tonk.route/path :cardinality :one})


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

; A todo as one record. The due date is left out when there is none.
(query (?todo :todo/card {:title ?title :status ?status :due ?due})
  (?todo :todo/title ?title
         :todo/status ?status
         :todo/due (option ?due)))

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

; Add a todo to a list.
(claim (:invoke! :todo/create {:list entity       ; The list it goes on.
                               :title text        ; What has to be done.
                               :position text})   ; Where in the list.
  :palette/verb ["add" "new todo"]
  :palette/role {:title :object :list :goal}
  {:the :app.todo/create :cardinality :many :in :control})

; The todo is derived from the task, so performing the same task again
; makes the same todo and changes nothing.
(assert* [(?todo :todo/title ?title :todo/status :todo)
          (?list :list/item {?position ?todo})
          (?task :command/status :done)]
  :name :todo/add
  :description "Makes a new todo and puts it on the list"

  (?task :perform! {:todo/create {:list ?list :title ?title :position ?position}})
  ({:todo ?task} entity/from ?todo))

; Mark a todo done.
(claim (:invoke! :todo/complete {:todo entity})   ; The todo.
  :palette/verb ["done" "complete"]
  :palette/role {:todo :object}
  {:the :app.todo/complete :cardinality :many :in :control})

; No receipt is wanted, so the rule reads the invocation itself.
(assert (?todo :todo/status :done)
  :name :todo/mark-done

  (:invoke! :todo/complete {:todo ?todo}))

; Rename a todo.
(claim (:invoke! :todo/rename {:todo entity       ; The todo.
                               :title text})      ; Its new title.
  :palette/verb ["rename" "retitle"]
  :palette/role {:todo :object :title :goal}
  {:the :app.todo/rename :cardinality :many :in :control})

(assert* [(?todo :todo/title ?title)
          (?task :command/status :done)]
  :name :todo/retitle

  (?task :perform! {:todo/rename {:todo ?todo :title ?title}}))


; ---- What the palette offers, and where ----

; On a todo's page: rename and complete, with the todo already known.
(query (?site :palette/offer {:todo/rename {:todo ?todo}})
  (?site :site/param {:todo ?todo}))

(query (?site :palette/offer {:todo/complete {:todo ?todo}})
  (?site :site/param {:todo ?todo})
  (?todo :todo/status :todo))

; On a list's page: add, with the list already known.
(query (?site :palette/offer {:todo/create {:list ?list}})
  (?site :site/param {:list ?list}))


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
      [:button {:onclick (:invoke! :todo/complete {:todo ?todo})} "Done"]]))


; ---- Data to start with ----

(assert (list:home :list/name "Home"))

(assert (:invoke! :todo/create {:list list:home :title "Buy milk" :position "a"}))
(assert (:invoke! :todo/create {:list list:home :title "Call the plumber" :position "b"}))
