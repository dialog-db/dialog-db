; The haiku todo list's view of a list: its tasks in the order of their
; positions, and a command taking one off. Read after haiku-todo.clj.

; A list's rows: each todo of it as a list item, its status and title,
; listed by the position it sits at. Derived, never written.
(claim (entity :list/rows any) {:the :app.list/rows :cardinality :one})
(deduce {:when   #{(?list :list/item {?position ?todo})
                   (?todo :todo/title ?title :todo/status ?status)
                   (?row = [:li [:span ?status] ?title])}
         :assert #{(?list :list/rows (list ?row by: ?position))}})

; The list shown: its rows in a `[:ul …]`.
(claim (entity :list/view {:html any}) {:the :app.list/view :cardinality :many})
(view (?list :list/view {:html ?view})
  (?list :list/rows ?rows)
  (?view = [:ul ?rows]))

; Take the todo at a position off a list.
(command (:todo/remove {:list entity :position text}) {:the :app.todo/remove})
(induce {:when    #{(_ :todo/remove {:list ?list :position ?position})
                    (?list :list/item {?position ?todo})}
         :retract #{(?list :list/item {?position ?todo})}})
