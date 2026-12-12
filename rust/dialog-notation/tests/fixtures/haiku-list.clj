; The haiku todo list's view of a list: its name, and its tasks in the
; order of their positions, each with a button that completes it; and
; commands taking a task off a list and moving one. Read after
; haiku-todo.clj.

; The list shown. Its markup repeats a row for each task, `(... …)`, so
; the view is one rule kept as the shape of its value: a task's row is
; told apart by the task, and stands at the position the task sits at,
; so a task moved moves its row. The list is drawn with no rows too.
(claim (:list/view {:html any}) {:the :app.list/view :cardinality :many})
(view (?list :list/view {:html ?view})
  (?list :list/name ?name)
  (?list :list/item {?position ?todo})
  (?todo :todo/title ?title :todo/status ?status)
  (?view = [:section [:h1 ?name]
             [:ul (... [:li [:span ?status] ?title
                        [:button {:onclick (:todo/complete {:todo ?todo})} "Done"]]
                       key: ?todo by: ?position)]]))

; Take the todo at a position off a list.
(command (:todo/remove {:list entity :position text}) {:the :app.todo/remove})
(induce {:when    #{(_ :todo/remove {:list ?list :position ?position})
                    (?list :list/item {?position ?todo})}
         :retract #{(?list :list/item {?position ?todo})}})

; Move the todo at a position of a list to another position.
(command (:todo/move {:list entity :from text :to text}) {:the :app.todo/move})
(induce {:when    #{(_ :todo/move {:list ?list :from ?from :to ?to})
                    (?list :list/item {?from ?todo})}
         :retract #{(?list :list/item {?from ?todo})}
         :assert  #{(?list :list/item {?to ?todo})}})
