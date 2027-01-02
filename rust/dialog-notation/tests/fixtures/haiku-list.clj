; The haiku todo list's view of a list: its name, and its tasks in the
; order of their positions, each with a button that completes it; and
; commands taking a task off a list and moving one. Read after
; haiku-todo.clj.

; The list shown. Its markup spreads a row for each task, `... (list …
; :by ?position)`, so the view is one rule kept as the shape of its value: a task's
; row is told apart by the task, and stands at the position the task sits
; at, so a task moved moves its row. The list is drawn with no rows too.
(concept :list/view :the app.list/view :as {:html any})
(view/html (?list :list/view ?view)
  (?list :list/name ?name)
  (?list :list/item {?position ?todo})
  (?todo :todo/title ?title :todo/status ?status)
  (?view = [:section [:h1 ?name]
             [:ul ... (list [:li [:span ?status] ?title
                                  [:button {:onclick (:todo/complete! {:todo ?todo})} "Done"]] :by ?position)]]))

; Take the todo at a position off a list.
(concept :todo/remove :the app.todo/remove :as {:list entity :position text})
(induce {:when    #{(_ :todo/remove! {:list ?list :position ?position})
                    (?list :list/item {?position ?todo})}
         :retract #{(?list :list/item {?position ?todo})}})

; Move the todo at a position of a list to another position.
(concept :todo/move :the app.todo/move :as {:list entity :from text :to text})
(induce {:when    #{(_ :todo/move! {:list ?list :from ?from :to ?to})
                    (?list :list/item {?from ?todo})}
         :retract #{(?list :list/item {?from ?todo})}
         :assert  #{(?list :list/item {?to ?todo})}})
