; A layered todo list: milestone 1 of `design/notation-integration.md`,
; "top visible layer wins". Everything the page shows and every control
; on it is a view below; the host mounts `:todo/page` and sends back the
; handlers its controls hold.

; Every layer here is a real memory layer of the repository. Base is the
; primary, `memory:`. Each layer created at run time is a durable named
; memory layer, `memory:<name>`: the engine builds one once the primary
; declares it, which `dialog.layer/type` with `:branch` does, and it
; stays declared, with its contents, across restarts. A layer's label
; and its place in the sidebar are facts in the primary; which layers are
; hidden and which one edits go to are this person's own, in `session:`.
(concept :layer/type :the dialog.layer/type :as entity)
(concept :layer/label :the app.layer/label :as text)
(concept :layer/hidden :the app.layer/hidden :as boolean)
(concept :sidebar/destination :the app.todo/destination :as entity)

; A todo's fields. Each layer may hold its own value of each.
(concept :todo/title :the app.todo/title :as text)
(concept :todo/done :the app.todo/done :as boolean)

; The layers of the sidebar and the todos of the list: two reorderable
; sets (`design/notation-integration.md`, "Lists and reorderable sets").
; Each is an ordinary starred relation of its members, and each member
; holds its place as an attribute of its own, one value a member. A layer
; or a todo is placed between its neighbours at a position
; `position` makes from the member, so two replicas that create or
; move different members at once place them apart. A move writes the
; member's position and nothing else, so two replicas that move one
; member at once leave it at one position, the one the ordinary election
; keeps, and it never stands twice. Base starts at the origin, `N`, the
; position the first member of an empty list takes. The list's todos and
; their positions are kept per layer, in the layer edits go to; the
; sidebar's layers live in memory.
(concept :sidebar/layer :the app.sidebar/layer :as entity)
(concept :layer/position :the app.layer/position :as text)
(concept :todo/item :the app.todo/item :as entity)
(concept :todo/position :the app.todo/position :as text)

(assert (memory: :layer/label "Base" :layer/position "N"))
(assert (cfg:sidebar :sidebar/layer* :memory))

; What the page's controls send. Each names the layer or the todo it is
; about, and nothing of where it is written: the rules below route it.
(concept :todo/create-layer :the app.todo/create-layer :as {:name text})
(concept :todo/raise-layer :the app.todo/raise-layer :as {:layer entity})
(concept :todo/lower-layer :the app.todo/lower-layer :as {:layer entity})
(concept :todo/select-layer :the app.todo/select-layer :as {:layer entity})
(concept :todo/hide-layer :the app.todo/hide-layer :as {:layer entity :hidden boolean})
(concept :todo/add :the app.todo/add :as {:title text :at float})
(concept :todo/rename :the app.todo/rename :as {:item entity :title text})
(concept :todo/check :the app.todo/check :as {:item entity :done boolean})
(concept :todo/remove :the app.todo/remove :as {:item entity})

(concept :layer/rank :the app.layer/rank :as {:at text})
; A layer's rank: its position in the sidebar, one a layer. A higher
; position ranks higher, so which title wins and what Up and Down do
; follow the order shown.
(rule (deduce (?layer :layer/rank {:at ?at}))
  (cfg:sidebar :sidebar/layer* ?layer)
  (?layer :layer/position ?at))

(concept :sidebar/top :the app.sidebar/top :as {:at text})
; The highest position any layer has.
(rule (deduce (cfg:sidebar :sidebar/top {:at (max ?at)}))
  (?layer :layer/rank {:at ?at}))

(concept :sidebar/last :the app.sidebar/last :as {:at text})
; The highest valid position any layer has, which a new layer goes after.
; `position` between a place and itself is that place, and for a
; text that is no position, as a peer can write, another one: so only
; valid positions are ranked, and no text a peer wrote stands in for the
; last of them.
(rule (deduce (cfg:sidebar :sidebar/last {:at (max ?at)}))
  (?layer :layer/rank {:at ?at})
  ({:member ?layer :after ?at :before ?at} position ?at))

(concept :layer/below :the app.layer/below :as {:at text :layer entity})
; The layer just below another: of the lower ranks, the highest.
(rule (deduce (?layer :layer/below {:at (max ?at) :layer ?other}))
  (?layer :layer/rank {:at ?mine})
  (?other :layer/rank {:at ?at})
  (?at < ?mine))

(concept :layer/covered :the app.layer/covered :as {:covered boolean})
; Whether a layer has one above it.
(rule (deduce (?layer :layer/covered {:covered ?covered}))
  (_ :layer/below {:layer ?layer})
  (?covered = true))

; A new layer is the memory layer of the name typed, `memory:<name>`,
; labelled with it, declared, so the engine builds it, and placed on top.
; A name that is a layer already creates nothing, and neither does one no
; layer can have (`layer-memory`): empty, which is Base's, with a space,
; or shaped like a path.
(induce {:when   #{(_ :todo/create-layer! {:name ?name})
                   ({:name ?name} layer-memory ?layer)
                   (unless (?layer :layer/rank _))
                   (cfg:sidebar :sidebar/last {:at ?last})
                   ({:member ?layer :after ?last :before ""} position ?at)}
         :assert #{(?layer :layer/type :branch :layer/label ?name :layer/position ?at)
                   (cfg:sidebar :sidebar/layer* ?layer)}})
(induce {:when   #{(_ :todo/create-layer! {:name ?name})
                   ({:name ?name} layer-memory ?layer)
                   (unless (?layer :layer/rank _))
                   (unless (cfg:sidebar :sidebar/last _))
                   ({:member ?layer :after "" :before ""} position ?at)}
         :assert #{(?layer :layer/type :branch :layer/label ?name :layer/position ?at)
                   (cfg:sidebar :sidebar/layer* ?layer)}})

; Lowering a layer moves it below the one just below it, between that
; one and the one below that; raising it moves it above the one just
; above it. The move writes the layer's position, which takes the place
; of the one it had. The bottom layer is lowered, and the top one
; raised, by nothing.
(induce {:when   #{(_ :todo/lower-layer! {:layer ?layer})
                   (?layer :layer/below {:layer ?next :at ?hi})
                   (?next :layer/below {:at ?lo})
                   ({:member ?layer :after ?lo :before ?hi} position ?at)}
         :assert #{(?layer :layer/position ?at)}})
(induce {:when   #{(_ :todo/lower-layer! {:layer ?layer})
                   (?layer :layer/below {:layer ?next :at ?hi})
                   (unless (?next :layer/below _))
                   ({:member ?layer :after "" :before ?hi} position ?at)}
         :assert #{(?layer :layer/position ?at)}})
(induce {:when   #{(_ :todo/raise-layer! {:layer ?layer})
                   (?next :layer/below {:layer ?layer})
                   (?next :layer/rank {:at ?lo})
                   (?over :layer/below {:layer ?next})
                   (?over :layer/rank {:at ?hi})
                   ({:member ?layer :after ?lo :before ?hi} position ?at)}
         :assert #{(?layer :layer/position ?at)}})
(induce {:when   #{(_ :todo/raise-layer! {:layer ?layer})
                   (?next :layer/below {:layer ?layer})
                   (?next :layer/rank {:at ?lo})
                   (unless (?next :layer/covered _))
                   ({:member ?layer :after ?lo :before ""} position ?at)}
         :assert #{(?layer :layer/position ?at)}})

(induce {:when   #{(_ :todo/hide-layer! {:layer ?layer :hidden ?hidden})}
         :assert #{(?layer :layer/hidden ?hidden :in :session)}})

(concept :layer/visibility :the app.layer/visibility :as {:visible boolean})
; A layer is shown unless this person hid it, so every layer is shown
; when the notebook opens again.
(rule (deduce (?layer :layer/visibility {:visible ?visible}))
  (?layer :layer/rank _)
  (unless (?layer :layer/hidden true :in :session))
  (?visible = true))
(rule (deduce (?layer :layer/visibility {:visible ?visible}))
  (?layer :layer/hidden true :in :session)
  (?visible = false))

(induce {:when   #{(_ :todo/select-layer! {:layer ?layer})}
         :assert #{(cfg:sidebar :sidebar/destination ?layer :in :session)}})

; Dragging a layer onto another moves it to just above the one it is
; dropped on. What is dragged and the row under the pointer are this
; person's own, in `session:`, and go when the drag ends, when it
; lands, and when the host sends the page its stream from `Begin`, as
; it does a page loaded again (`:page/begun!`), which no `dragend`
; follows.
(concept :sidebar/dragging :the app.sidebar/dragging :as entity)
(concept :sidebar/over :the app.sidebar/over :as entity)
(concept :todo/drag-layer :the app.todo/drag-layer :as {:layer entity})
(concept :todo/drag-enter :the app.todo/drag-enter :as {:layer entity})
(concept :todo/drag-leave :the app.todo/drag-leave :as {:layer entity})
(concept :todo/drop-layer :the app.todo/drop-layer :as {:onto entity})
(concept :todo/drag-end :the app.todo/drag-end :as {:layer entity})
(concept :page/begun :the app.page/begun :as {})

(induce {:when   #{(_ :todo/drag-layer! {:layer ?layer})}
         :assert #{(cfg:sidebar :sidebar/dragging ?layer :in :session)}})
(induce {:when   #{(_ :todo/drag-enter! {:layer ?layer})}
         :assert #{(cfg:sidebar :sidebar/over ?layer :in :session)}})
(induce {:when    #{(_ :todo/drag-leave! {:layer ?layer})
                    (cfg:sidebar :sidebar/over ?layer :in :session)}
         :retract #{(cfg:sidebar :sidebar/over ?layer :in :session)}})

; Dropped on a layer with one above it other than the one dragged: the
; dragged one goes between the two. Dropped on the top layer: above it.
; Dropped on itself, or on the layer just below it, it is where it would
; go, and nothing moves. A drop writes the dragged layer's position and
; nothing else.
(induce {:when   #{(_ :todo/drop-layer! {:onto ?onto})
                   (cfg:sidebar :sidebar/dragging ?layer :in :session)
                   (unless (?layer = ?onto))
                   (?over :layer/below {:layer ?onto})
                   (unless (?over = ?layer))
                   (?onto :layer/rank {:at ?lo})
                   (?over :layer/rank {:at ?hi})
                   ({:member ?layer :after ?lo :before ?hi} position ?at)}
         :assert #{(?layer :layer/position ?at)}})
(induce {:when   #{(_ :todo/drop-layer! {:onto ?onto})
                   (cfg:sidebar :sidebar/dragging ?layer :in :session)
                   (unless (?layer = ?onto))
                   (unless (?onto :layer/covered _))
                   (?onto :layer/rank {:at ?lo})
                   ({:member ?layer :after ?lo :before ""} position ?at)}
         :assert #{(?layer :layer/position ?at)}})

; The drag's state goes when it ends, lands, or the page begins again.
(induce {:when    #{(_ :todo/drag-end! _)
                    (cfg:sidebar :sidebar/dragging ?layer :in :session)}
         :retract #{(cfg:sidebar :sidebar/dragging ?layer :in :session)}})
(induce {:when    #{(_ :todo/drag-end! _)
                    (cfg:sidebar :sidebar/over ?layer :in :session)}
         :retract #{(cfg:sidebar :sidebar/over ?layer :in :session)}})
(induce {:when    #{(_ :todo/drop-layer! _)
                    (cfg:sidebar :sidebar/dragging ?layer :in :session)}
         :retract #{(cfg:sidebar :sidebar/dragging ?layer :in :session)}})
(induce {:when    #{(_ :todo/drop-layer! _)
                    (cfg:sidebar :sidebar/over ?layer :in :session)}
         :retract #{(cfg:sidebar :sidebar/over ?layer :in :session)}})
(induce {:when    #{(_ :page/begun! _)
                    (cfg:sidebar :sidebar/dragging ?layer :in :session)}
         :retract #{(cfg:sidebar :sidebar/dragging ?layer :in :session)}})
(induce {:when    #{(_ :page/begun! _)
                    (cfg:sidebar :sidebar/over ?layer :in :session)}
         :retract #{(cfg:sidebar :sidebar/over ?layer :in :session)}})

(concept :layer/dragged :the app.layer/dragged :as {:on boolean})
; Whether a layer is the one dragged, and whether the pointer is over it.
(rule (deduce (?layer :layer/dragged {:on ?on}))
  (cfg:sidebar :sidebar/dragging ?layer :in :session)
  (?on = true))
(rule (deduce (?layer :layer/dragged {:on ?on}))
  (?layer :layer/rank _)
  (unless (cfg:sidebar :sidebar/dragging ?layer :in :session))
  (?on = false))
(concept :layer/hovered :the app.layer/hovered :as {:on boolean})
(rule (deduce (?layer :layer/hovered {:on ?on}))
  (cfg:sidebar :sidebar/over ?layer :in :session)
  (?on = true))
(rule (deduce (?layer :layer/hovered {:on ?on}))
  (?layer :layer/rank _)
  (unless (cfg:sidebar :sidebar/over ?layer :in :session))
  (?on = false))

(concept :sidebar/editing :the app.sidebar/editing :as {:layer entity})
; Edits go to the selected layer, Base until one is selected, and
; nowhere else. Selecting changes what is written next, and nothing that
; is shown.
(rule (deduce (cfg:sidebar :sidebar/editing {:layer ?layer}))
  (cfg:sidebar :sidebar/destination ?layer :in :session))
(rule (deduce (cfg:sidebar :sidebar/editing {:layer ?layer}))
  (unless (cfg:sidebar :sidebar/destination _ :in :session))
  (?layer = :memory))

(concept :layer/editing :the app.layer/editing :as {:on boolean})
; Whether a layer is the one edits go to.
(rule (deduce (?layer :layer/editing {:on ?on}))
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?on = true))
(rule (deduce (?layer :layer/editing {:on ?on}))
  (cfg:sidebar :sidebar/editing {:layer ?editing})
  (?layer :layer/rank _)
  (unless (?layer = ?editing))
  (?on = false))

; A todo added is a new entity, named by its title and the time it was
; added at, the event's `.timeStamp`, so adding one title twice adds two
; todos; its title is written into the layer edits go to, and it is
; placed last in the list.
(induce {:when   #{(_ :todo/add! {:title ?title :at ?at})
                   ({:title ?title :at ?at} entity-from ?todo)
                   (cfg:sidebar :sidebar/editing {:layer ?layer})}
         :assert #{(?todo :todo/title ?title :in ?layer)}})

(concept :todo/listed :the app.todo/listed :as {:rank text})
; The list is what the shown layers list: a todo is on it where any
; shown layer lists it, and stands at the position the highest-ranked
; shown layer that places it gives. Every change to the list, adding,
; removing or moving a todo, is written into the layer edits go to, as
; a title is. A todo stands on the list only where a shown layer also
; places it; the app lists and places a todo in one layer at once, so a
; todo it lists is placed there too.
(rule (deduce (?todo :todo/listed {:rank (max ?rank)}))
  (?layer :layer/visibility {:visible true})
  (?layer :layer/rank {:at ?rank})
  (cfg:sidebar :todo/item* ?todo :in ?layer))
(concept :todo/placed :the app.todo/placed :as {:at text :rank text})
(rule (deduce (?todo :todo/placed {:rank (max ?rank) :at ?at}))
  (?layer :layer/visibility {:visible true})
  (?layer :layer/rank {:at ?rank})
  (?todo :todo/position ?at :in ?layer))

(concept :todo/last :the app.todo/last :as {:at text})
; The greatest valid position of the todo list, as `:sidebar/last` is of
; the layers.
(rule (deduce (cfg:sidebar :todo/last {:at (max ?at)}))
  (?todo :todo/listed _)
  (?todo :todo/placed {:at ?at})
  ({:member ?todo :after ?at :before ?at} position ?at))

(induce {:when   #{(_ :todo/add! {:title ?title :at ?at})
                   ({:title ?title :at ?at} entity-from ?todo)
                   (cfg:sidebar :sidebar/editing {:layer ?layer})
                   (cfg:sidebar :todo/last {:at ?last})
                   ({:member ?todo :after ?last :before ""} position ?place)}
         :assert #{(cfg:sidebar :todo/item* ?todo :in ?layer) (?todo :todo/position ?place :in ?layer)}})
(induce {:when   #{(_ :todo/add! {:title ?title :at ?at})
                   ({:title ?title :at ?at} entity-from ?todo)
                   (cfg:sidebar :sidebar/editing {:layer ?layer})
                   (unless (cfg:sidebar :todo/last _))
                   ({:member ?todo :after "" :before ""} position ?place)}
         :assert #{(cfg:sidebar :todo/item* ?todo :in ?layer) (?todo :todo/position ?place :in ?layer)}})

; Removing a todo takes it off the layer edits go to. A todo another
; shown layer lists stays on the list until that layer is hidden; what
; any layer holds of its title and completion stays.
(induce {:when    #{(_ :todo/remove! {:item ?todo})
                    (cfg:sidebar :sidebar/editing {:layer ?layer})
                    (cfg:sidebar :todo/item* ?todo :in ?layer)}
         :retract #{(cfg:sidebar :todo/item* ?todo :in ?layer)}})

(concept :todo/previous :the app.todo/previous :as {:at text :item entity})
; The todo just above another in the list: of the lesser positions, the
; greatest.
(rule (deduce (?todo :todo/previous {:at (max ?at) :item ?other}))
  (?todo :todo/listed _)
  (?todo :todo/placed {:at ?mine})
  (?other :todo/listed _)
  (?other :todo/placed {:at ?at})
  (?at < ?mine))

; Dragging a todo onto another moves it to just above the one it is
; dropped on, as a layer is dragged: what is dragged is this person's
; own, in `session:`, and goes when the drag ends, when it lands, and
; when the page begins again. Dropped on itself, or on the todo just
; below it, it is where it would go, and nothing moves. A drop writes
; the dragged todo's position and nothing else.
(concept :list/dragging :the app.list/dragging :as entity)
(concept :todo/drag-todo :the app.todo/drag-todo :as {:item entity})
(concept :todo/drop-todo :the app.todo/drop-todo :as {:onto entity})
(concept :todo/drag-todo-end :the app.todo/drag-todo-end :as {:item entity})

(induce {:when   #{(_ :todo/drag-todo! {:item ?todo})}
         :assert #{(cfg:sidebar :list/dragging ?todo :in :session)}})
(induce {:when   #{(_ :todo/drop-todo! {:onto ?onto})
                   (cfg:sidebar :sidebar/editing {:layer ?layer})
                   (cfg:sidebar :list/dragging ?todo :in :session)
                   (unless (?todo = ?onto))
                   (?onto :todo/previous {:item ?above :at ?lo})
                   (unless (?above = ?todo))
                   (?onto :todo/placed {:at ?hi})
                   ({:member ?todo :after ?lo :before ?hi} position ?at)}
         :assert #{(?todo :todo/position ?at :in ?layer)}})
(induce {:when   #{(_ :todo/drop-todo! {:onto ?onto})
                   (cfg:sidebar :sidebar/editing {:layer ?layer})
                   (cfg:sidebar :list/dragging ?todo :in :session)
                   (unless (?todo = ?onto))
                   (unless (?onto :todo/previous _))
                   (?onto :todo/placed {:at ?hi})
                   ({:member ?todo :after "" :before ?hi} position ?at)}
         :assert #{(?todo :todo/position ?at :in ?layer)}})
(induce {:when    #{(_ :todo/drag-todo-end! _)
                    (cfg:sidebar :list/dragging ?todo :in :session)}
         :retract #{(cfg:sidebar :list/dragging ?todo :in :session)}})
(induce {:when    #{(_ :todo/drop-todo! _)
                    (cfg:sidebar :list/dragging ?todo :in :session)}
         :retract #{(cfg:sidebar :list/dragging ?todo :in :session)}})
(induce {:when    #{(_ :page/begun! _)
                    (cfg:sidebar :list/dragging ?todo :in :session)}
         :retract #{(cfg:sidebar :list/dragging ?todo :in :session)}})

; Renaming a todo writes its title into the layer edits go to; a todo
; no layer has a title for yet is added so. Checking one writes its
; completion there.
(induce {:when   #{(_ :todo/rename! {:item ?todo :title ?title})
                   (cfg:sidebar :sidebar/editing {:layer ?layer})}
         :assert #{(?todo :todo/title ?title :in ?layer)}})
(induce {:when   #{(_ :todo/check! {:item ?todo :done ?done})
                   (cfg:sidebar :sidebar/editing {:layer ?layer})}
         :assert #{(?todo :todo/done ?done :in ?layer)}})

(concept :todo/visible-title :the app.todo/visible-title :as {:layer entity :rank text :title text})
; Per field, the value of the highest-ranked shown layer that has one,
; with the layer it came from. Title and completion are elected apart,
; so a title from one layer can sit beside a completion from another.
(rule (deduce (?todo :todo/visible-title {:rank (max ?rank) :layer ?layer :title ?title}))
  (?layer :layer/visibility {:visible true})
  (?layer :layer/rank {:at ?rank})
  (?todo :todo/title ?title :in ?layer))
(concept :todo/completed :the app.todo/completed :as {:done boolean :layer entity :rank text})
(rule (deduce (?todo :todo/completed {:rank (max ?rank) :layer ?layer :done ?done}))
  (?layer :layer/visibility {:visible true})
  (?layer :layer/rank {:at ?rank})
  (?todo :todo/done ?done :in ?layer))

(concept :todo/status :the app.todo/status :as {:done boolean})
; Whether a shown todo is done: as elected, or not done where no shown
; layer says.
(rule (deduce (?todo :todo/status {:done ?done}))
  (?todo :todo/completed {:done ?done}))
(rule (deduce (?todo :todo/status {:done ?done}))
  (?todo :todo/visible-title _)
  (unless (?todo :todo/completed _))
  (?done = false))

; The sidebar: every layer, hidden ones too, by position. Each says
; whether it is shown, which one edits go to, and moves up or down: a
; layer is told apart by itself, and stands at the position it holds,
; so raising or lowering it moves its row, which stays the row it was.
; Below them, a form names a new layer.
(view/html (cfg:sidebar :todo/sidebar ?html)
  (cfg:sidebar :sidebar/top _)
  (cfg:sidebar :sidebar/layer* ?layer)
  (?layer :layer/position ?at)
  (?layer :layer/label ?label
          :layer/visibility {:visible ?visible}
          :layer/editing {:on ?editing}
          :layer/dragged {:on ?dragged}
          :layer/hovered {:on ?hovered})
  (?html = [:aside {:class "layers"}
             [:h2 "Layers"]
             [:p {:class "caption"} "Tick a layer to show it; edits go to the one marked. Higher layers win."]
             [:ol {:class "layer-list"}
               ... (list [:li {:class "layer" :data-layer ?layer :data-at ?at
                          :data-visible ?visible :data-editing ?editing
                          :data-dragging ?dragged :data-over ?hovered
                          :draggable "true"
                          :ondragstart (:todo/drag-layer! {:layer ?layer})
                          :ondragenter (:todo/drag-enter! {:layer ?layer})
                          :ondragleave (:todo/drag-leave! {:layer ?layer})
                          :ondragover {:prevent-default true}
                          :ondrop {:assert (:todo/drop-layer! {:onto ?layer})
                                   :prevent-default true}
                          :ondragend (:todo/drag-end! {:layer ?layer})}
                      [:input {:type "checkbox" :class "visible" :aria-label "Shown"
                               :checked ?visible
                               :onchange (:todo/hide-layer! {:layer ?layer :hidden ?visible})}]
                      [:span {:class "label"} ?label]
                      [:button {:class "edit" :aria-pressed ?editing
                                :onclick (:todo/select-layer! {:layer ?layer})}
                        "Edit here"]
                      [:button {:class "raise" :aria-label "Move up"
                                :onclick (:todo/raise-layer! {:layer ?layer})}
                        "Up"]
                      [:button {:class "lower" :aria-label "Move down"
                                :onclick (:todo/lower-layer! {:layer ?layer})}
                        "Down"]] :by ?at)]
             [:form {:class "create-layer"
                     :onsubmit {:assert (:todo/create-layer!
                                          {:name .currentTarget.elements.name.value})
                                :prevent-default true}}
               [:input {:name "name" :aria-label "New layer" :placeholder "Layer name"}]
               [:button {:type "submit"} "Add layer"]]]))

; The todos: each title, typed over to rename it, with the label of the
; layer it came from, and whether it is done, which may come from another
; layer. A todo is told apart by itself, so a title typed over, or taken
; from another layer, changes its row in place; the todos stand at the
; positions they hold, and one dragged onto another moves its row. Each
; can be removed from the list. Above them, a form adds one.
(view/html (cfg:sidebar :todo/list ?html)
  (cfg:sidebar :sidebar/top _)
  (?todo :todo/listed _)
  (?todo :todo/placed {:at ?at})
  (?todo :todo/visible-title {:layer ?layer :title ?title})
  (?todo :todo/status {:done ?done})
  (?done boolean-not ?undone)
  (?layer :layer/label ?label)
  (?html = [:section {:class "todos"}
             [:h2 "Todos"]
             [:form {:class "add"
                     :onsubmit {:assert (:todo/add!
                                          {:title .currentTarget.elements.title.value
                                           :at .timeStamp})
                                :prevent-default true}}
               [:input {:name "title" :aria-label "New todo" :placeholder "Add a todo"}]
               [:button {:type "submit"} "Add"]]
             [:ul {:class "todo-list"}
               ... (list [:li {:class "todo" :data-item ?todo :data-done ?done
                          :draggable "true"
                          :ondragstart (:todo/drag-todo! {:item ?todo})
                          :ondragover {:prevent-default true}
                          :ondrop {:assert (:todo/drop-todo! {:onto ?todo})
                                   :prevent-default true}
                          :ondragend (:todo/drag-todo-end! {:item ?todo})}
                      [:input {:type "checkbox" :class "done" :aria-label "Done"
                               :checked ?done
                               :onchange (:todo/check! {:item ?todo :done ?undone})}]
                      [:input {:class "title" :aria-label "Title" :value ?title
                               :onchange (:todo/rename! {:item ?todo :title .target.value})}]
                      [:code {:class "item"} ?todo]
                      [:span {:class "source" :data-layer ?layer :title "The layer the title is from"}
                        ?label]
                      [:button {:class "remove" :aria-label "Remove"
                                :onclick (:todo/remove! {:item ?todo})}
                        "Remove"]] :by ?at)]]))

; The page: a header, and the todos beside the layers. How it looks is
; the notebook's stylesheet, `layered-todo.css`, over these classes.
(view/html (cfg:sidebar :todo/page ?html)
  (cfg:sidebar :todo/sidebar {:html ?sidebar})
  (cfg:sidebar :todo/list {:html ?list})
  (?html = [:div {:class "notebook"}
             [:header [:h1 "Layered todos"]]
             [:main ?list ?sidebar]]))

(select (?page :todo/page {:html ?html}))
