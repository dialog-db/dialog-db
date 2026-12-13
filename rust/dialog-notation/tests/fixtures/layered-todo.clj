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
(claim (:layer/type entity :in :memory) :dialog.layer/type)
(claim (:layer/label text :in :memory) :app.layer/label)
(claim (:layer/hidden boolean :in :session) :app.layer/hidden)
(claim (:sidebar/destination entity :in :session) :app.todo/destination)

; A todo's fields. Each layer may hold its own value of each.
(claim (:todo/title text) :app.todo/title)
(claim (:todo/done boolean) :app.todo/done)

; Where the sidebar lists each layer, and where the todo list lists each
; todo: positional relations. A layer or a todo is placed between its
; neighbours at a position `dialog/position` makes from the member, so
; two replicas that create or move different members at once place them
; apart, and both converge to one order once they sync. Base starts at
; the origin, `N`, the position the first member of an empty relation
; takes.
(claim (:sidebar/layer* {position entity} :in :memory) :app.sidebar.layer)
(claim (:todo/item* {position entity} :in :memory) :app.todo.item)

(assert (memory: :layer/label "Base"))
(assert (cfg:sidebar :sidebar/layer* {"N" :memory}))

; What the page's controls send. Each names the layer or the todo it is
; about, and nothing of where it is written: the rules below route it.
(command (:todo/create-layer! {:name text}) :app.todo/create-layer)
(command (:todo/raise-layer! {:layer entity}) :app.todo/raise-layer)
(command (:todo/lower-layer! {:layer entity}) :app.todo/lower-layer)
(command (:todo/select-layer! {:layer entity}) :app.todo/select-layer)
(command (:todo/hide-layer! {:layer entity :hidden boolean}) :app.todo/hide-layer)
(command (:todo/add! {:title text :at float}) :app.todo/add)
(command (:todo/rename! {:item entity :title text}) :app.todo/rename)
(command (:todo/check! {:item entity :done boolean}) :app.todo/check)

; A layer's rank: its position in the sidebar. A higher position ranks
; higher. Where moves made at once on two replicas left a layer at two
; positions, it ranks by the lesser, where the sidebar shows it, once, so
; which title wins and what Up and Down do follow the order shown; its
; next move takes it off both.
(concept (?layer :layer/rank {:at (min ?at)})
  (cfg:sidebar :sidebar/layer* {?at ?layer}))

; The highest position any layer has.
(concept (cfg:sidebar :sidebar/top {:at (max ?at)})
  (cfg:sidebar :sidebar/layer* {?at _}))

; The layer just below another: of the lower ranks, the highest.
(concept (?layer :layer/below {:at (max ?at) :layer ?other})
  (?layer :layer/rank {:at ?mine})
  (?other :layer/rank {:at ?at})
  (?at < ?mine))

; Whether a layer has one above it.
(concept (?layer :layer/covered {:covered ?covered})
  (_ :layer/below {:layer ?layer})
  (?covered = true))

; A new layer is the memory layer of the name typed, `memory:<name>`,
; labelled with it, declared, so the engine builds it, and placed on top.
; A name that is a layer already creates nothing, and neither does one no
; layer can have (`layer/memory`): empty, which is Base's, with a space,
; or shaped like a path.
(assert* [(?layer :layer/type :branch :layer/label ?name)
          (cfg:sidebar :sidebar/layer* {?at ?layer})]
  (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:at ?top})
  ({:member ?layer :after ?top :before ""} dialog/position ?at))

; Lowering a layer moves it below the one just below it, between that
; one and the one below that; raising it moves it above the one just
; above it. The move takes the layer off every position it was at and
; places it once. The bottom layer is lowered, and the top one raised,
; by nothing.
(assert (cfg:sidebar :sidebar/layer* {?at ?layer})
  (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/below {:layer ?next :at ?hi})
  (?next :layer/below {:at ?lo})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(assert (cfg:sidebar :sidebar/layer* {?at ?layer})
  (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/below {:layer ?next :at ?hi})
  (unless (?next :layer/below _))
  ({:member ?layer :after "" :before ?hi} dialog/position ?at))
(retract (cfg:sidebar :sidebar/layer* {?was ?layer})
  (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/below _)
  (cfg:sidebar :sidebar/layer* {?was ?layer}))
(assert (cfg:sidebar :sidebar/layer* {?at ?layer})
  (_ :todo/raise-layer! {:layer ?layer})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (?over :layer/below {:layer ?next})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(assert (cfg:sidebar :sidebar/layer* {?at ?layer})
  (_ :todo/raise-layer! {:layer ?layer})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (unless (?next :layer/covered _))
  ({:member ?layer :after ?lo :before ""} dialog/position ?at))
(retract (cfg:sidebar :sidebar/layer* {?was ?layer})
  (_ :todo/raise-layer! {:layer ?layer})
  (?layer :layer/covered _)
  (cfg:sidebar :sidebar/layer* {?was ?layer}))

(assert (?layer :layer/hidden ?hidden)
  (_ :todo/hide-layer! {:layer ?layer :hidden ?hidden}))

; A layer is shown unless this person hid it, so every layer is shown
; when the notebook opens again.
(concept (?layer :layer/visibility {:visible ?visible})
  (?layer :layer/rank _)
  (unless (?layer :layer/hidden true))
  (?visible = true))
(concept (?layer :layer/visibility {:visible ?visible})
  (?layer :layer/hidden true)
  (?visible = false))

(assert (cfg:sidebar :sidebar/destination ?layer)
  (_ :todo/select-layer! {:layer ?layer}))

; Dragging a layer onto another moves it to just above the one it is
; dropped on. What is dragged and the row under the pointer are this
; person's own, in `session:`, and go when the drag ends, when it
; lands, and when the host sends the page its stream from `Begin`, as
; it does a page loaded again (`:page/begun!`), which no `dragend`
; follows.
(claim (:sidebar/dragging entity :in :session) :app.sidebar/dragging)
(claim (:sidebar/over entity :in :session) :app.sidebar/over)
(command (:todo/drag-layer! {:layer entity}) :app.todo/drag-layer)
(command (:todo/drag-enter! {:layer entity}) :app.todo/drag-enter)
(command (:todo/drag-leave! {:layer entity}) :app.todo/drag-leave)
(command (:todo/drop-layer! {:onto entity}) :app.todo/drop-layer)
(command (:todo/drag-end! {:layer entity}) :app.todo/drag-end)
(command (:page/begun! {}) :app.page/begun)

(assert (cfg:sidebar :sidebar/dragging ?layer)
  (_ :todo/drag-layer! {:layer ?layer}))
(assert (cfg:sidebar :sidebar/over ?layer)
  (_ :todo/drag-enter! {:layer ?layer}))
(retract (cfg:sidebar :sidebar/over ?layer)
  (_ :todo/drag-leave! {:layer ?layer})
  (cfg:sidebar :sidebar/over ?layer))

; Dropped on a layer with one above it other than the one dragged: the
; dragged one goes between the two. Dropped on the top layer: above it.
; Dropped on itself, or on the layer just below it, it is where it would
; go, and nothing moves.
(assert (cfg:sidebar :sidebar/layer* {?at ?layer})
  (_ :todo/drop-layer! {:onto ?onto})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (?over :layer/below {:layer ?onto})
  (?over != ?layer)
  (?onto :layer/rank {:at ?lo})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(retract (cfg:sidebar :sidebar/layer* {?was ?layer})
  (_ :todo/drop-layer! {:onto ?onto})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (?over :layer/below {:layer ?onto})
  (?over != ?layer)
  (cfg:sidebar :sidebar/layer* {?was ?layer}))
(assert (cfg:sidebar :sidebar/layer* {?at ?layer})
  (_ :todo/drop-layer! {:onto ?onto})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (unless (?onto :layer/covered _))
  (?onto :layer/rank {:at ?lo})
  ({:member ?layer :after ?lo :before ""} dialog/position ?at))
(retract (cfg:sidebar :sidebar/layer* {?was ?layer})
  (_ :todo/drop-layer! {:onto ?onto})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (unless (?onto :layer/covered _))
  (cfg:sidebar :sidebar/layer* {?was ?layer}))

; The drag's state goes when it ends, lands, or the page begins again.
(retract (cfg:sidebar :sidebar/dragging ?layer)
  (_ :todo/drag-end! _)
  (cfg:sidebar :sidebar/dragging ?layer))
(retract (cfg:sidebar :sidebar/over ?layer)
  (_ :todo/drag-end! _)
  (cfg:sidebar :sidebar/over ?layer))
(retract (cfg:sidebar :sidebar/dragging ?layer)
  (_ :todo/drop-layer! _)
  (cfg:sidebar :sidebar/dragging ?layer))
(retract (cfg:sidebar :sidebar/over ?layer)
  (_ :todo/drop-layer! _)
  (cfg:sidebar :sidebar/over ?layer))
(retract (cfg:sidebar :sidebar/dragging ?layer)
  (_ :page/begun! _)
  (cfg:sidebar :sidebar/dragging ?layer))
(retract (cfg:sidebar :sidebar/over ?layer)
  (_ :page/begun! _)
  (cfg:sidebar :sidebar/over ?layer))

; Whether a layer is the one dragged, and whether the pointer is over it.
(concept (?layer :layer/dragged {:on ?on})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?on = true))
(concept (?layer :layer/dragged {:on ?on})
  (?layer :layer/rank _)
  (unless (cfg:sidebar :sidebar/dragging ?layer))
  (?on = false))
(concept (?layer :layer/hovered {:on ?on})
  (cfg:sidebar :sidebar/over ?layer)
  (?on = true))
(concept (?layer :layer/hovered {:on ?on})
  (?layer :layer/rank _)
  (unless (cfg:sidebar :sidebar/over ?layer))
  (?on = false))

; Edits go to the selected layer, Base until one is selected, and
; nowhere else. Selecting changes what is written next, and nothing that
; is shown.
(concept (cfg:sidebar :sidebar/editing {:layer ?layer})
  (cfg:sidebar :sidebar/destination ?layer))
(concept (cfg:sidebar :sidebar/editing {:layer ?layer})
  (unless (cfg:sidebar :sidebar/destination _))
  (?layer = :memory))

; Whether a layer is the one edits go to.
(concept (?layer :layer/editing {:on ?on})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?on = true))
(concept (?layer :layer/editing {:on ?on})
  (cfg:sidebar :sidebar/editing {:layer ?editing})
  (?layer :layer/rank _)
  (?layer != ?editing)
  (?on = false))

; A todo added is a new entity, named by its title and the time it was
; added at, the event's `.timeStamp`, so adding one title twice adds two
; todos; its title is written into the layer edits go to, and it is
; placed last in the list.
(assert (?todo :todo/title ?title :in ?layer)
  (_ :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :sidebar/editing {:layer ?layer}))

; The greatest position of the todo list.
(concept (cfg:sidebar :todo/last {:at (max ?at)})
  (cfg:sidebar :todo/item* {?at _}))

(assert (cfg:sidebar :todo/item* {?place ?todo})
  (_ :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :todo/last {:at ?last})
  ({:member ?todo :after ?last :before ""} dialog/position ?place))
(assert (cfg:sidebar :todo/item* {?place ?todo})
  (_ :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (unless (cfg:sidebar :todo/last _))
  ({:member ?todo :after "" :before ""} dialog/position ?place))

; Renaming a todo writes its title into the layer edits go to; a todo
; no layer has a title for yet is added so. Checking one writes its
; completion there.
(assert (?todo :todo/title ?title :in ?layer)
  (_ :todo/rename! {:item ?todo :title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
(assert (?todo :todo/done ?done :in ?layer)
  (_ :todo/check! {:item ?todo :done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer}))

; Per field, the value of the highest-ranked shown layer that has one,
; with the layer it came from. Title and completion are elected apart,
; so a title from one layer can sit beside a completion from another.
(concept (?todo :todo/visible-title {:rank (max ?rank) :layer ?layer :title ?title})
  (?layer :layer/visibility {:visible true})
  (?layer :layer/rank {:at ?rank})
  (?todo :todo/title ?title :in ?layer))
(concept (?todo :todo/completed {:rank (max ?rank) :layer ?layer :done ?done})
  (?layer :layer/visibility {:visible true})
  (?layer :layer/rank {:at ?rank})
  (?todo :todo/done ?done :in ?layer))

; Whether a shown todo is done: as elected, or not done where no shown
; layer says.
(concept (?todo :todo/status {:done ?done})
  (?todo :todo/completed {:done ?done}))
(concept (?todo :todo/status {:done ?done})
  (?todo :todo/visible-title _)
  (unless (?todo :todo/completed _))
  (?done = false))

; The sidebar: every layer, hidden ones too, by position. Each says
; whether it is shown, which one edits go to, and moves up or down: a
; layer is told apart by itself, and stands at its position in the
; sidebar's positional relation, so raising or lowering it moves its
; row, which stays the row it was. Below them, a form names a new layer.
(view (cfg:sidebar :todo/sidebar {:html ?html})
  (cfg:sidebar :sidebar/top _)
  (cfg:sidebar :sidebar/layer* {?at ?layer})
  (?layer :layer/label ?label
          :layer/visibility {:visible ?visible}
          :layer/editing {:on ?editing}
          :layer/dragged {:on ?dragged}
          :layer/hovered {:on ?hovered})
  (?html = [:aside {:class "layers"}
             [:h2 "Layers"]
             [:p {:class "caption"} "Tick a layer to show it; edits go to the one marked. Higher layers win."]
             [:ol {:class "layer-list"}
               ... {?at [:li {:class "layer" :data-layer ?layer :data-at ?at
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
                        "Down"]]}]
             [:form {:class "create-layer"
                     :onsubmit {:assert (:todo/create-layer!
                                          {:name .currentTarget.elements.name.value})
                                :prevent-default true}}
               [:input {:name "name" :aria-label "New layer" :placeholder "Layer name"}]
               [:button {:type "submit"} "Add layer"]]]))

; The todos: each title, typed over to rename it, with the label of the
; layer it came from, and whether it is done, which may come from another
; layer. A todo is told apart by itself, so a title typed over, or taken
; from another layer, changes its row in place; the todos stand at
; their positions in the list. Above them, a form adds one.
(view (cfg:sidebar :todo/list {:html ?html})
  (cfg:sidebar :sidebar/top _)
  (cfg:sidebar :todo/item* {?at ?todo})
  (?todo :todo/visible-title {:layer ?layer :title ?title})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?undone)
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
               ... {?at [:li {:class "todo" :data-item ?todo :data-done ?done}
                      [:input {:type "checkbox" :class "done" :aria-label "Done"
                               :checked ?done
                               :onchange (:todo/check! {:item ?todo :done ?undone})}]
                      [:input {:class "title" :aria-label "Title" :value ?title
                               :onchange (:todo/rename! {:item ?todo :title .target.value})}]
                      [:code {:class "item"} ?todo]
                      [:span {:class "source" :data-layer ?layer :title "The layer the title is from"}
                        ?label]]}]]))

; The page: a header, and the todos beside the layers. How it looks is
; the notebook's stylesheet, `layered-todo.css`, over these classes.
(view (cfg:sidebar :todo/page {:html ?html})
  (cfg:sidebar :todo/sidebar {:html ?sidebar})
  (cfg:sidebar :todo/list {:html ?list})
  (?html = [:div {:class "notebook"}
             [:header [:h1 "Layered todos"]]
             [:main ?list ?sidebar]]))

(select (?page :todo/page {:html ?html}))
