; A layered todo list: milestone 1 of `design/notation-integration.md`,
; "top visible layer wins". Everything the page shows and every control
; on it is a view below; the host mounts `:todo/page` and sends back the
; handlers its controls hold.

; Every layer here is a real memory layer of the repository. Base is the
; primary, `memory:`. Each layer created at run time is a durable named
; memory layer, `memory:<name>`: the engine builds one once the primary
; declares it, which `dialog.layer/type` with `:branch` does, and it
; stays declared, with its contents, across restarts. A layer's label
; and rank are facts in the primary; which layers are hidden and which
; one edits go to are this person's own, in `session:`.
(claim (:layer/type entity :in :memory) :dialog.layer/type)
(claim (:layer/label text :in :memory) :app.layer/label)
(claim (:layer/rank integer :in :memory) :app.layer/rank)
(claim (:layer/hidden boolean :in :session) :app.layer/hidden)
(claim (:sidebar/destination entity :in :session) :app.todo/destination)

; A todo's fields. Each layer may hold its own value of each.
(claim (:todo/title text) :app.todo/title)
(claim (:todo/done boolean) :app.todo/done)

; Where the sidebar lists each layer, by rank: a keyed collection kept
; beside the ranks, which the sidebar's rows stand in the order of. A key
; is a name, so a rank is written `r` and past 1000, where text sorts as
; the number does, for 9000 layers. (A keyed collection a rule derives
; reads back empty in another rule's body, so this one is stored.)
(claim (:sidebar/at {text entity} :in :memory) :app.sidebar.at)

(assert (memory: :layer/label "Base" :layer/rank 0))
(assert (cfg:sidebar :sidebar/at {"r1000" :memory}))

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

; The highest rank any layer has.
(concept (cfg:sidebar :sidebar/top {:rank (max ?rank)})
  (?layer :layer/rank ?rank))

; The layer just below another: of the lower ranks, the highest.
(concept (?layer :layer/below {:rank (max ?rank) :layer ?other})
  (?layer :layer/rank ?mine)
  (?other :layer/rank ?rank)
  (?rank < ?mine))

; A new layer is the memory layer of the name typed, `memory:<name>`,
; labelled with it, declared, so the engine builds it, and placed on top.
; A name that is a layer already creates nothing, and neither does one no
; layer can have (`layer/memory`): empty, which is Base's, with a space,
; or shaped like a path.
(assert* [(?layer :layer/type :branch :layer/label ?name :layer/rank ?rank)
          (cfg:sidebar :sidebar/at {?key ?layer})]
  (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:rank ?top})
  ({:of ?top :with 1} math/sum ?rank)
  ({:of ?rank :with 1000} math/sum ?place)
  ({:value ?place} text/from ?number)
  ({:first "r" :second ?number} text/concatenate ?key))

; Lowering a layer trades ranks with the one just below it; raising it,
; with the one it is just below. The bottom layer is lowered, and the
; top one raised, by nothing.
(assert* [(?layer :layer/rank ?theirs) (?other :layer/rank ?mine)
          (cfg:sidebar :sidebar/at {?here ?other}) (cfg:sidebar :sidebar/at {?there ?layer})]
  (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/rank ?mine)
  (?layer :layer/below {:layer ?other :rank ?theirs})
  (cfg:sidebar :sidebar/at {?here ?layer})
  (cfg:sidebar :sidebar/at {?there ?other}))
(assert* [(?layer :layer/rank ?theirs) (?other :layer/rank ?mine)
          (cfg:sidebar :sidebar/at {?here ?other}) (cfg:sidebar :sidebar/at {?there ?layer})]
  (_ :todo/raise-layer! {:layer ?layer})
  (?layer :layer/rank ?mine)
  (?other :layer/below {:layer ?layer})
  (?other :layer/rank ?theirs)
  (cfg:sidebar :sidebar/at {?here ?layer})
  (cfg:sidebar :sidebar/at {?there ?other}))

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
; todos; its title is written into the layer edits go to.
(assert (?todo :todo/title ?title :in ?layer)
  (_ :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :sidebar/editing {:layer ?layer}))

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
  (?layer :layer/rank ?rank)
  (?todo :todo/title ?title :in ?layer))
(concept (?todo :todo/completed {:rank (max ?rank) :layer ?layer :done ?done})
  (?layer :layer/visibility {:visible true})
  (?layer :layer/rank ?rank)
  (?todo :todo/done ?done :in ?layer))

; Whether a shown todo is done: as elected, or not done where no shown
; layer says.
(concept (?todo :todo/status {:done ?done})
  (?todo :todo/completed {:done ?done}))
(concept (?todo :todo/status {:done ?done})
  (?todo :todo/visible-title _)
  (unless (?todo :todo/completed _))
  (?done = false))

; The sidebar: every layer, hidden ones too, by rank. Each says whether
; it is shown, which one edits go to, and moves up or down: a layer is
; told apart by itself, and stands in the order of its key in the
; sidebar's keyed collection, so raising or lowering it moves its row,
; which stays the row it was. Below them, a form names a new layer.
(view (cfg:sidebar :todo/sidebar {:html ?html})
  (cfg:sidebar :sidebar/top _)
  (cfg:sidebar :sidebar/at {?key ?layer})
  (?layer :layer/label ?label
          :layer/rank ?rank
          :layer/visibility {:visible ?visible}
          :layer/editing {:on ?editing})
  (?html = [:aside {:class "layers"}
             [:h2 "Layers"]
             [:p {:class "caption"} "Tick a layer to show it; edits go to the one marked. Higher layers win."]
             [:ol {:class "layer-list"}
               ... {?key [:li {:class "layer" :data-layer ?layer :data-rank ?rank
                          :data-visible ?visible :data-editing ?editing}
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
; from another layer, changes its row in place; the todos stand in the
; order of their entities. Above them, a form adds one.
(view (cfg:sidebar :todo/list {:html ?html})
  (cfg:sidebar :sidebar/top _)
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
               ... #{[:li {:class "todo" :data-item ?todo :data-done ?done}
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
