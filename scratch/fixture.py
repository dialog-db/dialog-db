from pathlib import Path
import re

p = Path("rust/dialog-notation/tests/fixtures/layered-todo.clj")
s = p.read_text()


def swap(old, new):
    global s
    assert old in s, old
    s = s.replace(old, new, 1)


s = re.sub(r"; ---- [^\n]* ----\n\n", "", s)
swap(
    "(command (:todo/create-layer! {:layer entity :label text}) :app.todo/create-layer)",
    "(command (:todo/create-layer! {:name text}) :app.todo/create-layer)",
)
swap(
    "(command (:todo/rename! {:item entity :title text}) :app.todo/rename)",
    "(command (:todo/add! {:title text :at float}) :app.todo/add)\n"
    "(command (:todo/rename! {:item entity :title text}) :app.todo/rename)",
)
swap(
    """; A new layer is declared, so the engine builds it, and placed on top.
(assert* [(?layer :layer/type :branch :layer/label ?label :layer/rank ?rank)
          (cfg:sidebar :sidebar/at {?key ?layer})]
  (_ :todo/create-layer! {:layer ?layer :label ?label})
""",
    """; A new layer is the memory layer of the name typed, `memory:<name>`,
; labelled with it, declared, so the engine builds it, and placed on top.
; A name that is a layer already, Base's empty one included, creates
; nothing, and one that spells no entity, with a space in it, neither.
(assert* [(?layer :layer/type :branch :layer/label ?name :layer/rank ?rank)
          (cfg:sidebar :sidebar/at {?key ?layer})]
  (_ :todo/create-layer! {:name ?name})
  ({:first "memory:" :second ?name} text/concatenate ?spelled)
  ({:text ?spelled} entity/parse ?layer)
  (unless (?layer :layer/rank _))
""",
)
swap(
    "; Renaming a todo writes",
    """; A todo added is a new entity, named by its title and the time it was
; added at, the event's `.timeStamp`, so adding one title twice adds two
; todos; its title is written into the layer edits go to.
(assert (?todo :todo/title ?title :in ?layer)
  (_ :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :sidebar/editing {:layer ?layer}))

; Renaming a todo writes""",
)
swap(
    """; whether it is shown, which one edits go to, and moves up or down.""",
    """; whether it is shown, which one edits go to, and moves up or down. Below
; them, a form names a new layer.""",
)
swap(
    """                        "Down"]])]]))""",
    """                        "Down"]])]
             [:form {:class "create-layer"
                     :onsubmit {:assert (:todo/create-layer!
                                          {:name .currentTarget.elements.name.value})
                                :prevent-default true}}
               [:input {:name "name" :aria-label "New layer"}]
               [:button {:type "submit"} "Add layer"]]]))""",
)
start = s.index("""             [:p {:class "hint"}""")
end = s.index("""             [:ul {:class "todo-list\"""")
s = (
    s[:start]
    + """             [:form {:class "add"
                     :onsubmit {:assert (:todo/add!
                                          {:title .currentTarget.elements.title.value
                                           :at .timeStamp})
                                :prevent-default true}}
               [:input {:name "title" :aria-label "New todo"}]
               [:button {:type "submit"} "Add"]]
"""
    + s[end:]
)
swap(
    """                      [:span {:class "title"} ?title]""",
    """                      [:input {:class "title" :aria-label "Title" :value ?title
                               :onchange (:todo/rename! {:item ?todo :title .target.value})}]""",
)
swap(
    """; The todos: each title, with the label of the layer it came from, and
; whether it is done, which may come from another layer.""",
    """; The todos: each title, typed over to rename it, with the label of the
; layer it came from, and whether it is done, which may come from another
; layer. Above them, a form adds one.""",
)
p.write_text(s)
