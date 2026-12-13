p='rust/dialog-notation/tests/fixtures/layered-todo.clj'
s=open(p).read()
def rep(a,b):
    global s
    assert a in s, a
    s=s.replace(a,b)
rep('''; Where the sidebar lists each layer, by rank: a keyed collection kept
; beside the ranks. A key is a name, so a rank is written `r` and past
; 1000, where text sorts as the number does, for 9000 layers. (A keyed
; collection a rule derives reads back empty in another rule's body, so
; this one is stored.)
(claim (:sidebar/at {text entity} :in :memory) :app.sidebar/at)

''','')
rep('''(assert (cfg:sidebar :sidebar/at {"r1000" :memory}))
''','')
rep('''(assert* [(?layer :layer/type :branch :layer/label ?name :layer/rank ?rank)
          (cfg:sidebar :sidebar/at {?key ?layer})]
  (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:rank ?top})
  ({:of ?top :with 1} math/sum ?rank)
  ({:of ?rank :with 1000} math/sum ?place)
  ({:value ?place} text/from ?number)
  ({:first "r" :second ?number} text/concatenate ?key))''','''(assert (?layer :layer/type :branch :layer/label ?name :layer/rank ?rank)
  (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:rank ?top})
  ({:of ?top :with 1} math/sum ?rank))''')
rep('''(assert* [(?layer :layer/rank ?theirs) (?other :layer/rank ?mine)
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
  (cfg:sidebar :sidebar/at {?there ?other}))''','''(assert* [(?layer :layer/rank ?theirs) (?other :layer/rank ?mine)]
  (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/rank ?mine)
  (?layer :layer/below {:layer ?other :rank ?theirs}))
(assert* [(?layer :layer/rank ?theirs) (?other :layer/rank ?mine)]
  (_ :todo/raise-layer! {:layer ?layer})
  (?layer :layer/rank ?mine)
  (?other :layer/below {:layer ?layer})
  (?other :layer/rank ?theirs))''')
rep('''; The sidebar: every layer, hidden ones too, top first. Each says
; whether it is shown, which one edits go to, and moves up or down. Below
; them, a form names a new layer.
(view (cfg:sidebar :todo/sidebar {:html ?html})
  (cfg:sidebar :sidebar/top _)
  (cfg:sidebar :sidebar/at {?key ?layer})
  (?layer :layer/label ?label''','''; The sidebar: every layer, hidden ones too, by rank. Each says whether
; it is shown, which one edits go to, and moves up or down: a layer is
; told apart by itself, and stands in the order of its rank, so a change
; of rank moves its row, which stays the row it was. Below them, a form
; names a new layer.
(view (cfg:sidebar :todo/sidebar {:html ?html})
  (cfg:sidebar :sidebar/top _)
  (?layer :layer/label ?label''')
rep('''                        "Down"]])]''','''                        "Down"]]
                  key: ?layer by: ?rank)]''')
rep('''; The todos: each title, typed over to rename it, with the label of the
; layer it came from, and whether it is done, which may come from another
; layer. Above them, a form adds one.''','''; The todos: each title, typed over to rename it, with the label of the
; layer it came from, and whether it is done, which may come from another
; layer. A todo is told apart by itself, so a title typed over, or taken
; from another layer, changes its row in place. Above them, a form adds
; one.''')
rep('''                        ?label]])]]))''','''                        ?label]]
                  key: ?todo)]]))''')
open(p,'w').write(s)
