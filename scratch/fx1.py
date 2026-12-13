def edit(p, pairs):
    s = open(p).read()
    for a, b in pairs:
        assert a in s, (p, a[:150])
        s = s.replace(a, b, 1)
    open(p, 'w').write(s)

edit('rust/dialog-notation/tests/fixtures/layered-todo.clj', [
('''(claim (:todo/done boolean) :app.todo/done)

(assert (memory: :layer/label "Base" :layer/rank 0))''', '''(claim (:todo/done boolean) :app.todo/done)

; Where the sidebar lists each layer, by rank: a keyed collection kept
; beside the ranks, which the sidebar's rows stand in the order of. A key
; is a name, so a rank is written `r` and past 1000, where text sorts as
; the number does, for 9000 layers. (A keyed collection a rule derives
; reads back empty in another rule's body, so this one is stored.)
(claim (:sidebar/at {text entity} :in :memory) :app.sidebar/at)

(assert (memory: :layer/label "Base" :layer/rank 0))
(assert (cfg:sidebar :sidebar/at {"r1000" :memory}))'''),
('''(assert (?layer :layer/type :branch :layer/label ?name :layer/rank ?rank)
  (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:rank ?top})
  ({:of ?top :with 1} math/sum ?rank))''', '''(assert* [(?layer :layer/type :branch :layer/label ?name :layer/rank ?rank)
          (cfg:sidebar :sidebar/at {?key ?layer})]
  (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:rank ?top})
  ({:of ?top :with 1} math/sum ?rank)
  ({:of ?rank :with 1000} math/sum ?place)
  ({:value ?place} text/from ?number)
  ({:first "r" :second ?number} text/concatenate ?key))'''),
('''(assert* [(?layer :layer/rank ?theirs) (?other :layer/rank ?mine)]
  (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/rank ?mine)
  (?layer :layer/below {:layer ?other :rank ?theirs}))
(assert* [(?layer :layer/rank ?theirs) (?other :layer/rank ?mine)]
  (_ :todo/raise-layer! {:layer ?layer})
  (?layer :layer/rank ?mine)
  (?other :layer/below {:layer ?layer})
  (?other :layer/rank ?theirs))''', '''(assert* [(?layer :layer/rank ?theirs) (?other :layer/rank ?mine)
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
  (cfg:sidebar :sidebar/at {?there ?other}))'''),
('''; The sidebar: every layer, hidden ones too, by rank. Each says whether
; it is shown, which one edits go to, and moves up or down: a layer is
; told apart by itself, and stands in the order of its rank, so a change
; of rank moves its row, which stays the row it was. Below them, a form
; names a new layer.
(view (cfg:sidebar :todo/sidebar {:html ?html})
  (cfg:sidebar :sidebar/top _)
  (?layer :layer/label ?label''', '''; The sidebar: every layer, hidden ones too, by rank. Each says whether
; it is shown, which one edits go to, and moves up or down: a layer is
; told apart by itself, and stands in the order of its key in the
; sidebar's keyed collection, so raising or lowering it moves its row,
; which stays the row it was. Below them, a form names a new layer.
(view (cfg:sidebar :todo/sidebar {:html ?html})
  (cfg:sidebar :sidebar/top _)
  (cfg:sidebar :sidebar/at {?key ?layer})
  (?layer :layer/label ?label'''),
('''                        "Down"]]
                  key: ?layer by: ?rank)]''', '''                        "Down"]])]'''),
('''; layer. A todo is told apart by itself, so a title typed over, or taken
; from another layer, changes its row in place. Above them, a form adds
; one.''', '''; layer. A todo is told apart by itself, so a title typed over, or taken
; from another layer, changes its row in place; the todos stand in the
; order of their entities. Above them, a form adds one.'''),
('''                        ?label]]
                  key: ?todo)]]))''', '''                        ?label]])]]))'''),
])

edit('rust/dialog-notation/tests/fixtures/haiku-list.clj', [
('''                        [:button {:onclick (:todo/complete {:todo ?todo})} "Done"]]
                       key: ?todo by: ?position)]]))''', '''                        [:button {:onclick (:todo/complete {:todo ?todo})} "Done"]])]]))'''),
])

edit('rust/dialog-notation/tests/fixtures/chat-list.clj', [
('''; A page's list of channels, ordered by name: each `#name` and its count,
; and a click opens it on the page.''', '''; A page's list of channels, each `#name` and its count, and a click
; opens it on the page. A channel is told apart by itself, and the
; channels stand in the order of their entities: an order of its own is a
; keyed collection the list would read.'''),
('''                    [:span {:class "chat-count"} ?head]]
                  key: ?c by: ?name)]))''', '''                    [:span {:class "chat-count"} ?head]])]))'''),
('''; A page: its list of channels, and the open channel's name, its lines,
; in the order of its log's keys, in a 1000px box, and a form to post.
; The section shows the channel, `:data-channel ?c`, so the channel is
; the page's: a variable the page does not show and its lines reach as
; near as the page does is the lines', and the name read of it would
; then be no part of the page.''', '''; A page: its list of channels, and the open channel's name, its lines,
; in the order of its log's keys, in a 1000px box, and a form to post.'''),
('''             [:section {:class "chat-channel-view" :data-channel ?c}''', '''             [:section {:class "chat-channel-view"}'''),
('''                 (... ?line key: ?m by: ?k)]''', '''                 (... ?line)]'''),
])
