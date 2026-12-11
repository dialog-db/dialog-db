(claim (:layer/type entity :in :memory) :dialog.layer/type)
(claim (:layer/label text :in :memory) :app.layer/label)
(claim (:layer/tint text :in :memory) :app.layer/tint)
(claim (:sidebar/destination entity :in :session) :app.todo/destination)
(claim (:todo/title text) :app.todo/title)

(command (:todo/create-layer! {:layer entity :label text :tint text}) :app.todo/create-layer)
(command (:todo/select-layer! {:layer entity}) :app.todo/select-layer)
(command (:todo/rename! {:item entity :title text}) :app.todo/rename)

(assert (?layer :layer/type :branch :layer/label ?label :layer/tint ?tint)
  (_ :todo/create-layer! {:layer ?layer :label ?label :tint ?tint}))

(assert (cfg:sidebar :sidebar/destination ?layer)
  (_ :todo/select-layer! {:layer ?layer}))

(assert (?todo :todo/title ?title :in ?layer)
  (_ :todo/rename! {:item ?todo :title ?title})
  (cfg:sidebar :sidebar/destination ?layer))

(assert (todo:milk :todo/title "Milk" :in :memory))

(concept (?todo :todo/selected-title {:title ?title})
  (cfg:sidebar :sidebar/destination ?layer)
  (?todo :todo/title ?title :in ?layer))

(view (?layer :layer/row {:html ?html})
  (?layer :layer/label ?label :layer/tint ?tint)
  (?html = [:li {:title ?tint} ?label]))

(view (?todo :todo/line {:html ?html})
  (?todo :todo/selected-title {:title ?title})
  (?html = [:p ?title]))

(select (?layer :layer/row {:html ?html}))
(select (?todo :todo/line {:html ?html}))
