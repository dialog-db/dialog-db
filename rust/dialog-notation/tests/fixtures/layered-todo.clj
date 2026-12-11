; Durable layer metadata stays in the primary so hidden layers can still
; appear in the sidebar. The edit destination is an application fact.
(command (:todo/create-layer! {:layer entity :label text :tint text}) :app.todo/create-layer)
(induce {:when #{(_ :todo/create-layer! {:layer ?layer :label ?label :tint ?tint})}
         :assert #{(:memory claim/one {:the :dialog.layer/type :of ?layer :is branch:})
                   (:memory claim/one {:the :app.layer/label :of ?layer :is ?label})
                   (:memory claim/one {:the :app.layer/tint :of ?layer :is ?tint})}})

(command (:todo/select-layer! {:layer entity}) :app.todo/select-layer)
(induce {:when #{(_ :todo/select-layer! {:layer ?layer})}
         :assert #{(:session claim/one {:the :app.todo/destination :of cfg:sidebar :is ?layer})}})

(command (:todo/rename! {:item entity :title text}) :app.todo/rename)
(induce {:when #{(_ :todo/rename! {:item ?todo :title ?title})
                 (:session claim/one {:the :app.todo/destination :of cfg:sidebar :is ?destination})}
         :assert #{(?destination claim/one {:the :app.todo/title :of ?todo :is ?title})}})

(induce {:assert #{(:memory claim/one {:the :app.todo/title :of todo:milk :is "Milk"})}})

(query (todo/layer ?layer is: ?line)
  (:memory claim/one {:the :app.layer/label :of ?layer :is (text ?label)})
  (:memory claim/one {:the :app.layer/tint :of ?layer :is (text ?tint)})
  (view ?line [:li {:title ?tint} ?label]))
(select (todo/layer ?layer is: ?line))

(query (todo/line ?todo is: ?line)
  (:session claim/one {:the :app.todo/destination :of cfg:sidebar :is ?layer})
  (?layer claim/one {:the :app.todo/title :of ?todo :is (text ?title)})
  (view ?line [:p ?title]))
(select (todo/line ?todo is: ?line))
