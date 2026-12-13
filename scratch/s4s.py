p='rust/dialog-notation/tests/fixtures/haiku-list.clj'
s=open(p).read()
a='''; The list shown. Its markup repeats a row for each task, `(... …)`, so
; the view is two rules: one lists the rows by the position each task
; sits at, and one draws the list around them, with no rows too.
(claim (:list/view {:html any}) {:the :app.list/view :cardinality :many})
(view (?list :list/view {:html ?view})
  (?list :list/name ?name)
  (?list :list/item {?position ?todo})
  (?todo :todo/title ?title :todo/status ?status)
  (?view = [:section [:h1 ?name]
             [:ul (... [:li [:span ?status] ?title
                        [:button {:onclick (:todo/complete {:todo ?todo})} "Done"]])]]))'''
assert a in s
s=s.replace(a,'''; The list shown. Its markup repeats a row for each task, `(... …)`, so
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
                       key: ?todo by: ?position)]]))''')
open(p,'w').write(s)
