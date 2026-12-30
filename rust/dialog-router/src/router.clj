; Pages by address: what a router reads and writes, and the form a page is
; written in.

; A path that leads to a page, said of the page's name: what the router reads.
; One flat list: `:notes` and `?id` are each what stands between two slashes, a
; variable with a type takes a whole value of it, slashes included, a text stands
; beside its neighbours with no slash, and `... ?rest` is the parts that are left.
(concept :page/path :the router.dialog/path :as any)

; The path a tab has open, as the router puts it on the tab: a list of what
; stands between the slashes, each variable's value in its place.
(concept :route/at :the router.dialog/at :as any)

; The path of the page open in a tab, the condition of a route.
(concept :route/path :the router.dialog/route :as any)
(rule (deduce (?tab :route/path ?path))
  (?tab :route/at ?path :in :session))

; A page and its path, one form:
;   (view/route (?tab :notes/page ?view)
;     (?tab :route/path [:notes (entity ?note)])
;     (?view = [:note-card {:entity ?note}]))
(deduce {:when #{(?f :syntax-form `(view/route (?tab ?name ?view) ... ?p))}
 :assert #{(?f :syntax-expansion* `(route/find (?tab ?name ?view) [] ... ?p))}})

(deduce {:when #{(?f :syntax-form `(route/find (?tab ?name ?view) [... ?b] (?tab :route/path [... ?piece]) ... ?rest))}
 :assert #{(?f :syntax-expansion* `(assert (?name :page/path '[... ?piece])))
           (?f :syntax-expansion* `(route/rest (?tab ?name ?view) [... ?b (?tab :route/path [... ?piece])] ... ?rest))}})

(deduce {:when #{(?f :syntax-form `(route/find (?tab ?name ?view) [... ?b] ?p ... ?rest))
                 (unless (?f :syntax-form `(route/find _ _ (_ :route/path [... _]) ... _)))}
 :assert #{(?f :syntax-expansion* `(route/find (?tab ?name ?view) [... ?b ?p] ... ?rest))}})

(rule (deduce (?f :syntax-error* {:at ?f :reason "a route needs its path as a condition, (?tab :route/path [:console :tasks])"}))
  (?f :syntax-form `(route/find _ [... _])))

(rule (deduce (?f :syntax-error* {:at ?p :reason "a route has one path: write one route for each, which read the same view"}))
  (?f :syntax-form `(route/rest _ _ ?p ... _))
  (?f :syntax-form `(route/rest _ _ (_ :route/path _) ... _)))

(deduce {:when #{(?f :syntax-form `(route/rest (?tab ?name ?view) [... ?b] ?p ... ?rest))
                 (unless (?f :syntax-form `(route/rest _ _ (_ :route/path _) ... _)))}
 :assert #{(?f :syntax-expansion* `(route/rest (?tab ?name ?view) [... ?b ?p] ... ?rest))}})

(deduce {:when #{(?f :syntax-form `(route/rest (?tab ?name ?view) [... ?b]))}
 :assert #{(?f :syntax-expansion* `(view/html (?tab ?name ?view) ... ?b))}})
