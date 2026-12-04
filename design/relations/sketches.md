# The sketches, as the maintainer gave them (2026-12-04)

Kept as written, typos included, so later readings can be checked
against them. Notes under each are the supervising session's.

## First spelling: `(name ?subject : ?value)`

```clojure
(claim (todo/title entity : text)
  {:the :app.todo/title :cardinality: :one})

(claim (todo/status entity : [:done :pending])
  {:the :app.todo/status :cardinality :one})

(claim (todo/list entity : entity)
  {:the :app.list/item :cardinality :many})

(claim (create :todo : { :title text })
  {:the :app.todo/create :in :control :cardinality :many})

(query (todo/list ?list : {:todo (distinct ?todo)})
  (todo/list ?item : ?list)
  (todo/item ?item : ?todo))

(query (todo/item ?todo : {:title ?title :status ?status})
  (todo/title ?todo : ?title)
  (todo/stauts ?todo : ?status))

(query (todo/checked ?todo : true)
  (todo/status ?todo : :done))

(query (todo/checked ?todo : false)
  (todo/status ?todo : ?status)
  (unless (= ?status :done)))

(query (todo/list ?list : (html ?view)})
  (render
    ?view
    [:ul {:data-id ?list}
      ... (:html (todo/item ?todo))]))

(query (todo/item ?item : (html ?view))
  (render
    ?view
    [:li {:data-id ?item}
      [:input {:type :checkbox :checked (todo/checked ?item) }]
      [:span (todo/title ?item)]]))

(assert
  [(todo/title ?todo : ?title)
   (todo/status ?todo : :todo)]

  (create :todo : { :title ?title })
  (= (entity/from { :title ?title :status :todo }) ?todo))

(claim (todo/complete entity : boolean)
  {:the :app.todo/complete :cardinality :one})

(deduce
   [(todo/complete ?todo : true)]
   (todo/status ?todo : :done))

(query (user ?i : {name: ?name alias: ?alias})
  (user/name ?i : ?name)
  (user/alias ?i : (option ?alias)))
```

(The command line is as he corrected it: `(create :todo : {…})`, not
`from:`.)

## Second spelling: `(?subject :name ?value …)`

```clojure
(claim (entity :todo/title text)
  {:the :app.todo/title :cardinality: :one})

(claim (entity :todo/status [:done :pending])
  {:the :app.todo/status :cardinality :one})

(claim (entity :todo/list entity)
  {:the :app.list/item :cardinality :many})

(claim ([:action] :todo/create { :title text })
  {:the :app.todo/create :in :control :cardinality :many})

(query (?list :todo/list {:todo (distinct ?todo)})
  (?item :todo/list ?list)
  (?item :todo/item ?todo))

(query (?todo :todo/item {:title ?title :status ?status})
  (?todo :todo/title ?title
         :todo/stauts ?status))

(query (?todo :todo/checked true)
  (?todo :todo/status :done))

(query (?todo :todo/checked false)
  (?todo :todo/status ?status)
  (unless (?status = :done)))

(query (?list :todo/list ?view)
  (?item :todo/list ?list)
  (?item :todo/item {:html/render {:html/render ?todo}})
  (?view
    :html/render
    [:ul {:data-id ?list} ... todo]))

(query (?item :todo/item ?view))
  (?item
    :todo/checked ?checked
    :todo/title ?title)

  (?view
    :html/render
    [:li {:data-id ?item}
      [:input {:type :checkbox :checked ?checked }]
      [:span ?title]]))

(assert
  (?todo :todo/title ?title :todo/status :todo)

  (:action :todo/create { :title ?title })
  ({ :title ?title :status :todo } entity/from ?todo))
```

## What he said about them

- Two definitions of `todo/checked`, for `true` and `false`, are a
  disjunction: "I said queries can't form conjunctions and here they do
  not they define disjunction."
- Derived facts are a `deduce` with a list of facts as its head.
- A command with a rule is how a whole to-do is constructed; that is
  where "every field is said" lives.
- On retraction: "I think our rules probably need names so we could
  retract them. alternatively retracting a claim rule asserts / retracts
  could disable it like we were planning on doing for concepts. But I'm
  kind of thinking that maybe we don't need to disable by attribute not
  sure".
- On the word: "I like claim here because it defines precisely a claim
  that you can lookup or assert. We could also call it a fact I suppose."
- On views per renderer: "seems like the same thing except we put
  decorator elsewhere".
- Optional belongs to the read: `(user/alias ?i : (option ?alias))`. "I
  don't think optional claim makes sense".
