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

## Added later the same day

On picks: "we need to also figure out how to go about electors like
last". On a layer as a parameter, so a rule can for example write to
every channel tagged `:friend`: "we had that with concept but it's less
clear without it maybe something like"

```clojure
(claim (?channel :invite/post {:subject text :body text})
  {:the :app/message :in ?channel})
```

On several definitions: "perhaps queries should just conjoin like rules
do which would I think simplify things. Where I don't want conjoining is
views though because if I define one view and then define another view
on the same relation, during render I don't want to wonder which one
will be rendered, well I actually don't want to derive two views either.
In fact that is also true for having :html and :tui views somehow we
need to make sure that only relevant one is computed".

What the notation does today (read at `7aea9d73`):

- A line's `cardinality: :one` reads the last written and `:many` reads
  all. `max` and `min` are written on the value at the read,
  `(list/size ?l is: (max ?n))`, and a listed type `as: [:done :open]`
  gives the order they rank by (`tests/lines.rs`).
- A layer is a parameter of a line: `(xyz.note/text of: ?t is: ?x in: ?l)`
  binds it on a read and names it on a write (`tests/layers.rs`).

## A layer chosen at run time, for a fact with an entity

The maintainer, 2026-12-04: "I think both of these would work fine"
(as written, the second is missing its opening parenthesis and spells
the name two ways):

```clojure
(claim ({:in ?channel :of entity} :memo/post text)
  {:the :memo/post :in ?channel})

(claim entity :memp/post2 {:to ?channel :message text})
  {:the :memo/post :in ?channel})
```

The first puts the layer in the subject, beside the entity. The second
puts it in the value, beside what is stored. In both, the claim's head
binds `?channel` and its map says the fact is stored `:in` it.

## A whole command the palette can invoke (supervising session, 2026-12-04, opinion)

Asked for by the maintainer: "sketch here whole command that pallet can
invoke", designed for what is right and not as a conversion. He doubts
that a caller should mint a command's entity, and floated a built-in
`invoke` that derives the invocation's entity from the payload.

```clj
; Rename a notebook.
(claim (entity :notebook/retitle {:subject entity   ; The notebook.
                                  :title text})     ; The new heading.
  {:the :xyz.tonk.notebook/retitle :in :control :cardinality :many})

; What it does.
(assert [(?notebook :notebook/title ?title)
         (?call :command/status :done)]
  (?call :notebook/retitle {:subject ?notebook :title ?title}))

; How the palette says it: Tonk's facts about the command.
(assert [(:notebook/retitle :palette/verb "rename")
         (:notebook/retitle :palette/verb "retitle")
         (:notebook/retitle :palette/role {:subject :object :title :goal})])

; Where it can be offered, and with what already filled in.
(query (?site :palette/offer {:command :notebook/retitle
                              :with {:subject ?notebook}})
  (?site :site/concept :notebook/route)
  (?site :notebook/route {:entity ?notebook}))

; One offer per component: what "install" can be said of.
(query (?site :palette/offer {:command :library/install
                              :with {:component ?component}})
  (?component :library.component/name _))

; Invoking, from markup or script. Nobody writes the subject.
:ontitlechange (invoke :notebook/retitle {:subject .detail.notebook :title .detail.title})
```

- The subject of an invocation is an entity `invoke` derives from the
  command's name and its payload. The caller gets it back and reads a
  receipt on it; a rule has it as `?call`.
- An offer is a plain query. Every definition of `:palette/offer`
  contributes. Its `:with` is a part of the command's record.
- The `intent` entity (one per palette opening and command) goes: an
  offer hangs on the site.

## Invocation, the maintainer's sketches (2026-12-04)

First, before reading the section above:

```clj
(claim (:invoke :todo/create {:title text})
  {:the :command/invoke :cardinality :many :in :control})

(assert
  (?invocation :invocation/command {:command ?command :parameters ?parameters})
  (:invoke ?command ?parameters)
  (?invocation entity/from {:command ?command :parameters ?parameters}))
```

Then, put together, verbatim (he writes `retitle` and `rename` for one
command):

```clj
(clame (:invoke! :notebook/rename {:title text :subject entity})
  :palette/verb ("rename" "retitle")
  :palette/role {:subject :object :title :goal}

  {:the :app.notebook/rename :cardinality :many :in :control})

(claim (entity :perform! {name ?command})
  {:the :tonk.command/perform :cardinality :many})

(assert
  ;; Produces command invocation when :invoke relation
  ;; is asserted
  (?invocation :perform! {?name ?command})
  ;; When we have named command invoked
  (:invoke! ?name ?command)
  (?invocation entity/from {?name ?command}))

(assert
  :db/name :rename-notebook

  [(?notebook :notebook/title ?title) (?task :command/status :done)]
  (?task :perform! {:notebook/retitle {:subject ?notebook :title ?title}}))

(assert (:invoke! :notebook/rename {:title "Hello world" :subject note:book }))
```

Maintainer: "I think we should allow associating attributes to
definitions." This is the direction for invocations; it replaces the
built-in `invoke` of the section above. Open under it (supervising
session): the layer of `:perform!` and of receipts; how a caller learns
the invocation's entity; whether attributes written on a definition are
part of its identity.

## Routes (supervising session, 2026-12-04, opinion)

Today (Tonk, `guide-routes.md`): a `route!` row holds a path and a
concept; the worker matches the tab's path, stamps the site entity with
the route model as `site/concept` and each capture as
`xyz.tonk.site/<name>`; the page renders `model={concept}` on the site.
A route model is a pinned concept over site attributes.

With attributes on definitions, a route is a page with a path:

```clj
; One note on its own page.
(query (?site :notes/note-page ?view)
  :route/path "/notes/{note}"
  (?site :site/param {:note ?note})
  (?note :note/title ?title :note/body ?body)
  (?view :html/render [:article [:h1 ?title] [:p ?body]]))
```

- No route row, no route model, no pin, and no relation name held as a
  value: the path is a fact about the page's definition.
- The router (Tonk's code) reads the `:route/path` facts, matches, writes
  the captures on the site as one keyed collection `:site/param`, and
  subscribes to the matched definition by its entity.
- The default routes (`/<model>`, `/<entity>@<model>`) are the router
  looking a name up in the space's bindings and subscribing by entity.
  The notation gains no form for calling a relation held in a variable.

## A view as its own form, on a concept (supervising session, 2026-12-04)

The maintainer's leaning: `query` is called `concept`; a view is a
separate form defined on a concept; there is one view of a kind.
Nothing here is decided.

```clj
; Two ways to be a card: a to-do, and an event shown as one.
(concept (?todo :todo/card {:title ?title :status ?status})
  (?todo :todo/title ?title :todo/status ?status))

(concept (?event :todo/card {:title ?title :status :todo})
  (?event :calendar/summary ?title))

; One way to show a card of this kind. It has no premises of its own:
; its head reads the concept, and it draws each row the concept gives.
(view (?todo :todo/card {:title ?title :status ?status})
  :kind :html/card

  [:article
    [:h1 ?title]
    [:p ?status]])

; A page is a view too, of a kind the router knows.
(concept (?site :todo/page {:todo ?todo})
  (?site :site/param {:todo ?todo}))

(view (?site :todo/page {:todo ?todo})
  :kind :html/page
  :route/path "/todos/{todo}"

  [:main (view :html/card (?todo :todo/card))])
```

What it settles:

- Alternatives live in concepts, and a view draws whatever row any of
  them gives.
- A second `(view …)` of the same concept and kind replaces the first,
  so an application overrides a library's view by defining its own.
- `:route/path` moves from the query to the view.

What it leaves open:

- What a kind is. Here it is a keyword naming the place a view is for
  (`:html/card`, `:html/page`, later a terminal's). The alternative is
  that the kind is the form's own word, `(html/card …)`.
- Whether a view may have premises beyond its head. Here it may not, so
  everything a view shows comes from its concept.
- How one view places another. Here `(view :html/card (?todo
  :todo/card))` inside markup, by kind and concept.
- How a repeat is written, now that a view has no premises to repeat
  over.

## A view whose kind is a member of its head (maintainer, 2026-12-04)

Of the sketch above: "I'm not sure I like how :html/page is a :kind in
declaration and something like a parameter elsewhere perhaps something
like this instead". Verbatim:

```clj
(view (?list :todo/list {:html [:ul {:data-id ?list} ... ?todo] })
  
  (?item :todo/list ?list)
  (?item :todo/item {:html ?todo :show :card}))

(view (?item :todo/item {:html ?view :show :card}))
  (?item :todo/checked ?checked :todo/title ?title)
  
  (?view
    =
    [:li {:data-id ?item}
      [:input {:type :checkbox :checked ?checked }]
      [:span ?title]]))
```

As the supervising session reads it:

- A view's head has a concept's shape: a subject, a name and a record.
  The markup is a member of the record, `:html`.
- What the sketch above called a kind is another member, `:show :card`,
  written the same way where the view is defined and where it is read.
- A view has premises, and reads relations and other views alike. One
  view places another by reading its `:html` member.
- `... ?todo` in markup places every value of `?todo`.
- Markup is written in the head, or bound in a premise with `=`.

## Three ways to name a view (supervising session, 2026-12-04)

Asked for alternatives to a view and a relation sharing one name. None
is decided.

**A. One word, two kinds of name.** The maintainer's sketch as written.
A read is of a view exactly when its record names `:html`.

```clj
(?item :todo/list ?list)              ; the relation
(?list :todo/list {:html ?markup})    ; the view
```

**B. The medium is the relation, the view's name is a key.** `:html` is
a relation the runtime has, a keyed collection from a view's name to
markup, one per key.

```clj
(view (?item :html {:todo/card [:li {:data-id ?item}
                                 [:input {:type :checkbox :checked ?checked}]
                                 [:span ?title]]})
  (?item :todo/checked ?checked :todo/title ?title))

(view (?list :html {:todo/list [:ul {:data-id ?list} ... ?todo]})
  (?item :todo/list ?list)
  (?item :html {:todo/card ?todo}))
```

**C. A view is a concept whose value is markup, under its own name.**

```clj
(view (?item :todo.html/card [:li …])
  (?item :todo/checked ?checked :todo/title ?title))

(view (?list :todo.html/list [:ul {:data-id ?list} ... ?todo])
  (?item :todo/list ?list)
  (?item :todo.html/card ?todo))
```
