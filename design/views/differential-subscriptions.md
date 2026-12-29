# Differential subscriptions: a select's value and its changes are one thing

**Phase: Designing.** Decided in direction by the maintainer on 2026-12-12
(`design/notation-integration.md`, §6): milestone 1 is done on this
design, not on the view-specific bridge. This note proposes the model, the
change notation, the hard cases and a staged build. It is grounded in the
code at `feat/layered-todo-m1`. The coordinator's review of 2026-12-12
fixed a repeat's value, path slots and the scope (each a row of that
§6). How a repetition is written is the spread of rows of §3.11, the
maintainer's leaning of 2026-12-13, to confirm; the explicit repeat
`(... ROW)` and its implicit-key warning are retired. Implicit
repetition (§3.2) is on hold.

## 1. The model

A **view is not special.** `(view/html (?s :rel ?h) premises… (?h =
TREE))` is sugar for a deductive rule whose head derives a tree value.
Markup is one kind of tree value. A record, a list and a keyed collection
are others.

A rule's text gives its result a **static shape**, the literal pattern
with holes and repeats:

- a **scalar** hole (`?title`) is replaced whole;
- a **record** literal (`{:title ?t :done ?d}`) changes field by field;
- a **repeat**, a spread of rows (`... {?k X}` or `... (distinct X)`, §3.11), is
  a collection of rows. Its rows are added,
  removed or updated by identity, natural and never written, and moved
  when the key of the entry that orders them changes (§3.1). It nests
  to any depth, and a level can hold several repeats side by side;
- an **opaque** value (a formula's whole string, a list built by `list`, a
  value passed through a variable whose structure the text does not spell
  out) is a scalar: replaced whole.

Differentials are as fine as the structure the rule text spells out, and
no finer. This is the change structure of Cai et al. ("A Theory of Changes
for Higher-Order Languages"), restricted to first-order shapes. It matches
purescript-incremental-functions' `Atomic`/`IRecord`/`IMap`/`IArray` and
purescript-sdom's static shape over uniform arrays.

**One meaning, two ways to ask.** A `select` returns the value. A
subscription to the same select returns that value first, as edits from
nothing, then the changes to it. Folding the edits of a subscription from
nothing gives exactly the value the select returns, after every change.
That equation is the conformance test (`tests/conformance.rs`, stage 1).

**A repeat's value is the ordered sequence of its rows**, in the order of
the key of the entry that introduces them, else of identity (§3.1). Where the repeat is a child of a tuple (markup),
its rows are spliced into the tuple in its place. Where it is the value of
a record field, they are a vector. Keys appear in change paths and never
in the value: a rule that wants a row's key in its value writes it into
the row (`{:id ?c :title ?ct}`). A map keyed by identity would lose the
order an entry's key gives, and the equation above could not hold. A host that
folds edits into a value therefore keeps each row's identity beside the
value, as `Mount` keeps paths beside holes.

**The change is derived from the change, never by diffing two values.** A
repeat is a level of the engine's leveled subscriptions. A level's rows
are kept by their key, and a changed fact reaches only the levels whose
premises read it. A level batch becomes `Edit`s addressed by key path
(`view::mount::Mount`). This machinery exists today. What changes is where
a plan comes from. It came from a `view` form, through a second
lowering (`phase/ask/view.rs`, deleted in stage 4). Under this design it comes from any
structured result pattern: a select's, or a rule head's
record/list/keyed literal with variables and repeats.

**Edits are host-neutral.** `Mount`/`Edit` address rows by key path and
know nothing of HTML. A host adapts them: `dialog-html` maps a tree whose
nodes are `[:tag {attrs} children…]` to DOM operations, and a test host
applies them to a value. A handler is data in the tree: a command with row
values and event reads. The binding id a page sees is the DOM host's
concern.

**Identity and order are separate.** A row's identity is what makes it
distinct in the rule: the variables of its part that nothing above it
determines, natural and never written (§3.1). A row's position is an
order value, the key of the entry of a keyed collection or positional
relation that introduces it. A change of the order value alone is a
`Move` of the same row. That closes the reorder gap in the structure
itself, not in the todo notebook.

### The change notation

A change is a form over a key path. A path is a vector of steps:

- a field step is a keyword, `:title`;
- a static position in a tuple is its index, the tag at 0: in
  `[:li {:class "x"} ?t]`, the attributes are `1` and `?t` is `2`;
- a row of a repeat is `(... KEY)`, its identity, **after the step that
  names the repeat's own slot**: the field whose value it is, or its
  static index in the tuple that holds it.

The slot step is what keeps a path unambiguous where a tuple holds two
repeats, or static children around one. In
`[:ul [:li "head"] ... (distinct A) ... (distinct B)]` a row of the first repeat is
`[2 (... a:1)]` and a row of the second is `[3 (... b:1)]`: a spread
counts as one position of the tuple it is written in, whatever number of
rows it splices there. A record field names its repeat already,
`[:items (... item:a)]`.

`Mount` and `Edit` already address rows so. A `mount::Step` is a chain
and a row key, and a chain with its depth names exactly one repeat; the
repeat's static slot is `places::Repeat::{at, slot}`. Two sibling
repeats are two chains, so their rows never share a step. What the
notation adds is printing that slot as the step before `(... KEY)`.

```clojure
(set    [:items (... item:a) :title] "Rye")               ; replace a scalar
(add    [:items (... item:c)] {:title "Tea" :done false}  ; a new row, its value
        :after item:b)                                    ; where it goes
(remove [:items (... item:a)])                            ; a row and all under it
(move   [:items (... item:c)] :after nil)                 ; first now; same row
```

These four are `Edit::{Set, Insert, Remove, Move}` written down.
`Edit::Set` carries several holes of one row. It prints as one `set` per
hole, or as one `set` of a record path with a partial record,
`(set [:items (... item:a)] {:title "Rye"})`. The notation is for tests,
for logs and for a person; hosts take `Edit`s.

Built: `Shaped::said` writes an `Edit` so, one `set` per hole in the
order the row shows them; a move within the same parent is written
`(move PATH :after K)` and one to another parent `(move FROM TO :after
K)`; the root's key is not written, and its first frame is its `set`s.
`tests/conformance.rs` pins example (i)'s edits, every step, in this
notation.

### Three worked examples

**(i) A structure that is not markup, three levels deep with siblings.**
Boards hold lists. Lists hold cards. A card holds its checklist items, in
a keyed collection of its own, and beside them its tags.

```clojure
(rule (?b :board/view {:name ?bn
                       :lists [... (distinct {:name ?ln
                                      :cards [... (distinct {:title ?ct
                                                     :items [... {?k {:text ?it :done ?id}}]
                                                     :tags  [... (distinct {:tag ?gt})]})]})]})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?c :card/items {?k ?i}) (?i :item/text ?it) (?i :item/done ?id)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
```

`[... (distinct V)]` and `[... {?k V}]` are repeats: `V` is the row. The rows
of a set are told apart by what they show, `?ln`, `?ct`, `?gt`, and stand
in the order of that. The items, a keyed spread, are told apart by their
entity `?i`, which determines what each shows, and stand in the order of
their key `?k` in the card's collection (§3.1, §3.11). This one has four
levels under the board: lists, cards, and under each card two sibling
repeats, items and tags. A repeat's row is a value: written as a
record, `{?k {:text ?it :done ?id}}`, it keeps its fields in the order
written.

**How premises are given out among repeats (built, `view/shape.rs`
`assign` and `view/shape/ways.rs`).** The premises are ways between
variables: `(?p :p/has* ?m) (?m :m/by ?a)` is a way from `?p` to `?a`
through `?m`. Each part, the root or a repeat, reads those that lead from
the rows above it to what it shows (#1362, #1393). Neither the order of the
premises nor how far one thing is from another plays a part. Four sentences
say which rows there are:

1. **What tells rows apart is what they show.** A set, `... (distinct ROW)`,
   has each row once, as `(distinct ?x)` has each value once: two that show
   the same are one (the maintainer, 2026-12-28, #2306: "it must be a set not
   list", and in pages too). What a row shows is what it writes outside the
   lists inside it, what a handler sends and what an element shows that may be
   left out with it. An element that is left out shows nothing, and tells
   nothing: in `[:li ?n (option [:em ?o ?p])]` a `?p` with no `?o` is not seen,
   so the row is told by `?p` as it is seen, which is nothing without `?o`
   (`view/shape/seen.rs`). A list inside the row holds everything that belongs to
   what the row shows, within the page and the rows around it. Over `(?p :p/has* ?s)
   (?s :s/has* ?m) (?m :m/by ?w) (?w :w/name ?n)`, in `... (distinct [:li ?n ...
   (distinct [:p ?m])])`, an author stands once, with their messages of every
   section.
   The subject's variables are the root's. What a row shows that a row above
   it shows is the one above's. So over `(?m :m/text ?x)` the row `[:li ?x]`
   stands once for each text, however many messages have it, and it goes with
   the last of them. A row that shows the message too, or sends it from a
   button, is one of the message, whose text changes in place. A row with a
   list inside is a group: `... (distinct [:p ?t ... (distinct [:li ?a])])` over
   `(?a :a/tag ?t)` has the things under each tag, and two shops of one name
   are one row with what either sells.
   A row that places **another rule's value** with a list or a count in it,
   `... (distinct ?r)`, shows that value whole: two shops of one name that
   sell other things are two rows, each with its own. What is no page is
   answered so by the rule it is stored as, in every program. A page puts the
   other view's text in place and never has the value whole, so there the row
   is one of what that view is drawn for. Two that are alike to the last item
   are then drawn twice, which is a limit of pages, not the rule
   (#2332).
   A **keyed** spread, `... {?k ROW}`, is no set. There a text or a number
   stands for what holds it, `?m` for the `?x`, an entry's key for whose entry
   it is, and what a formula or `=` gives for what holds that which it is
   given, so two things of one name are two rows. Its rows are told apart by
   its key too, whether or not the row writes it.
   What holds a value decides in both which premises a row reads (2 to 4):
   that it tells no two rows of a set apart changes nothing there.
2. **A list's rows follow from the premises, the page and the lists around
   it, and what is written inside its own row.** A row reads every premise on
   a way between two things it shows, or from one of them to the rows above,
   and what hangs on such a way: a condition, `(?m :m/pin _)`. What only a
   list inside the row shows, or needs for what it shows, is that list's: over
   `(?p :p/has* ?c) (?c :c/name ?n) (?c :c/has* ?m) (?m :m/text ?x)`, in `...
   (distinct [:p ?n ... (distinct [:li ?x])])`, a room stands with no message too, and with
   no list inside it is one of the rooms that have a message. The row keeps
   what holds it together and to the row it stands in: where two lists inside
   it could each take one of the only two ways to it, it asks for both. A list
   inside a list comes after it, and takes no row of the outer one away.
3. **What stands beside it changes nothing.** The rooms of the last example
   beside a list of the messages, `[:ul ... (distinct [:p ?n])] [:ul ... (distinct [:li
   ?x])]`, are those that have a message.
4. **What the page, or a row, determines is asked by that page or row, unless
   a list inside it shows what it leads to.** *Determines* is told from
   the name read (§3.1): `?c` of `(?p :p/one ?c)`, which reads the last
   value, and never of `(?p :p/has* ?c)`, which reads every one, whatever is
   stored. The entry at a key is determined by the key and whose entry it is,
   where the read gives one at each, so a row that shows only the key asks
   what is said of the entry.
   *Shows* is a list inside at any depth, and a count or another fold as well
   as the thing itself or a text it has one of, a name. One of many, a tag or
   a message, is something the thing has and does not stand for it: a page
   whose one author has no name, `(?p :p/by ?a) (?a :a/name _)`, is not there,
   whether its list is of the author's tags or of their messages. So over
   `(?p :p/one ?c) (?c :c/has* ?m) (?c :c/member* ?q)` a page with
   `... (distinct [:li ?m])` is there where the channel has a member, as a
   filter; with `... (distinct [:li ?q])` beside it the page stands with the
   messages, and the members are empty. `(unless (?c :c/closed _))` is asked
   by the page. It is the same for a row: of many rooms, `(?p :p/has* ?r)
   (?r :r/by ?o)`, each determines its owner.
   One more way to what a list goes through leads to what the list shows, so
   it is the list's and no such filter: with `(?c :c/by ?p)`, a page that its
   channel is not of stands with an empty list of messages, and so does each
   of two lists. What a row determines counts as the row here, so `(?o :o/by
   ?m) (?o :o/to* ?m)` are both the list's where the row shows a room, `?o` is
   its owner and the list goes on from `?m`. What ties the row to another
   thing stays the row's: over `(?p :p/has* ?m) (?m :m/by ?o) (?p :p/by ?o)`
   the messages are those of the page's author, whatever list inside goes on
   from `?o`.

Which part asks which premise is one definition (#1362), and `ways.rs` has no
other:

- **A part's own ways.** It asks the premises that tie a thing it shows to
  another that it shows or to the rows it stands in, and the nearest way to
  what is determined on those. What the page or a row determines is one thing
  with it, so a way between those two ties nothing. What a list inside shows
  is on no way of the row around it, as long as the row holds together, and
  to the row it stands in, without.
- **Each other premise is asked once on a line**, the page, the lists around
  a part, the part, and what is inside it. One that *hangs on one thing*, `(?a
  :a/name _)` or an `unless`, is asked by the outermost part that has the
  thing: a part has what it shows and what that determines, but what leads
  there through a thing that a list inside shows, and what its own ways find.
  One that is *one more way* between things had already is asked by the
  innermost part that goes through one of them, or by the page or row where
  no list does.

So two things hold that no sentence says. *A condition that holds takes nothing
away*: that the page asks one premise of `?c` moves no other. A condition needs
its thing, so `(unless (?a :a/hidden _))` of the page's author leaves out a
page with no author; and a list that nothing ties to the page is found by what
is said of what it shows, so there a premise more, or a thing more that a row
writes, can change which rows are found. And *writing one more thing takes no row away*:
nothing above asks whether a determined thing is written. Over `(?p :p/one ?c)
(?p :p/has* ?c) (?c :c/has* ?m)`, a page that has no `?c` stands with an empty
list of the messages, whether it writes `?c` or not. Where two ways to a thing
are equally near, both are asked.

Whether a list shows an entity or a text it has one of makes no difference to any
of the four (`tests/view.rs`,
`it_draws_the_rows_that_the_four_sentences_say`; `tests/support/model.rs`
works the rows out from the facts by the same four). What follows from them,
and what is refused:

5. *Everything else on a way is asked for and not kept*: there is one. An
   author whom two messages lead to stands once in `... (distinct [:li ?a])`,
   whether `:m/by` holds one value or many.
6. A premise between what two lists beside each other show is asked by each,
   of the things there are: over `(?p :p/has* ?a) (?p :p/to* ?b) (?a :a/block*
   ?b)` one list holds what blocks some `?b`, the other what some `?a`
   blocks. `unless` and a comparison bind nothing, so they are no way, and
   are read the same.
7. A page reads its subject itself. Where only its lists would, it reads the
   nearest thing it determines that they go through, `?c` of `(?app
   :app/channel ?c)`. A premise that no part reads would be refused as
   `ShapeError::Crossed`, and not left out in silence.
8. Each repeat reads a premise (`Unread` otherwise), and every variable a
   part shows is bound on its line (`Unbound` otherwise). A repeat tells
   its rows apart by its own variables that nothing above it determines
   (§3.1), and a keyed one orders them by the key of the entry that
   introduces them (`Ordered` where two would). A set promises no order, so
   any number of entries may lead to it.
9. The root reads its subject outside the repeats (`Unrooted`
   otherwise). The value of a subject is there for each subject the
   root's premises find, with its rows or with none (§3.4): a repeat with
   no rows stands empty. Where only a repeat reads the subject, nothing
   finds a subject with no rows, so its value with an empty repeat could
   never be derived, and removing its last row would remove the whole
   value rather than empty the repeat. Write what finds the subject
   outside the repeat: in `{:items [... {?p [:li ?title]}]}` over `(?list
   :list/item {?p ?todo}) (?todo :todo/title ?title)`, add `(?list
   :list/name _)`. Giving it the other meaning, a value only for a
   subject with at least one row, was considered and not taken: the last
   row's removal would be the root's, which the change notation and §3.4
   both say it is not (`tests/lists.rs`,
   `it_refuses_a_view_it_cannot_shape_and_writes_nothing`, by variant).
10. A shaped rule that places another's value calls it (§3.8). Any other
   read of a shaped rule's value reads what it is stored as (§3.12), as a
   read of any relation does. A shaped rule that reads its own value is
   refused as `Recursive`. Two rules of
   one document that keep one relation as a shape are refused as
   `Redefined`. A rule of a later document supersedes the one kept, as a
   notebook defined again does, and is warned of; the same rule again is
   the one kept. Both hold until the election of §3.3 is built
   (`tests/lists.rs`,
   `it_refuses_a_shaped_read_it_cannot_keep_and_writes_nothing`).

Each refusal is `Error::Shape` with the `ShapeError` variant that says
which, so a caller and a test tell them apart by variant.

Examples, each a test:

- Example (i) is kept: `?ln` brings `?l`, which holds it, and `?ct` brings
  `?c`; `(?c :card/items {?k ?i})` is on the way from a card to its items,
  and is read by them. The lists' rows are told apart by their name and those
  of the items, a keyed spread, by `?i`, and two items and two tags of one
  card are two rows each, never their product (`tests/conformance.rs`,
  `it_keeps_a_structure_four_levels_deep_as_its_rule_means_it` and
  `it_keeps_a_structure_of_records_as_its_rule_means_it`).
- A repeat joined on a variable the root reads and does not show is
  kept: in `{:owner ?n :items [... (distinct {:text ?it})]}` over `(?b
  :board/owner ?o) (?o :user/name ?n) (?i :item/owner ?o)`, `?o` holds the
  `?n` that the root shows, so it is the root's;
  `(?b :board/owner ?o)` stays at the root, and a board whose owner has
  no item has the value `{:owner "Ann" :items []}`
  (`it_keeps_a_repeat_joined_on_a_variable_the_root_reads`).
- Two repeats beside each other over the same rows are kept, each
  reading the premises: `[:div [:ul ... (distinct [:li ?title])] [:ol
  ... (distinct [:li ?title])]]` (`tests/lists.rs`).
- A premise between what two repeats beside each other show is read by
  each: in `{:items [... (distinct ?it)] :tags [... (distinct ?gt)]}` over `(?i :item/tag
  ?g)` the items are those that have a tag, and the tags those of an item
  (`it_reads_a_premise_between_two_repeats_beside_each_other_in_each`).

The select `(select (b:1 :board/view ?v))` asks what the rule is stored as
(§3.12) and returns the rows of each repeat as a vector, in order:

```clojure
{:name "Home"
 :lists [{:name "To do"
          :cards [{:title "Milk"
                   :items [{:text "2 L" :done false}]
                   :tags  [{:tag "shop"}]}]}]}
```

The keys `l:todo`, `c:1`, `i:1` and `g:1` are not in the value. They are
in the paths of the changes, which the fold keeps beside it.

The first frame of a subscription is the same value as edits from nothing:

```clojure
(set [:name] "Home")
(add [:lists (... l:todo)] {:name "To do"} :after nil)
(add [:lists (... l:todo) :cards (... c:1)] {:title "Milk"} :after nil)
(add [:lists (... l:todo) :cards (... c:1) :items (... i:1)] {:text "2 L" :done false} :after nil)
(add [:lists (... l:todo) :cards (... c:1) :tags (... g:1)] {:tag "shop"} :after nil)
```

After each change:

| Change | Edits | Touches |
|---|---|---|
| `(assert (c:1 :card/items {"c" i:2}))` and its text and done | `(add [:lists (... l:todo) :cards (... c:1) :items (... i:2)] {:text "eggs" :done false} :after i:1)` (`i:1` is at `"b"`, before `"c"`) | one row at depth 3 |
| `i:1`'s entry moved from `"b"` to `"d"`, and its text set | `(move [… :items (... i:1)] :after i:2)`, `(set [… :items (... i:1) :text] "milk 2 L")` | one row, same identity |
| `(assert (i:1 :item/done true))` | `(set [:lists (... l:todo) :cards (... c:1) :items (... i:1) :done] true)` | one field at depth 3 |
| `(retract (g:1 :tag/card c:1))` | `(remove [:lists (... l:todo) :cards (... c:1) :tags (... g:1)])` | the sibling repeat only |
| `(assert (c:1 :card/list l:done))` | `(move [:lists (... l:todo) :cards (... c:1)] [:lists (... l:done) :cards (... c:1)] :after nil)`: the card goes with its items and tags | one card subtree |
| `(retract (c:1 :card/list l:todo))` | `(remove [:lists (... l:todo) :cards (... c:1)])`: its items and tags go with it, with no edit of their own | one card subtree |

A change at depth 3 touches only that row: the level of items is the only
level whose premises read `:item/done`.

**(ii) The todo list view.** This is `tests/fixtures/layered-todo.clj`,
`:todo/list`, with the markup tree being the value:

```clojure
(view/html (cfg:sidebar :todo/list ?html)
  (cfg:sidebar :sidebar/top _)
  (cfg:sidebar :todo/item* ?todo)
  (?todo :todo/position ?at)
  (?todo :todo/visible-title {:layer ?layer :title ?title})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?undone)
  (?layer :layer/label ?label)
  (?html = [:section {:class "todos"} [:h2 "Todos"] FORM
             [:ul {:class "todo-list"}
               ... {?at [:li {:class "todo" :data-item ?todo :data-done ?done}
                      [:input {:type "checkbox" :checked ?done
                               :onchange (:todo/check! {:item ?todo :done ?undone})}]
                      [:input {:class "title" :value ?title
                               :onchange (:todo/rename! {:item ?todo :title .target.value})}]
                      [:code {:class "item"} ?todo]
                      [:span {:class "source"} ?label]]}]]))
```

The select returns the markup value with one `li` per todo, spliced into
the `ul` where the repeat stands. The first frame adds the `section` and
then one row per todo. A row's path is `[4 2 (... T)]`: the `ul` is
position 4 of the `section` (`:section`, its attributes, `h2`, `FORM`,
`ul`) and the repeat is position 2 of the `ul`. Inside a row, the title
input is position 3 of the `li`, its attributes 1; the label is position
2 of the `span`, which is position 5 of the `li`, after the `code` that
shows the todo's entity. A row is told apart by `?todo` and stands at
its position in the list, `?at`.

| Change | Edits |
|---|---|
| add Bread | `(add [4 2 (... U)] [:li …] :after T)` |
| rename T to Oat milk in draft | `(set [4 2 (... T) 3 1 :value] "Oat milk")`, `(set [4 2 (... T) 5 2] "draft")` |
| hide draft, U leaves | `(remove [4 2 (... U)])`, plus `set`s of T's title and label |
| rename T so its title sorts after U's | the `set`s alone: the todos stand at their positions in the list |

A handler is a value in the tree. `(:todo/check! {:item T :done true})` is
set as the `:onchange` of the checkbox when `?undone` changes.

**(iii) A page composed of two views.**

```clojure
(view/html (cfg:sidebar :todo/page ?html)
  (cfg:sidebar :todo/sidebar {:html ?sidebar})
  (cfg:sidebar :todo/list {:html ?list})
  (?html = [:div [:header [:h1 "Layered todos"]] [:main ?list ?sidebar]]))
```

A variable bound by a read of another rule's structured result, and
placed whole in this one's, is a **call**. The callee's shape is put where
the variable stands. Its paths are prefixed by the caller's
(`[2 1 …]` for the list and `[2 2 …]` for the sidebar: the `main` is
position 2 of the `div`, after `:div` and the `header`). This is what
the legacy view plan did for a view reading a view. Under this design it holds
for any rule head with a structured pattern. The first frame is the
header, then the two callees' first frames under their prefixes. A change
to a todo is the list's edits under `[2 1]`. Lowering a layer is the
sidebar's `move` under `[2 2]`, plus the list's `set`s of the titles the
lowering decides.

## 2. What exists, what changes, what goes

**Reused as they are:**

- The engine's leveled subscriptions: levels, `LevelBatch`/`LevelSnapshot`,
  `Broadcast`, generations.
- The layers a level is read by (`view::plan`'s `Layer` and `Layered`;
  the legacy `Plan` they were part of is deleted, stage 5).
- `Places` and the chains.
- `Mount`, `Edit` and `RowKey` (split, §3.1).
- `HtmlMount` and the wire contract.
- `StringHost` and `WireHost`.
- `Live::watch`, whose `Leveled::poll` gives each frame.
- The host in `examples/layered_todo/host.rs`.

**What changes:**

- **Where a plan comes from.** It is built from a structured result
  pattern: a select's head or a rule head whose value is a record, tuple,
  list or keyed-collection literal with holes and repeats. It is not built
  from a `view` form. `view` becomes sugar that the expansion turns into
  that rule.
- **A select of a structured result.** Its value is the fold of the same
  compiled subscription's first frame. That is one compiled thing with two
  readings, instead of the rule's markup value and a separate plan.
- **`RowKey` is split into identity and order** (§3.1).
- **`Places`'s HTML specifics move into `dialog-html`.** Today a hole that
  lands as text or as an attribute, and an element's events, are
  described by `Places`. Under this design `Places` names holes by path.
  `HtmlMount` decides what a path means in a `[:tag {…} …]` tree.

**Deleted once the general path carries every fixture they carry**, with
where their tests move:

| Deleted | Tests that move |
|---|---|
| The bridge lowering, `phase/ask/view.rs`, with `view_parts`, `view_queries` and the declared view table in `Relations` (deleted in stage 4) | `tests/view_plans.rs` → `tests/conformance.rs` and `tests/view_shapes.rs` |
| `Analyzer::with_view_plans` (deleted in stage 4) | The host, `tests/layered_todo.rs`, `tests/conformance.rs` and `tests/view_shapes.rs` use the plain analyzer |
| `dialog_html::markup::Markup` drawing a whole value, and the handler-as-`entity/from` invocation facts it serves (deleted in stage 5; a handler in markup no view holds is refused at check, `Error::Handler`) | `dialog-html/tests/markup.rs` is deleted with it; the value reads in `tests/views.rs`, `tests/chat.rs` and `tests/commands.rs` → their subscription forms |
| `:html/render` (`phase/ask.rs`, `RENDER`; deleted in stage 5) | The `:html/render` queries of `tests/pages.rs`, `tests/phases.rs` and the `chat.clj` and `haiku-todo.clj` fixtures → views |
| `Watched::poll`, its `Maintainer` and `Patch` (`view/tree.rs`), with `Plan`, `Step::View`, `Live::watch_plan`, `Answer`, `Rendered` and `compile_with` (deleted in stage 5) | `tests/paged_query.rs`, `tests/live.rs`, `tests/layers.rs` and `tests/send.rs` → `Live::watch` and a value host. `Live`'s one-shot render and `Answer::Rendered` become the select's fold; `Live::once` draws a subscription once |
| The legacy query-view spelling `(query (n ?x is: ?row) … (view/html ?row …))` (refused at check since stage 5; with `query` and plain `view` removed, it fails as any form nothing defines does, and `Error::Retired` is gone) | `tests/view.rs`, `tests/levels.rs`, `tests/places.rs`, `tests/lower.rs`, and `dialog-html`'s `html.rs`, `wire.rs`, `events.rs` and `browser.rs` → `view`/rule forms |

### Accepted is kept

**Built, 2026-12-13** (`rust/dialog-notation/tests/accepted.rs`, one
table-driven test of these rows and of the check-time refusals of the
election table in `design/notation-integration.md` §3). The maintainer's rule (2026-12-13): accepting something at check and
then breaking when it is selected or subscribed is not an acceptable
design. Every error a shaped rule, a view or its select can raise after
`check` accepted the document is either supported at run time or refused
at check with a variant of its own. The inventory, from the code
(`view/lower.rs`, `view/leveled.rs`, `view/mount.rs`, `view/places.rs`,
`dialog-html`), and what each becomes:

| Raised after check today | Where | Caused by | Becomes |
|---|---|---|---|
| `Error::Unsupported` "asks (formula …), a formula of the notation's, which a level of a fold does not ask yet" | `lower::keyed_query`, at `Live::watch` and select | a notation formula in a shape's premises | refused at check: a rule's premise names only the engine's formulas (`Error::Unsupported` naming the formula), and the check lowers every level's query as the watch does; one that still asked would be `ShapeError::Unlowered`, which no document is known to reach (`accepted.rs`) |
| `Error::Refused` "layer N binds no ?x in its premises" | `lower::keyed_query` | a column no premise of the level binds | refused at check, `ShapeError::Unbound`, by the same lowering |
| `LowerError::Empty` | `lower::nest` | a shape with no repeat whose root reads nothing, `(view/html (app:main :app/title [:h1 "Hi"]))`: its root is read once and no level is left | supported: a chain with no level to keep is its constant root |
| `LowerError::Undetermined` | `Folded::one`, at poll | a row whose identity leaves a shown value several values | gone: removed from the crate. Under natural identity what is not determined is identity (§3.1); a root hole is refused at check, `ShapeError::Undetermined`; a member at two keys of one collection stands once, at its least key |
| `LowerError::Projection`, `LowerError::Fold` | `lower::nest` | the projection of a level | refused at check by building it there |
| `LowerError::Mismatched`, `LowerError::Held`, `MountError::Hanging` | `lower`, `leveled`, `Mount::new` | the crate's own bugs, never an author's input | stay errors; the check builds `Mount::new` so a bug shows at check |
| `LowerError::Counted` | `Leveled::new` | a plan that shows a count | gone with `Plan` (stage 5): no view shows a count, and counts beside rows are not built (§3.6) |
| `PlaceError::Template` | `Places::shaped`, when a page is drawn | an element or attribute the renderer's policy refuses | refused at check: markup that would let a row's values reach script (`[:script …]`, `{:href ?x}`, `{:style ?x}`) as `Error::Unsafe`, any other the renderer does not take as `ShapeError::Template` (`policy.rs`, `accepted.rs`). Accepting a view requires the renderer's policy: an analyzer given none refuses every view's markup, `Error::Unchecked`, so no document is accepted that the renderer would refuse |
| `PlaceError::Unplaced` | `Places::shaped`, when a page was drawn, before the check laid a view's places out | a repeat whose rows stand where no element of the markup does: a spread of text placed in markup, `[:ul ... (distinct ?t)]`, or the whole of a read put there, `[:ul ?all]` of a concept's `{:all [... (distinct ?t)]}` | refused at check: a spread of text in markup as `ShapeError::Unelemented`, naming the remedy `[:ul ... (distinct [:li ?t])]`; the whole of a read as `ShapeError::Unplaced`, naming the repeat. The check lays the page's places out as a page does (`Shaped::templated`), so a page drawing an accepted view never meets it (`accepted.rs`) |
| `PlaceError::Hanging` | `Places::shaped`, when a page is drawn | a repeat whose rows stand under no row of the repeat it is written in | unreachable from a document: the shape and the lay-out count repeats in the same order, and a nested repeat's place extends its parent's row by at least one index unless the row is the repeat itself, refused before (`ShapeError::Malformed`, `ShapeError::Unread`). It stays as the crate's guard, shown at check as `ShapeError::Unlowered`; `ShapeError::Hanging` is removed (2026-12-13) |
| `PlaceError::Unshaped` | `Places::shaped` | a shape whose value is no record with `:html` | not laid out: only a value with `:html` markup is drawn by a page, and the check lays out exactly those |
| `dialog-html` "the host cannot …" | `HtmlMount` | a host asked to make an element text or change a tag | a hole holds a scalar and an event's read is checked against the closed set `dialog-html` reads (`view/markup.rs`), so no author's input reaches these; they stay errors, the crate's own bugs |

One test walks a table of such inputs and asserts each is refused at
check, by `matches!` on its variant, or runs through select and
subscribe.

## 3. Hard cases

### 3.1 Identity, order and moves

**Decided by the maintainer, 2026-12-13, overturning `key:` and `by:`.**
A repeat takes no `key:` and no `by:`; it is written as a spread of
rows (§3.11). Every claim and concept is over
an entity, so a row has a natural identity and needs no key written; its
order comes from what the language already has, a keyed collection or a
positional relation, not from an option of the repeat (human.md,
2026-12-02: "Order of repeated parts: by key, always. An author who wants
their own order uses a keyed collection"). Built: a repeat written
`(... ROW)`, with or without `key:` or `by:`, is refused as
`ShapeError::Malformed`, and the no-key warning is gone with `key:`.

The smallest example is `... (distinct [:li ?title])` over `(?t :todo/title
?title)`. The row variable is `?title`. In `... {?title [:li ?title]}` and in
`... (distinct [:li {:id ?t} ?title])` they are `?t` and `?title`.

**Identity is natural, never written.** A part's own variables are those
`assign` gives it (never a variable of a part above it, which is fixed by
the parent row, and never one of a repeat inside it, the G3 fix). Of
these, a variable is **determined** when one premise of its line fixes
it from variables already fixed, starting from the parent row's
variables, and repeating until nothing more is fixed:

**Built, 2026-12-13: determined is what the engine enforces at read
time**, and nothing else. What each read form elects one value over, how
its ties break, and so whether it determines its value, is the table in
`design/notation-integration.md` §3, "What a read elects, and what it
determines"; this section applies it and does not restate it. In short:
a read of a relation with one value a subject determines its value from
its subject, a formula its output from all its inputs, an equality
either side; a collection, a free layer and a blank subject determine
nothing.

Toggling a grocery item is then a `set` of its row's `done`, since the
grocery list declares `:grocery/item` one a subject.

A row's **identity is its own variables that are not determined**, in
the order the row shows them, entities first, then, in a keyed spread, what
only holds what it shows. So over `(?t :todo/title ?title)` the identity of a
row that shows `?t` is `?t`, and a rename is a `set` in place. The identity of
a set's row that shows the title alone is `?title`, and a rename takes that row
away, if no other thing has the title, and puts another in its place. Over
`(?c :card/tag* ?tag)` a row that shows both is one of `?c ?tag`; over a join
`(?m :membership/user ?u) (?m :membership/group ?g)` read from `?g`
fixed, it is `?m` (the user is fixed by the membership). Nothing is
annotated.

**A set draws each row once** (#1362, #2306). A variable that only led to what
the row shows is no part of its identity: over `(?p :p/tag* ?t) (?i :i/tag*
?t) (?i :i/name ?x)`, a row that shows `?i` stands once, however many tags `?i`
shares with `?p`, and one that shows only `?x` stands once for each name,
however many things have it. `(count ?x)` beside such a list is how many rows it
has, and `(count ?i)` how many things.

The root is one per subject: its identity is the subject. A root hole
that is not determined by the subject, a cardinality-many value shown
outside any repeat, would hold several values for one subject; it is
refused at check, `ShapeError::Undetermined`, not met at run time (§2's
rule, "accepted is kept"). Data never makes a subscription fail: what
the check let through is one value a subject by the engine's own
election, and where data still offers two (a member at two keys of one
collection, written by two replicas), the row stands once, at its least
key, on every replica. A set shows that key too, though its rows do not stand
in the order of it.

**Order comes from the collection the repeat ranges over.** The premise
that introduces the row's identity, the read whose value or subject is
the row's first identity variable, decides:

- a keyed collection, `(?l :list/item {?k ?t})`: rows stand in the order
  of the key `?k`, and a change of an entry's key alone is a `move` of
  the same row (its identity is `?t`, not `?k`);
- a positional relation, `(?l :list/item* {?at ?t})` (the engine's
  fractional positions, `dialog_corpus::position`): rows stand in
  position order, and a write of a new position is a `move`; positions
  converge across replicas;
- a keyed spread, `... {?at ROW}`, over rows no entry introduces, whose
  key is a value one a subject the row's entity holds, `(?l :todo/item*
  ?t) (?t :todo/position ?at)`: rows stand in the order of that value,
  and a write of it alone is a `move` (a reorderable set,
  `design/notation-integration.md` §3, "Lists and reorderable sets",
  the maintainer, 2026-12-13);
- anything else, a set's rows with it: rows stand in the order of their
  identity's values, which for a set is of what they show: names from A to Z
  by their letters' codes, numbers by how great they are, and a row that shows
  its entity by the entity. It is the order `(distinct ?x)` keeps its values
  in, and depends on nothing else, neither who wrote first nor on which
  device (#2306). A row that lacks a value stands before one that has it.

Where a level's rows are introduced through two keyed or positional
collections (each a candidate for the row's order), the shape is refused
at check as ambiguous; the analyzer never picks one. Rows tied in the
order key (the same key in two collections' entries is impossible in
one collection; a positional tie is possible) stand in the order of
their identity.

Ordering by a value the row's entity holds, one a subject, todos by
title or by a position attribute, is written as a keyed spread over that
value, `... {?title ROW}` over `(?t :todo/title ?title)` (the
maintainer, 2026-12-13; calls table, worker call of the same day on its
reach). An order by anything else, a value of a row above or one the
entity holds several of, is written as a derived keyed collection,
`(concept (?l :list/by-title {?title ?t}) …)`, read by the view. A
derived keyed collection read in another rule's body is today an engine
gap (`tests/gaps.rs`). It is closed only if a fixture needs it.

What exists for the two collections today:

- **Keyed collection.** Built and spellable: a claim `(claim
  (:channel/log {text entity}) :app.channel.log)` or `{keyword entity}`,
  naming the domain its entries are kept in, read `(?c :channel/log {?k
  ?m})`, in
  the analyzed form `(:entry (:one (:entity ?m)) by: :name key: ?k)`. Its
  key is a name (a symbol predicate), so it orders by text.
- **Positional relation.** Built in the engine and in the analyzed and
  legacy spellings: `(:entry X key: ?p by: :position)`, the
  `dialog/position` formula that derives a position between two
  (`tests/notation.rs`, `it_places_an_entry_between_two_with_dialog_position`).
  **Built in the agreed spelling, 2026-12-13** (`tests/positional.rs`):
  `(claim (:list/item* {position entity}) :app.list.item)`, read
  `(?l :list/item* {?at ?t})`, written at `({:member ?t :after ?lo
  :before ?hi} dialog/position ?at)`. A positional relation is always
  starred, an ordered bag in which a position holds every member written
  at it; an unstarred one is refused at check, `Error::UnstarredPosition`
  (`tests/positional.rs`).

The review's R3 was that the key was "the first read's own subject",
which depends on premise order. Natural identity comes from the rule's
meaning, not the order of its premises.

What this needs, built in stage 3 and kept:

- `LevelRow` carries `(identity, order)`.
- `Mount` keeps siblings sorted by order and finds a row by identity.
- A change of order alone is `Edit::Move` with the same identity.

Both collections are one abstraction to the shape: an **entry** of a
collection introduces the row's entity, the entry's key (a name, or a
position) orders it, and a change of the key alone is a move. The
analyzed form already reads both as `(:entry X by: KIND key: ?k)`, so
the shape takes the entry's `key:` as its order whatever `KIND` is.

The todo sidebar and the todo list are reorderable sets, not positional
relations (the maintainer, 2026-12-13): `(cfg:sidebar :sidebar/layer*
?layer)` with `(?layer :layer/position ?at)`, and `:todo/item*` with
`:todo/position` (`tests/fixtures/layered-todo.clj`); creating, raising,
lowering and dropping a layer, and dropping a todo, write the member's
position, made with `dialog/position`. Two replicas that create or
reorder layers at once converge to one order, and one member moved on
both stands once, at the position the election keeps
(`tests/layered_todo.rs`); a lowering is one `move`
(`tests/conformance.rs`, `it_moves_one_row_when_a_layer_is_lowered`). A
positional relation stays the shape of a list, an ordered bag paged in
position order, such as a chat's messages.

**The spelling of a positional relation in a claim (the maintainer's,
2026-12-13).** A claim of a keyed collection writes its key type where
a record would be, `(claim (:channel/log {text entity})
:app.channel.log)`. A positional relation is the same with the key type
`position`, starred so a position holds every member written at it:
`(claim (:sidebar/layer* {position entity}) :app.sidebar.layer)`, read
`(cfg:sidebar :sidebar/layer* {?p ?layer})`, its key a
fractional position (`dialog_corpus::position`), and a new position
between two derived by the `dialog/position` formula that exists. It
adds one key type to a form that exists, and reads exactly as a keyed
collection reads, which is what the shape needs. Considered and not
proposed: a sequence type, `(:sidebar/order [entity])`, which reads as
a value that is a vector and so as one value a subject replaced whole,
not as entries that move one at a time; a `:positional true` option on
the claim, which says the same in more words and leaves the key's type
unwritten; and a keyword key `{:position entity}`, which reads as a
record with one field.

A move across parents (a card to another list) is one `move`, from the
old path to the new, the card's subtree going with it (§1, example (i);
`tests/conformance.rs`, `BOARD_EDITS`): a row's identity is its own
variables, `?c`, which no parent scopes, so the mount finds the row that
left one parent arriving under another in the same frame.

Only within one repeat. A row that leaves one list of a view for another
list, a to-do that goes from open to done, is removed and drawn anew,
since each list draws its rows with markup of its own
([#1453](https://github.com/dialog-db/dialog-db/issues/1453)).

And only one move deep. A row that leaves or enters another that moves in
the same frame is drawn anew: the outer row goes first, and with it the
place the inner one left or goes to.

### 3.2 A field of cardinality many inside a row

**On hold (calls table of `design/notation-integration.md`, 2026-12-13,
the row reopening implicit repetition).** The smallest example is `...
(distinct [:li ?title [:span ?tag]])` with two tags on one todo.

- **The rule.** `?tag` is a row variable, so the implicit key
  `{?t ?title ?tag}` gives two `li`s.
- **The legacy plan.** It repeated the `span` inside one `li`
  ("A field read under cardinality many repeats what holds it"; deleted
  with the plan in stage 5).

**As built: the rule's meaning wins.** A nested repetition is written as
a spread, `[:li ?title ... (distinct [:span ?tag])]`, which is a level, and the
shape path repeats nothing by cardinality. Whether a many-valued hole
may also repeat its element implicitly, as Tonk's templates do, is not
decided: it is on hold with the maintainer.

### 3.3 Two definitions of one relation

The smallest example is `(view/html (?s :app/row ?h) …A)` and
`(view/html (?s :app/row ?h) …B)`. The spec's §3 (A1/A2) says that
alternative definitions of an unstarred relation **elect one whole
candidate per subject**: ranked first, then the regular election. They do
not form a union.

**A1 built, 2026-12-13; A2 not built.** A concept's claim is
cardinality one unless starred, so two definitions are two sources of
one cardinality-one relation and a read elects one whole candidate by the
engine's ordinary election: the newer wins whichever definition was
installed first, of two that stand equal the definition installed later
wins (§3.12), and retracting it reveals the other
(`tests/determined.rs`). A2's ranked sentinel in a concept head is
refused at check until it is built, and A3, `(max ?rank)`, is built in
the prelude.

The bridge drew only the later one, with a "superseded" warning (R4). The
general design follows A1/A2. Each definition is its own plan. The
subscription keeps every candidate's frame and shows the elected one.
When the election flips, the subject's value is **replaced whole**: the
two candidates have different static shapes, so no finer change exists.
A starred relation (`*`) is a keyed collection of candidates, and each
candidate is its own row.

### 3.4 A composed value whose part has no answer

The smallest example is a page `[:main ?list ?side]` where `?list` has no
answer.

- **The rule.** The premise `(… :todo/list {:html ?list})` matches nothing,
  so there is no page.
- **The legacy plan.** It drew the page with nothing in `?list`'s place
  ("the outer element stands while the callee has no answer"; deleted
  with the plan in stage 5).

**Answer: the rule's meaning wins.** The page is absent: the root row is
removed. A part that may be missing is written as a spread of zero or
one row, `... (distinct ?list)`, which is a level that stands empty.

The conformance test pins that a *repeat* with no rows agrees both ways:
the rule derives the shell around no rows. The call case is pinned in
stage 2.

### 3.5 Opaque values

The smallest example is `(?h = [:p ?summary])` with `({:of ?s} text/upper
?summary)`, or a `(list ?row by: ?p)` folded into a variable and placed.

These are replaced whole. A change to any input of the formula re-sets the
hole. Cost: one `set` per change, however large the value.

### 3.6 A count or fold beside rows

The smallest example is `{:open (count ?t) :items [... (distinct {…})]}`. The
count is a level of its own whose single row is the aggregate, as the
legacy plan's `counts` and `FoldedCount` did. They went with the plan in
stage 5, and no shape shows a count yet: this case is not built. Adding an item edits two
places: one `add` under `:items` and one `set` of `:open`. A fold whose
value is a structure (`list`) is opaque (§3.5).

### 3.7 Recursion and depth that only the data knows

The smallest example:

```clojure
(view/html (?n :tree/node ?h)
  (?n :node/label ?l)
  (?h = [:li ?l [:ul ... (distinct ?ch)]]))
```

Here a child row is the same relation of the child, `(?c :node/parent ?n)
(?c :tree/node {:html ?ch})`.

**Not carried by today's machinery**, and I say so plainly:

- A shape and its `Places` describe a finite tree of levels built from
  the text.
- A level that is its own child needs a cyclic chain.
- The engine evaluates a recursive rule by re-evaluating the whole query
  (sapling PDD018 says the same of Dialog DB's live query).

**Proposed answer: adjacency.** The value of a self-recursive structure,
for a select and for a subscription alike, is a flat repeat of its nodes,
each naming its parent: `[{:id ?n :label ?l :parent ?p} …]`, told apart
by `?n`. It is one level, so a change at depth 7 is one row's edit, and the
"one shape" equation holds over it as over any other repeat. A host that
wants nesting assembles it from the parent field; `dialog-html` can place
a row under its parent's element.

This is the one place where the general design changes a result's shape
from what the rule's text draws. It is not a place where views must stay
special: the same holds for any recursive structure.

**The alternative, for the maintainer to weigh: a recursive call
instantiated per node.** The rule's nested shape stays the value, and
each node's children are a call of the same rule, kept as its own
instance. It needs:

- a dynamic chain in the engine: levels created and dropped as nodes come
  and go, where today a fold's depth is fixed when it is compiled
  (`leveled::Standing` is one level or a level over the levels below
  it, whose depth the compiled fold fixes);
- one subscription per node, each with its own generations, so a tree of
  a thousand nodes keeps a thousand standing queries;
- a cycle check at run time, since data can make a node its own
  ancestor.

That costs more in the engine and per node than one adjacency level, and
it is open whether its first frame is bounded. Stage 6 waits for the
maintainer's choice between the two.

### 3.8 A result read through a variable from another rule

This is composition without re-deriving: a call (§1, example iii). The
callee is kept once, and its edits are prefixed into the caller's.

When the callee's value is read for a *filter* rather than placed, as
`(?list != [])` or `(… {:html ?x}) (?x = …)`, it is opaque to the caller:
the caller's level re-runs when the callee's value changes. This is
today's G3 ("a rule reads no query yet"); the fixtures `haiku-todo.clj`
(`:list/page` and `:todo/page` through `:todo/card`) and `chat.clj`
(`:chat/transcript` through `:chat/visible`) use it. With this design a
call is a general rule read, so G3 becomes the ordinary case.

### 3.9 Layers and `:in`

Layers sit under the result. A read `:in ?layer` is a premise like any
other, and an elected field (`max`, A3) is a single-row level. A change of
election (hiding a layer) is the `set`s of the rows whose elected value
changed, plus the `remove` of a row no layer supports any more. The
conformance test runs these steps on the layered todo sidebar (keyed:
the two readings agree in order too), its list and its page.

### 3.10 A receiver that is behind

A receiver gets the **batches since its generation**, while they are
retained. Otherwise it gets a **snapshot**: edits from nothing under a new
stream, which is `Broadcast::Snapshot` today. The example host already
does this:

- it keeps a log of ops and a nonce;
- a page of another nonce gets the stream from `Begin`;
- a log past `LIMIT` past its first drawing starts again;
- an event from a page that has not applied every op is refused as
  `Behind`.

### 3.11 How a repetition is written: a spread of rows

**Decided by the maintainer, 2026-12-16** (on #1066, R65): `... {?at
ROW}` for rows in the order of `?at`, `... (distinct ROW)` for a set of
them. `... #{ROW}`, his leaning of 2026-12-13, is not a spelling and is
refused (#1505; `scripts/respell-spreads.py` rewrites it). A value holds rows as a **spread**, aligned with the
spreads the notation already has: a map spreads its entries, `{...
?entries}`; a set its members, `#{... ?effect}`; a read the rest of a
sequence, `?first ... ?more`. The explicit repeat `(... ROW)` is
retired: a document that writes it is refused at check,
`ShapeError::Malformed`, as is `...` before a map that is no spread of
rows.

| Spelling | Rows | Order | A key or position change alone |
|---|---|---|---|
| `[:ul ... {?at [:li ?name]}]` | one per match of the row's part | the key `?at` of the entry of the keyed collection or positional relation that introduces the row, or a value the row reads (§3.1), then identity | a `move` of the same row |
| `[:ul ... (distinct [:li ?name])]` | one for each thing the row shows, a set: two equal rows are one | what the rows show (§3.1): a set has no order its author gives | nothing: the key is no part of the row |
| `{:items [... {?k {:text ?t}}]}`, `{:items [... (distinct {:text ?t})]}` | a field whose value is a spread alone holds its rows as a vector | as above | as above |

The semantics every spelling holds:

- **Identity is natural**, as §3.1 says: a row is told apart by the
  variables of its part that nothing above it determines, in a set by those it
  shows, never by its key. The entry's key is left out of identity for a set too, so a
  member under two keys is one row.
- **An ordered bag.** For a position key, several rows at one position
  all stand, in the order of their identity; none overrides another. A
  member under two keys of one collection stands once, at its least key
  (§3.1, "data never makes a subscription fail").
- **The key is the entry's, or a value the row reads.** `?at` is the key
  of the entry that introduces the row, or any value the row reads and
  nothing above it determines. One that the row determines, `(?t
  :todo/position ?at)`, orders it alone, as in a reorderable set (the
  maintainer, 2026-12-13): a write of it is a `move`. One it does not,
  `(?t :t/tag* ?at)`, tells rows apart too, so `... {?tag [:li ?tag]}` has
  a row for each tag, in their order (the maintainer, 2026-12-16; it was
  refused). An entity, a value of a row above, and the key of an entry that
  introduces no row here are refused at check, `ShapeError::Unkeyed`. Two
  entries that could each order the rows by the key named are refused,
  `ShapeError::Ordered`.
- **Paths.** A row's step in a change path is still `(... KEY)` after the
  repeat's slot (§1, "The change notation"): it names a row, and is no
  way to write a value.

`(... ROW)` appears below only in the change notation's path steps.

Alternatives considered and not taken, kept so the choice is cheap to
revisit:

| Spelling | Why not |
|---|---|
| `(... ROW)`, the explicit repeat (built until 2026-12-13) | a second meaning of `...`: everywhere else `...` spreads what follows it; here it would wrap it |
| `... (list ROW :by ?k)`, a spread of a fold | `list` keeps one entry per distinct (position, value) (`reduce.rs`, `fold_positioned`), so two equal rows at one position would merge; rows need identity from the match, not the fold |
| `... (distinct [?k ROW])`, a set of pairs | set semantics merge equal pairs |
| `... ROW`, a spread of one row | collides with spreading a built collection, `... ?rows` |
| Tonk's implicit repetition, `[:ul [:li ?name]]` | on hold (calls table, 2026-12-13): it needs the determination analysis to say what "many" is, and a field of plain data has no element to repeat |
| `(at ?pos ROW)`, a positional shape in claim, read and value | a new form in three places; the keyed spread reads the same order from the entry the claim already declares |

### 3.12 What a shaped rule is stored as

The maintainer, 2026-12-27: "We definitely need all rules we can express
storing and syncing. That includes views" (#2041). Built
(`view/stored.rs`, `view/synced.rs`):

- **Its value is stored as rules.** Each level under the root, a count, a
  set or a spread of rows, is a fold of its own, concluded under a name
  made from the rule itself (`dialog.n.f.<hash>/list`), and the author's
  rule reads those and says its value. A replica that never read the form
  answers it, a live query of it is updated by what changed, and any rule
  may read it to filter by.
- **The entity of a shaped rule is that of its author's rule**: `@name`,
  `retract` and a second definition act on it as on any other. The names
  of the levels are hashes of what they are, so the entity holds the
  whole shape. The levels stay stored when it is retracted, as a premise's
  fold does: two rules may read one.
- **Its form is stored beside it**, `dialog.meta/shape`, since the rules do
  not say which part of the value is a row of which spread. A program with
  a page's policy that selects a view it did not define reads the form,
  compiles it and keeps the shape: it is drawn, and changed, by the levels
  of §1, as it is by the program that wrote it.
- **Nothing a peer wrote is trusted for what it says of itself.** The form
  counts only where it compiles to the very rule it is written beside, and
  its markup is held to the policy of the page that asks. A form that fails
  either is said so in a warning, and the value is answered whole.
- **How a shape becomes rules is a stored format**, from 0.6 on: a change to
  it leaves every view stored before undrawn, though answered. A release that
  needs another way keeps this one beside it, and says which made a view by a
  version written with its form. A form with none is of this way, and one of
  a later version is answered whole with a warning that says so (#1346).
- **A list or a record is read as any relation is**, on the device of its
  author too (#2314). A select of one asks the rules it is stored as, so a
  value asserted under its name, or another rule of it, is held against it by the
  order every read elects by, and `*` gives each. The author's select was once
  the fold of the shape alone, and gave the list where every other device gave the
  later asserted value. The edits of §1 say what the author's rule alone
  concludes: a program asks for them (`Subscription::edits`), and a view is
  always drawn by them.
- **Two views of one relation**, two programs' that did not know of each
  other, are both stored. The program that defines one draws its own; any
  other draws the one stored last that its page's policy takes, by the order
  every read of one value elects by, and is told of both and which to retract.
  A program replaces a view only where it holds the one before it: one that
  replaced every other's would take a newer view back wherever an older copy
  of an app starts.
  This is short of §3.3 in one way. The engine elects a value for each
  subject, the one whose newest fact is the latest. Where two stand equal,
  as two views of the same facts always do, where they come from decides
  before the hash of their values: what is stored over what a rule
  concludes, then the rule installed later, then of two installed in one
  commit the one whose entity sorts later, which is the order the page takes
  its view by (`it_reads_the_later_of_two_views_of_the_same_facts` for the
  install, `it_reads_one_of_two_rules_stored_together_for_every_subject` for
  the entity). A page
  and a read both date a rule by its first install, so a rule stored again
  is no later for it and two devices that stored the views in other orders
  agree once they hold the same facts. The order has to be total, or the
  winner would hang on the order candidates are met in, which differs
  between replicas. Take a stored value `S` and two rules, `r1` and the
  later `r2`, all standing equal: were only two rules ranked by install
  and every other pair by hash, the hash could put `r1` over `S` and `S`
  over `r2` while the install puts `r2` over `r1`, and each of the three
  would lose to another. So the source is asked first for every pair that
  stands equal, also for two sources of one value, and the hash only between
  candidates of one source (`it_elects_alike_in_every_order`). A candidate
  carries its source as a rank among the sources of its relation's rules, a
  number of two bytes that orders as the sources do, since a pointer in
  each of the thousands a read gathers showed in the Perf gate
  (`it_ranks_as_the_sources_order`). Past 65,535 rules of one relation the
  earliest share the lowest rank, and two of those fall to the hash. A value
  several derivations give counts as from the newest single one of them, and
  of those that stand equal from the source that ranks first, off a cycle of
  rules and on one (`it_joins_and_elects_alike_in_every_order`,
  `it_counts_a_row_as_from_its_newest_derivation_in_every_order`). It stands
  as they do together, which may be above each of them, as before. One
  read is short of this: a concept of several fields on a cycle that reads
  a field in several layers at once joins the layers' rows by what each
  stands as together, so the source it keeps may differ from a read off the
  cycle. It is the same on every replica. A pick
  (`last`, `max`, `min`) asks no source and keeps the hash (#2426).
  What is left is where the views read different facts: a plain read may find
  one subject's value from one view and another's from the other, and an edit
  may turn either over. A drawn view is one view for every subject. Electing
  as the engine does takes a subscription that keeps every candidate and
  replaces the subject's markup whole when the election turns. Until then
  the page's warning says that a read as data may answer another of the
  rules for some subjects, where they read different facts (#2149,
  `it_says_that_a_read_may_answer_another_view`).
- **An open page follows its view** (#2148, `view/followed.rs`). The levels,
  the places and the mount of a view are fixed by its shape, so a page that is
  to show another view starts over: `Live::follow` keeps the select, watches
  the rules that conclude each relation it is drawn by, and where one arrives,
  goes or is stored again checks the select and tells the page to draw anew.
  The branch decides also where the page's own program defines the view, so an
  open page and one opened now show the same. The look at the rules goes beside
  the first read and waits for no trip of its own.
  A form written or taken away beside a rule that is not written to with it is
  not noticed until the page is opened again. Applying a view writes both.
- **Only a select of markup looks for a form**: one of a relation claimed
  `:as {:html any}`, or of any value read as `{:html ?html}`. The look comes
  before the read, so it is waited for.

Round trips a replica that holds nothing waits for, one subject of 40
lists of 100 items each, with few rules and with 400:

| Select | few rules | 400 rules |
|---|---|---|
| a rule of plain premises | 2 | 4 |
| a rule with a count in its record | 3 | 5 |
| a view of one heading, or of a list | 2 | 5 |
| a view of a list of views | 3 | 7 |

## 4. Cost

| Example | Engine work per change | Edits |
|---|---|---|
| (i) item ticked | the items level, one row's premises | 1 `set` |
| (i) item added | the items level, one row | 1 `add` |
| (i) card moved to another list | the cards level, one row; its items and tags levels for that card | 1 `move` of the subtree |
| (ii) rename | the list level, one row | 1–2 `set`s |
| (ii) hide a layer | every row whose elected title or status the layer decided | `set`s per such row, a `remove` per row with no other support |
| an entry's key changed alone | the row whose key changed | 1 `move` |
| (iii) any | as the callee's, prefixed | as the callee's |
| a value elected between two definitions | both candidates' levels | the subject's value replaced whole |
| opaque value | the formula's inputs | 1 `set` of the whole value |
| recursion | one adjacency row | 1 edit (nested only in the host) |

The cases that degrade to **replace whole** are:

- opaque values;
- a flip between alternative definitions;
- a part read for a filter rather than placed.

## 5. Relation to sapling

Chris's sapling design (`dialog-db/sapling`, `project/design/`) is a
downstream consumer. PDD018 "What Dialog DB Must Provide" lists what it
needs from a live query. For each item:

- **A changed entry of a collection is bound into the premise that reads
  it, and only that entry's rows are evaluated.** Delivered. A keyed
  repeat is a level, and a level's row is kept by its key, so a change to
  an entry re-evaluates that entry's row. This is how the leveled
  subscriptions maintain today.
- **A rule whose head holds the entry key evaluates its body once per
  entry.** Delivered for a keyed spread, `... {?k X}` over
  `(?l :list/item {?k ?t})`: the level's rows are per entry. It is not a promise about a flat rule whose head merely
  contains a key; that is the engine's evaluation order, outside this
  note.
- **A collection under an electing pick keeps the whole-result path,
  because one claim can displace another.** Agreed, at a finer grain. An
  elected field is a single-row level. A displacement re-sets that row, or
  replaces the subject's value whole when alternative definitions flip
  (§3.3). The rest of the result is not re-evaluated.
- **Key-range narrowing.** Not this design's concern. Narrowing the scan
  of a level by a key range is a planner property, and this design neither
  needs nor forecloses it. A level's premises are ordinary premises.
- **No limit in a rule, query or subscription, because a limit is not
  monotone.** Agreed. Nothing here adds a limit. A window over a long
  repeat is the host's: it reads a key range of the level, as sapling's
  segments do.

From PDD017:

- **An event is a transient.** It is a command, a write a rule reads, as
  the notebook's handlers already are.
- **Session state.** Session state lives in `session:`, as the todo
  notebook's hidden layers and destination do.
- **Style.** A stylesheet is the notebook's own, served beside it
  (`layered-todo.css`). Stylesheets as notation data come later, by the
  maintainer's direction.
- **The view language is a surface.** Holds here: the change notation
  and `Edit` are a surface too.

From PDD019 and PDD021 (components): an element whose subtree another
party owns, a component's shadow root, is a leaf of the tree. The mount
sets its attributes and never descends into it. `Edit` addresses rows and
holes by path and never a node inside a leaf, so nothing in the
vocabulary forecloses it.

## 6. Build stages

Each stage ends green, with `tests/conformance.rs` (value == fold of the
subscription's edits, after every change, every fixture) growing with it.

1. **Conformance from the start.** This stage has begun. The helper
   compares the rule's value with the mounted plan over add, change,
   remove and reorder: the plain list, and the layered sidebar (in order),
   list and page. Next it gains a value host that applies `Edit`s to a
   `Syntax` value, so a plain structure (example i, three levels with
   sibling repeats) is compared without HTML. Then levels are derived
   from a structured select pattern with keyed repeats. Nothing is
   deleted.
2. **A select's value is the fold of its subscription.** A structured
   select compiles to one plan. `answer` folds its first frame, and
   `Live::watch` keeps it. The call case of §3.4 is pinned.
3. **Identity apart from order.** `LevelRow` carries `(identity, order)`.
   A change of order alone is a `Move`. The page's identity per layer
   comes from the rule. (Built with `key:`/`by:`, which stage 5 replaced
   by natural identity and the order of an entry, §3.1.)
4. **`view` is sugar.** Views expand to rules with tree heads, composed by
   calls. The todo page, the grocery and chat views, and the haiku list
   move to the general path. `with_view_plans` and `phase/ask/view.rs` are
   deleted. Built: a view whose markup repeats, or places a shaped view's,
   is rewritten to a rule whose head holds the markup (`phase/view.rs`,
   the prelude's `syntax/view`), kept as a shape; `Places::shaped` draws
   it. The grocery and chat views repeated nothing and stayed values
   until stage 5.
5. **The rest of §3.** Cardinality-many as written repeats (implicit
   repetition on hold, §3.2), alternative
   definitions by election, counts beside rows. `Markup`, `:html/render`,
   `Watched::poll`'s `Maintainer`/`Patch` and the legacy query-view
   spelling are deleted, with their tests moved (§2). Built first: every
   view is kept as a shape, one that repeats nothing a shape of its root
   alone, and its handlers are events the page posts. It stored no rule
   until §3.12. The grocery row, the chat line and the chat's channel list
   (now a repeat of the page, its hand folds gone) are drawn through
   their subscriptions. Built next: natural identity and the order of
   an entry (§3.1), `key:` and `by:` refused, the sidebar ordered by a
   keyed collection, and a variable as near the root as a repeat given
   to the root, so the chat page no longer shows its channel to keep it
   there. Built then: the repeat written as a spread of rows (§3.11),
   `(... ROW)` refused, and the sidebar and todo list moved onto
   positional relations (§3.1).
   Built last: `Markup`, `:html/render`, `Watched::poll` with its
   `Maintainer` and `Patch`, `Plan`, `Step::View`, `Answer::Rendered` and
   `Live::watch_plan` are deleted, so a view has one rendering path; the
   legacy query-view spelling was refused, `Error::Retired`, naming the
   `view` form (since `query` and plain `view` were removed it fails as
   any form nothing defines does, and `Error::Retired` is gone); a
   handler in markup no view holds is refused,
   `Error::Handler`. Not built in this stage: counts beside rows (§3.6)
   and implicit repetition of a cardinality-many field (§3, on hold).
6. **Recursion** (§3.7): adjacency, or a recursive call per node, as the
   maintainer chooses.

**Scope.** Milestone 1 is done at the end of stage 4: the todo page on
the general path, the bridge and `with_view_plans` deleted. Stage 5
follows at once on the same integration branch, and it lands before the
integration branch merges to `main`: the maintainer's rule is one
rendering path, so `Markup`, `:html/render` and `Watched::poll`'s
`Maintainer` cannot ship beside the general path. Stage 6 waits for the
maintainer's choice.

## 7. Where views must stay special

Nowhere in the engine. What is HTML-specific is one *reading* of a tree
value, in `dialog-html`: which tuple position is a tag, which map is
attributes, which keys are events. The one place where the general design
changes the shape of a result is recursion (§3.7). That applies to every
recursive structure, not to views.
