# Differential subscriptions: a select's value and its changes are one thing

**Phase: Designing.** Decided in direction by the maintainer on 2026-12-12
(`design/notation-integration.md`, §6): milestone 1 is done on this
design, not on the view-specific bridge. This note proposes the model, the
change notation, the hard cases and a staged build. It is grounded in the
code at `feat/layered-todo-m1`. The coordinator's review of 2026-12-12
fixed the repeat syntax, a repeat's value, path slots, the implicit-key
warning and the scope (each a row of that §6).

## 1. The model

A **view is not special.** `(view (?s :rel {:html ?h}) premises… (?h =
TREE))` is sugar for a deductive rule whose head derives a tree value.
Markup is one kind of tree value. A record, a list and a keyed collection
are others.

A rule's text gives its result a **static shape**, the literal pattern
with holes and repeats:

- a **scalar** hole (`?title`) is replaced whole;
- a **record** literal (`{:title ?t :done ?d}`) changes field by field;
- a **repeat** (`(... X)`) is a collection of rows. Its rows are added,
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
`[:ul [:li "head"] (... A) (... B)]` a row of the first repeat is
`[2 (... a:1)]` and a row of the second is `[3 (... b:1)]`: a repeat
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
                       :lists (... {:name ?ln
                                    :cards (... {:title ?ct
                                                 :items (... {:text ?it :done ?id})
                                                 :tags  (... {:tag ?gt})})})})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?c :card/items {?k ?i}) (?i :item/text ?it) (?i :item/done ?id)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
```

`(... V)` is a repeat: `V` is the row. Its rows are told apart by their
entity, `?l`, `?c`, `?i`, `?g`, which determines what each shows, and
the items stand in the order of their key `?k` in the card's collection;
the others in the order of their entities (§3.1). This one has four
levels under the board: lists, cards, and under each card two sibling
repeats, items and tags. A repeat's row is a value: written as a
record, `(... {:text ?it :done ?id})`, it keeps its fields in the order
written.

**How premises are given out among repeats (built, `view/shape.rs`
`assign`).** First each variable is given a part, then each premise.

1. The subject's variables are the root's. What a part's row shows is
   that part's; where a row shows what a row above it shows, the
   variable is the one above's, and where two rows beside each other
   show it, it is of both.
2. Any other variable is of the part whose shown variables it is fewest
   premises from, never going through a variable of another part. Where
   two parts on one line are as near, it is the outer one's: the outer
   row reads it once, and the inner rows take it fixed (so the chat page
   keeps its channel `?c` at the root, though the lines read it too).
   Where parts beside each other are as near, it is of each. One nothing
   reaches is the root's.
3. A premise is read by the innermost part of its variables, and so
   stands in that part's level query and every level below it. Where its
   variables are of several parts beside each other it is read by each,
   unless two of its variables are each of one of those parts alone: then
   it joins two repeats' rows, and is refused as `ShapeError::Crossed`.
4. Each repeat reads a premise (`Unread` otherwise), and every variable a
   part shows is bound on its line (`Unbound` otherwise). A repeat tells
   its rows apart by its own variables that nothing above it determines
   (§3.1), never a variable of a repeat inside it, and orders them by the
   key of the entry that introduces them (`Ordered` where two would).
5. The root reads its subject outside the repeats (`Unrooted`
   otherwise). The value of a subject is there for each subject the
   root's premises find, with its rows or with none (§3.4): a repeat with
   no rows stands empty. Where only a repeat reads the subject, nothing
   finds a subject with no rows, so its value with an empty repeat could
   never be derived, and removing its last row would remove the whole
   value rather than empty the repeat. Write what finds the subject
   outside the repeat: in `{:items (... [:li ?title])}` over `(?list
   :list/item {?p ?todo}) (?todo :todo/title ?title)`, add `(?list
   :list/name _)`. Giving it the other meaning, a value only for a
   subject with at least one row, was considered and not taken: the last
   row's removal would be the root's, which the change notation and §3.4
   both say it is not (`tests/lists.rs`,
   `it_refuses_a_view_it_cannot_shape_and_writes_nothing`, by variant).
6. A shaped rule reads another's value only by placing it, as a call
   (§3.8). A read of a shaped rule's value that leaves a variable of it
   unplaced, or that another premise reads, filters by it, and nothing of
   a shaped rule is stored to read: it is refused as `Filtered`. A shaped
   rule that reads its own value is refused as `Recursive`. Two rules of
   one document that keep one relation as a shape are refused as
   `Redefined`. A rule of a later document supersedes the one kept, as a
   notebook defined again does, and is warned of; the same rule again is
   the one kept. Both hold until the election of §3.3 is built
   (`tests/lists.rs`,
   `it_refuses_a_shaped_read_it_cannot_keep_and_writes_nothing`).

Each refusal is `Error::Shape` with the `ShapeError` variant that says
which, so a caller and a test tell them apart by variant.

Examples, each a test:

- Example (i) is kept: `?l` is two premises from what the root shows
  and one from `?ln`, so it is the lists'; `?c` is the cards';
  `(?c :card/items {?k ?i})` is read by the items, the innermost of `?i`
  and `?c`. The lists' rows are told apart by `?l` and the items' by
  `?i`, and two items and two tags of one card are two rows each, never
  their product (`tests/conformance.rs`,
  `it_keeps_a_structure_four_levels_deep_as_its_rule_means_it` and
  `it_keeps_a_structure_of_records_as_its_rule_means_it`).
- A repeat joined on a variable the root reads and does not show is
  kept: in `{:owner ?n :items (... {:text ?it})}` over `(?b
  :board/owner ?o) (?o :user/name ?n) (?i :item/owner ?o)`, `?o` is one
  premise from `?n` and two from `?it`, so it is the root's;
  `(?b :board/owner ?o)` stays at the root, and a board whose owner has
  no item has the value `{:owner "Ann" :items []}`
  (`it_keeps_a_repeat_joined_on_a_variable_the_root_reads`).
- Two repeats beside each other over the same rows are kept, each
  reading the premises: `[:div [:ul (... [:li ?title])] [:ol
  (... [:li ?title])]]` (`tests/lists.rs`).
- A premise that joins two repeats beside each other is refused:
  `{:items (... ?it) :tags (... ?gt)}` over `(?i
  :item/tag ?g)`, whose `?i` is the items' alone and `?g` the tags'
  alone, is `Crossed`. Each repeat holds its own rows, so what joins them
  is read inside one of them (`it_refuses_a_premise_that_joins_two_repeats_beside_each_other`).
  The maintainer's sibling requirement, "many lists containing many items
  containing many items", nests repeats and puts repeats beside each
  other over their own rows; it needs no such join.

The select `(select (b:1 :board/view ?v))` returns the rows of each
repeat as a vector, in order:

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
(view (cfg:sidebar :todo/list {:html ?html})
  (cfg:sidebar :sidebar/top _)
  (?todo :todo/visible-title {:layer ?layer :title ?title})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?undone)
  (?layer :layer/label ?label)
  (?html = [:section {:class "todos"} [:h2 "Todos"] FORM
             [:ul {:class "todo-list"}
               (... [:li {:class "todo" :data-item ?todo :data-done ?done}
                      [:input {:type "checkbox" :checked ?done
                               :onchange (:todo/check! {:item ?todo :done ?undone})}]
                      [:input {:class "title" :value ?title
                               :onchange (:todo/rename! {:item ?todo :title .target.value})}]
                      [:span {:class "source"} ?label]])]]))
```

The select returns the markup value with one `li` per todo, spliced into
the `ul` where the repeat stands. The first frame adds the `section` and
then one row per todo. A row's path is `[4 2 (... T)]`: the `ul` is
position 4 of the `section` (`:section`, its attributes, `h2`, `FORM`,
`ul`) and the repeat is position 2 of the `ul`. Inside a row, the title
input is position 3 of the `li`, its attributes 1; the label is position
2 of the `span`, which is position 4 of the `li`.

| Change | Edits |
|---|---|
| add Bread | `(add [4 2 (... U)] [:li …] :after T)` |
| rename T to Oat milk in draft | `(set [4 2 (... T) 3 1 :value] "Oat milk")`, `(set [4 2 (... T) 4 2] "draft")` |
| hide draft, U leaves | `(remove [4 2 (... U)])`, plus `set`s of T's title and label |
| rename T so its title sorts after U's | the `set`s alone: the todos stand in the order of their entities |

A handler is a value in the tree. `(:todo/check! {:item T :done true})` is
set as the `:onchange` of the checkbox when `?undone` changes.

**(iii) A page composed of two views.**

```clojure
(view (cfg:sidebar :todo/page {:html ?html})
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
| The legacy query-view spelling `(query (n ?x is: ?row) … (view ?row …))` (refused at check since stage 5, `Error::Retired`, naming the `view` form) | `tests/view.rs`, `tests/levels.rs`, `tests/places.rs`, `tests/lower.rs`, and `dialog-html`'s `html.rs`, `wire.rs`, `events.rs` and `browser.rs` → `view`/rule forms |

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
| `LowerError::Empty` | `lower::nest` | a shape with no repeat whose root reads nothing, `(view (app:main :app/title {:html [:h1 "Hi"]}))`: its root is read once and no level is left | supported: a chain with no level to keep is its constant root |
| `LowerError::Undetermined` | `Folded::one`, at poll | a row whose identity leaves a shown value several values | gone: removed from the crate. Under natural identity what is not determined is identity (§3.1); a root hole is refused at check, `ShapeError::Undetermined`; a member at two keys of one collection stands once, at its least key |
| `LowerError::Projection`, `LowerError::Fold` | `lower::nest` | the projection of a level | refused at check by building it there |
| `LowerError::Mismatched`, `LowerError::Held`, `MountError::Hanging` | `lower`, `leveled`, `Mount::new` | the crate's own bugs, never an author's input | stay errors; the check builds `Mount::new` so a bug shows at check |
| `LowerError::Counted` | `Leveled::new` | a plan that shows a count | gone with `Plan` (stage 5): no view shows a count, and counts beside rows are not built (§3.6) |
| `PlaceError::Template` | `Places::shaped`, when a page is drawn | an element or attribute the renderer's policy refuses | refused at check, `ShapeError::Template`. Accepting a view requires the renderer's policy: an analyzer given none refuses every view's markup, `Error::Unchecked`, so no document is accepted that the renderer would refuse |
| `PlaceError::Unplaced` | `Places::shaped`, when a page is drawn | a repeat whose rows stand where no element of the markup does: a repeat of text placed in markup, `[:ul (... ?t)]`, or the whole of a read put there, `[:ul ?all]` of a concept's `{:all (... ?t)}` | refused at check, `ShapeError::Unplaced`, naming the repeat: the check lays the page's places out as a page does (`Shaped::templated`) |
| `PlaceError::Hanging` | `Places::shaped`, when a page is drawn | a repeat whose rows stand under no row of the repeat it is written in | refused at check, `ShapeError::Hanging`, by the same lay-out; no document is known to reach it (a repeat whose row is a repeat is refused before, `ShapeError::Unread`) |
| `PlaceError::Unshaped` | `Places::shaped` | a shape whose value is no record with `:html` | not laid out: only a value with `:html` markup is drawn by a page, and the check lays out exactly those |
| `dialog-html` "the host cannot …" | `HtmlMount` | a host asked to make an element text or change a tag | a hole holds a scalar and an event's read is checked against the closed set `dialog-html` reads (`view/markup.rs`), so no author's input reaches these; they stay errors, the crate's own bugs |

One test walks a table of such inputs and asserts each is refused at
check, by `matches!` on its variant, or runs through select and
subscribe.

## 3. Hard cases

### 3.1 Identity, order and moves

**Decided by the maintainer, 2026-12-13, overturning `key:` and `by:`.**
A repeat takes no `key:` and no `by:`. Every claim and concept is over
an entity, so a row has a natural identity and needs no key written; its
order comes from what the language already has, a keyed collection or a
positional relation, not from an option of the repeat (human.md,
2026-12-02: "Order of repeated parts: by key, always. An author who wants
their own order uses a keyed collection"). Built: a repeat that writes
`key:` or `by:` is refused as `ShapeError::Malformed`, and the no-key
warning is gone with `key:`.

The smallest example is `(... [:li ?title])` over `(?t :todo/title
?title)`. The row variables are `?t` and `?title`.

**Identity is natural, never written.** A part's own variables are those
`assign` gives it (never a variable of a part above it, which is fixed by
the parent row, and never one of a repeat inside it, the G3 fix). Of
these, a variable is **determined** when one premise of the part fixes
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
the order its premises first name them. So over `(?t :todo/title
?title)` the identity is `?t`, and a rename is a `set` in place; over
`(?c :card/tag* ?tag)` it is `?c ?tag`, one row per value; over a join
`(?m :membership/user ?u) (?m :membership/group ?g)` read from `?g`
fixed, it is `?m` (the user is fixed by the membership). Nothing is
annotated.

The root is one per subject: its identity is the subject. A root hole
that is not determined by the subject, a cardinality-many value shown
outside any repeat, would hold several values for one subject; it is
refused at check, `ShapeError::Undetermined`, not met at run time (§2's
rule, "accepted is kept"). Data never makes a subscription fail: what
the check let through is one value a subject by the engine's own
election, and where data still offers two (a member at two keys of one
collection, written by two replicas), the row stands once, at its least
key, on every replica.

**Order comes from the collection the repeat ranges over.** The premise
that introduces the row's identity, the read whose value or subject is
the row's first identity variable, decides:

- a keyed collection, `(?l :list/item {?k ?t})`: rows stand in the order
  of the key `?k`, and a change of an entry's key alone is a `move` of
  the same row (its identity is `?t`, not `?k`);
- a positional relation (the engine's fractional positions,
  `dialog_corpus::position`, read in the analyzed form as `(:entry X
  key: ?p by: :position)`): rows stand in position order, and a write of
  a new position is a `move`; positions converge across replicas;
- anything else: rows stand in the order of their identity's values,
  deterministically.

Where a level's rows are introduced through two keyed or positional
collections (each a candidate for the row's order), the shape is refused
at check as ambiguous; the analyzer never picks one. Rows tied in the
order key (the same key in two collections' entries is impossible in
one collection; a positional tie is possible) stand in the order of
their identity.

Ordering by a value that is no collection's key, todos by title, is
written as a derived keyed collection, `(concept (?l :list/by-title
{?title ?t}) …)`, read by the view. A derived keyed collection read in
another rule's body is today an engine gap (`tests/gaps.rs`). Stage 5
does not need it: the todo list orders by its natural identity, or by
the `:at` it carries through a keyed collection. It is closed only if a
fixture needs a derived order.

What exists for the two collections today:

- **Keyed collection.** Built and spellable: a claim `(:channel/log {text
  entity})` or `{keyword entity}`, read `(?c :channel/log {?k ?m})`, in
  the analyzed form `(:entry (:one (:entity ?m)) by: :name key: ?k)`. Its
  key is a name (a symbol predicate), so it orders by text.
- **Positional relation.** Built in the engine and in the analyzed and
  legacy spellings: `(:entry X key: ?p by: :position)`, the
  `dialog/position` formula that derives a position between two
  (`tests/notation.rs`, `it_places_an_entry_between_two_with_dialog_position`).
  **Built in the agreed spelling, 2026-12-13** (`tests/positional.rs`):
  `(claim (:list/item* {position entity}) :app.list.item)`, read
  `(?l :list/item* {?at ?t})`, written at `({:member ?t :after ?lo
  :before ?hi} dialog/position ?at)`. The star says how many a position
  holds: starred an ordered bag, unstarred one, elected.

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

The todo sidebar orders its layers through the keyed collection, which
the notation spells today (`:sidebar/at {"r1000" layer}`); raise and
lower write the entry's key. A positional relation then replaces it in
stage 5, with a fixture that reorders through one and a test that two
replicas reordering concurrently converge to one order (the maintainer
asked that order lean on positional relations, since they converge).

**The spelling of a positional relation in a claim (the maintainer's,
2026-12-13).** A claim of a keyed collection writes its key type where
a record would be, `(claim (:channel/log {text entity}))`. A positional
relation is the same with the key type `position`, starred so a position
holds every member written at it: `(claim (:sidebar/order* {position
entity}))`, read `(cfg:sidebar :sidebar/order* {?p ?layer})`, its key a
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

A move across parents (a card to another list) is a remove and an add
while identity is scoped to the parent path. Making it a `move` needs
identity global within a repeat. That is possible, since `?c` is global,
but not needed for milestone 1. **Open.**

### 3.2 A field of cardinality many inside a row

The smallest example is `(... [:li ?title [:span ?tag]])` with two tags
on one todo.

- **The rule.** `?tag` is a row variable, so the implicit key
  `{?t ?title ?tag}` gives two `li`s.
- **The legacy plan.** It repeated the `span` inside one `li`
  ("A field read under cardinality many repeats what holds it"; deleted
  with the plan in stage 5).

**Answer: the rule's meaning wins.** A nested repetition must be written
as a repeat, `[:li ?title (... [:span ?tag])]`, which is a level.
The plan's implicit repetition by cardinality is removed.

### 3.3 Two definitions of one relation

The smallest example is `(view (?s :app/row {:html ?h}) …A)` and
`(view (?s :app/row {:html ?h}) …B)`. The spec's §3 (A1/A2) says that
alternative definitions of an unstarred relation **elect one whole
candidate per subject**: ranked first, then the regular election. They do
not form a union.

**A1 built, 2026-12-13; A2 not built.** A concept's claim is
cardinality one unless starred, so two definitions are two sources of
one cardinality-one relation and a read elects one whole candidate by the
engine's ordinary election: the newer wins whichever definition was
installed first, and retracting it reveals the other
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
removed. A part that may be missing is written as a repeat of zero or one
row, `(... ?list)`, which is a level that stands empty.

The conformance test pins that a *repeat* with no rows agrees both ways:
the rule derives the shell around no rows. The call case is pinned in
stage 2.

### 3.5 Opaque values

The smallest example is `(?h = [:p ?summary])` with `({:of ?s} text/upper
?summary)`, or a `(list ?row by: ?p)` folded into a variable and placed.

These are replaced whole. A change to any input of the formula re-sets the
hole. Cost: one `set` per change, however large the value.

### 3.6 A count or fold beside rows

The smallest example is `{:open (count ?t) :items (... {…})}`. The
count is a level of its own whose single row is the aggregate, as the
legacy plan's `counts` and `FoldedCount` did. They went with the plan in
stage 5, and no shape shows a count yet: this case is not built. Adding an item edits two
places: one `add` under `:items` and one `set` of `:open`. A fold whose
value is a structure (`list`) is opaque (§3.5).

### 3.7 Recursion and depth that only the data knows

The smallest example:

```clojure
(view (?n :tree/node {:html ?h})
  (?n :node/label ?l)
  (?h = [:li ?l [:ul (... ?ch)]]))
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
  (`leveled::Standing` has one variant per depth, up to four);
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

### 3.11 How a repetition is written: undecided, five candidates

**Open, for the maintainer (2026-12-13).** `(... ROW)` is built and keeps
working; it is not decided. The dictionary spread, `... {KEY ROW}`, is
no longer the lead: a map suggests that one row overrides another at
the same key, where positions let several stand together. The lead is
one positional shape (see "Positional shape", the end of this section);
the table below compares the earlier columns on the same cases.
Facts below were read from the code on this branch, at the place named.

The candidates, on the layered sidebar (`?layer :layer/label ?name
:layer/rank ?rank`):

| | Spelling |
|---|---|
| D, dictionary spread (lead) | `[:ul ... {?rank [:li ?name]}]`; unordered, `[:ul ... #{[:li ?name]}]` |
| F, spread of a fold | `[:ul ... (list [:li ?name] by: ?rank)]`, `[:ul ... (distinct [:li ?name])]` |
| E, explicit repeat (built) | `[:ul (... [:li ?name])]`, order from a keyed or positional entry |
| S, spread of one row | `[:ul ... [:li ?name]]`: splice one ROW per match |
| T, Tonk's implicit rule | `[:ul [:li ?name]]`: a many-valued hole repeats the lowest element holding all its references; `[:li {:data-for ?layer} …]` moves it outward (`design/views/examples.md`, (a) and (b)) |

**Facts from the code.**

- `list` is spelled `(list ?t by: ?position)` (`primitive.rs`,
  `LIST`, "the one fold that takes a `by:`"); `:by` is not read. On the
  keyword-based notation the consistent spelling is `:by`, `(list ROW
  :by ?rank)`; either is a one-line reader change. Recommended: `:by`.
- `list` keeps one entry per distinct (position, value), not per match:
  `reduce.rs` `fold_positioned` sorts by position then value identity
  and lists "an input held at one position twice … once"; without
  positions it dedups by value identity. `distinct` is a set of values.
  So two layers both named "Draft" at one rank are one entry under F:
  a fold's set semantics would merge two rows. Under F a row's identity
  must be defined apart from the fold (the match's undetermined
  variables, as for E and D), or two rows collapse.
- `count` counts matches; a fold groups by the write's entity and the
  other head values (`rule/write.rs`, `Fold`), which in a level is the
  enclosing row's identity.
- Order today: a row introduced by a keyed entry `(?l :list/item {?k
  ?t})` is identified by `?t` and ordered by `?k`; a key change alone is
  a `move` (`shape.rs`, `assign`; `conformance.rs`
  `it_moves_a_row_whose_key_changes_alone`). Rows at one order key stand
  in the order of their identity (`leveled.rs`, `RowKey`). One member
  under two keys stands once, at its least key (`determined.rs`).
- A value `{?k ?v}` in a head today is a keyed collection's entry, the
  dictionary relation (`(claim (:list/item {text entity}) …)`), and
  `{... ?entries}` spreads a map in syntax rules; nothing reads `{?k
  ROW}` in a value as a one-entry map.

**The cases.**

| Case | D `... {K ROW}` | F `... (list ROW :by K)` | E `(... ROW)` | S `... ROW` | T implicit |
|---|---|---|---|---|---|
| Flat list | `[:ul ... {?rank [:li ?name]}]` | `[:ul ... (list [:li ?name] :by ?rank)]` | `[:ul (... [:li ?name])]` + a keyed entry for order | `[:ul ... [:li ?name]]` | `[:ul [:li ?name]]` |
| Identity of a row | the match's undetermined variables (`?layer`); the key is position only, so a key change alone is a `move` | as D, but only if identity is defined apart from the fold; the fold alone merges equal (key, row) | natural identity, as built | as E | as E |
| Order | by key, then identity | by `:by`, then value: merges equal pairs | the introducing entry's key, else identity | identity, unless a dictionary or entry orders it | identity, or `data-…` entry |
| Same key twice (two layers at rank 1 after concurrent reorders) | (a) strict dictionary: one entry per key, elected, the other row vanishes; (b) both stay, by key then identity; (c) a composite key `{[?rank ?layer] ROW}`. Recommended (b), (c) available: it is what the built shape path already does for rows at one order key, and data never removes a row an author did not remove | merged when the rows are equal, else both | both, by key then identity | — | — |
| Nested three deep | `... {?k [:li ?t ... {?j [:span ?x]}]}`: each spread a level over the variables its row ranges over that the enclosing level does not determine | as D | as built | as D | each undetermined variable's lowest containing element; needs the determination analysis to know what "many" is |
| Sibling repeats | two spreads under one parent: two chains | as D | as built | as D | two variables with disjoint lowest elements; one variable referenced in two siblings repeats their parent (LCA) — `examples.md` (a) says the opposite for `[:li [:b ?n] [:i ?n]]`, an inconsistency to settle |
| Empty level | the parent stands with no children | as D | as built | as D | as D |
| Row grouping several variables | `{?k [:li ?a ?b]}`: identity is every undetermined variable of the row's match; a cross product of unconnected variables is warned at check | as D, plus the same warning when ROW and `:by` are not connected through the body | as built | as D | two variables at one element make one level of their pair; unconnected, a cross product: warn |
| Wrapper element referencing no variable | `[:ul [:div ... {…}]]` fine | fine | fine | fine | cannot repeat it without an attribute reference |
| Plain data, no element | `{:items [... {?k {:text ?t}}]}` is a vector of rows in key order; `{:items {?k {:text ?t}}}` without the spread is the dictionary itself | `{:items [... (list …)]}` vs `{:items (list …)}`: one value (a list), so the spread adds nothing; ambiguous | `{:items (... {:text ?t})}` as built | `{:items [... {:text ?t}]}` | no element to repeat: a field must become a sequence, which needs a marker; T cannot say it |
| Row is one variable | `... {?k ?row}` | `... (list ?row :by ?k)` | `(... ?row)` | `... ?row` collides with spreading a built collection `?row` | `[:ul ?row]` collides with showing a list value |
| Spread of a built collection beside a repetition | `... ?rows` splices a value; `... {…}` and `... #{…}` build from matches: told apart by syntax | `... (list …)` builds; `... ?rows` splices: consistent ("splice the sequence this evaluates to") | `(... ?list)` repeats a row; `... ?list` would splice: two meanings of `...` | `... ?x` is both: the conflict | n/a |
| Read side (destructuring) | `{?k ?v}` reads an entry, `{... ?entries}` the rest: the same shapes as written | as today | unrelated | `?first ... ?more` reads a sequence; S writes one per match: different | n/a |
| What the check refuses | a key not bound by the row's match; a cross product (warn); `#{ROW}` whose row holds a control writing a hole of the row (warn: its identity is its value, so an edit is remove + add and loses focus; use D) | a fold whose row and `:by` are unconnected (warn); `{:html (distinct ?h)}` where one value is expected | as built (`Malformed`, `Ordered`, …) | ambiguity with a built list | sibling and cross-product ambiguities |

**Set semantics, `... #{ROW}`.** Two matches with equal rows are one
row: the row's identity is its value. A content change is a remove and
an add, so an input inside such a row loses focus on edit; the check
warns when a set row holds a control whose handler writes a hole of the
row, and points at `... {KEY ROW}`.

**Incremental.** D, F, E and S are all one level of the leveled
subscription: rows by natural identity, the key as order, a key change
alone a `move`. A spread of a fold is "a fold beside rows" (§3.6) only
if it is folded whole; to keep it as rows the fold's set semantics must
give way to the match's identity, which is D's rule. So D and E are the
same machinery; F needs identity defined apart from the fold.

**One mechanism for order.** `... {?key ROW}` over a stored collection's
own key, `(cfg:sidebar :sidebar/at {?key ?layer})`, and over any other
value, `?rank`, are one rule: the key is the order, the entity the
identity, as the built entry rule already is.

**Migration.** Every `(... ROW)` on the branch becomes `... {K ROW}`
where an entry introduces the row (K the entry's key) and `... #{ROW}`
or `... {?id ROW}` elsewhere; the sidebar becomes `[:ul ... {?key
[:li …]}]` over `(cfg:sidebar :sidebar/at {?key ?layer})`, or over
`?rank` with no stored collection at all. A mechanical rewrite of the
fixtures: a reader change, a shape-analysis change to read the order
from the dictionary key, and the fixtures.

**Positional shape (the lead, 2026-12-13).** The semantics every
spelling must hold: an ordered bag; several rows may share a position
and none overrides another; ties stand in the order of the row's
natural identity; a position change alone is a `move` of the same row;
a row's identity is the match's natural identity, never its position.

What the engine's positional relations are, from the code: a position
is an ASCII string in plain byte order, a fractional index
(`dialog_corpus::position`: a major byte, a base62 integer part and a
fractional tail). A new position between two neighbours takes its tail
from a bias derived from the member's identity, so one member inserted
between the same neighbours on two replicas gets byte-identical
positions, and two members disperse. "Colliding positions stay benign:
the EAV key totals the order as `(position, member)`": several members
may share a position, and they stand in the order of the member. That
is the ordered bag above, ties by identity, which is the built shape
path's order too (`RowKey`: order key, then identity). The analyzed
read is `(:entry X key: ?p by: :position)`.

| Spelling | Integer rank (`?rank`, derived) | Real position (positional relation) | Ties |
|---|---|---|---|
| A `[:ul ... (list ROW :by ?rank)]` | orders by the value | orders by the position | kept only where rows differ: `list` dedups equal (position, value) (`reduce.rs` `fold_positioned`), so rows need identity apart from the fold |
| B `[:ul ... #{[?rank ROW]}]` | a set of pairs | as A | equal (position, row) pairs merge: set semantics, rejected |
| C `[:ul ... #{ROW}]`, order from the entry that introduces the row's entity | no order syntax: a rank is no entry, so a derived rank cannot order (rows by identity) | orders by the entry | by identity |
| D one positional shape in claim, read and value | `(at ?rank ROW)` | `(at ?pos ROW)` | by identity |
| E `[:ul ... {?k ROW}]` | orders by key | orders by key | reads as one-per-key (the override the maintainer objects to) |

D, the shape: `at` names "a member standing at a position", the same
three places:

- declared: `(claim (:sidebar/layers (at position entity)) :app.sidebar/layers)`,
  a positional relation whose members are entities, stored as the
  engine's positional relation (position as the attribute predicate,
  `(position, member)` totalling the order);
- read: `(cfg:sidebar :sidebar/layers (at ?pos ?layer))`, analyzed as
  `(:entry ?layer key: ?pos by: :position)`; the member is the row's
  identity, the position its order; a change of position alone a `move`;
- built and spread: `[:ul ... (at ?pos [:li ?name])]`, one row per
  match, ordered by `?pos` then the row's natural identity; ties kept.
  `?pos` may be any ordered value: a real position, or a derived rank.

Two replicas reordering concurrently converge: each move writes a new
position derived from the neighbours and the member's identity; after a
merge the stored `(position, member)` pairs total one order on both, and
a member moved by both stands once, elected like any cardinality-one
cell of its position (the positional fixture and the two-replica
convergence test are stage 5's).

**Recommendation.** D with A's ordered-bag semantics (rows keep the
match's identity, never the fold's set semantics), A as the fallback
spelling, B dropped (set semantics merge rows), C kept for "order by
whatever entry introduces the entity" where no order is written, E
rejected (it reads as override). This agrees with the coordinator's
recommendation; the code adds one caution: `list` as built dedups equal
(position, value), so A needs row identity defined by the match, which
is D's rule anyway. Costs from here: a reader for `at` in three places,
the claim spelling over the engine's positional relation (owed by stage
5), the shape analysis reading order from `at` as it reads it from an
entry today, and a mechanical rewrite of `(... ROW)` fixtures.

## 4. Cost

| Example | Engine work per change | Edits |
|---|---|---|
| (i) item ticked | the items level, one row's premises | 1 `set` |
| (i) item added | the items level, one row | 1 `add` |
| (i) card moved to another list | the cards level, one row; its items and tags levels for that card | 1 `remove` + 1 `add` of the subtree (a `move` once identity is global) |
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
  entry.** Delivered for a repeat over a keyed collection, `(... X)` over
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
5. **The rest of §3.** Cardinality-many as written repeats, alternative
   definitions by election, counts beside rows. `Markup`, `:html/render`,
   `Watched::poll`'s `Maintainer`/`Patch` and the legacy query-view
   spelling are deleted, with their tests moved (§2). Built first: every
   view is kept as a shape, one that repeats nothing a shape of its root
   alone, so a view stores no rule and its handlers are events the page
   posts. The grocery row, the chat line and the chat's channel list
   (now a repeat of the page, its hand folds gone) are drawn through
   their subscriptions. Built next: natural identity and the order of
   an entry (§3.1), `key:` and `by:` refused, the sidebar ordered by its
   keyed collection, and a variable as near the root as a repeat given
   to the root, so the chat page no longer shows its channel to keep it
   there.
   Built last: `Markup`, `:html/render`, `Watched::poll` with its
   `Maintainer` and `Patch`, `Plan`, `Step::View`, `Answer::Rendered` and
   `Live::watch_plan` are deleted, so a view has one rendering path; the
   legacy query-view spelling is refused, `Error::Retired`, naming the
   `view` form; a handler in markup no view holds is refused,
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
