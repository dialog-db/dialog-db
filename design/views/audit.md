# Audit: where a view is not a rule or a query, 2026-12-01

Held to the principle at the top of [plan](plan.md), and to the
maintainer's sharpening of it, 2026-12-01: "Query is also a just a rule
but just a terminal one". So the comparison is not view against query
against rule. There is one thing, a rule, and one property, terminal,
which only widens what its body may use (a fold, `distinct`). For each
difference below, the question is whether it follows from terminal or
is only history.

Everything below was read at `de9443f` and probed by a scratch test,
since deleted.

Each item gets one verdict:
- **unused**: the general mechanism already does this, and the view
  path does not use it;
- **needs**: the general mechanism needs the thing named;
- **renderer**: genuinely renderer-side.

## What the probe showed

- **A rule can conclude markup as a value today.**
  `(rule (todo/shown ?t markup: [:li ?title]) (todo ?t title: ?title))`
  is accepted, and `(select (todo/shown todo:1 markup: ?m))` answers
  `[:li "Buy milk"]`. What is refused is the `(view …)` form inside a
  rule, as `Error::Unknown`.
- **Two rules of one head with different constants are a union, but
  the constant does not tell their rows apart.**
  - Rules `(todo/r ?t is: ?x display: :ui)` and `… display: :tui` are
    accepted.
  - `(select (todo/r todo:1 is: ?x display: :tui))` answers both
    rules' values: 2 rows.
  - With `display: ?d`, it answers all 4 crossings.
  - The reason: a concept-shaped head is stored as separate attributes
    of its entity, so a row is keyed by the entity, not by its head
    constants. This is paged spike finding 4 again.
- **Two `query` definitions of one name are refused as `Twice`**, even
  when their head constants differ.

## The items

1. **A query has one definition per name; rules of one head are a
   union.** Verdict: **needs**.
   - In one document, `defines` (`expand.rs`) refuses a second as
     `Twice`.
   - Across documents, `Expander::queries` keeps one tree per name, so
     the last wins.
   - `reach`, `selected`, `Selection::compile` and `Plan::of` each take
     one tree.
   - What is needed: the notation's queries keep several definitions,
     and compile as a union, as rules already are.
   - That alone does not make `display:` work. The head constant must
     key the row: relations whose rows are tuples, not attributes of
     the entity. That is an engine change (see the probe).
2. **"A rule cannot conclude markup."** Verdict: **unused** for flat
   markup, **needs** for nested.
   - Paged spike finding 5 ("A rule cannot conclude markup") was wrong
     as written. The probe's rule concludes `[:li "Buy milk"]`. Only the
     `(view …)` form inside a rule, and a fold, are refused.
   - Flat markup is a value a rule head builds, as the probe shows.
   - Markup that collects rows, `[:ul ?items]` with `(distinct ?items)`,
     needs a fold. A fold is refused in a deductive rule
     (`compile_rule`, `dialog-query/src/rule.rs`, `ReduceInOpenRule`;
     the notation's `deduce` in `compile.rs`). It is admitted in a query
     and in a subscription (#908's nested fold).
   - So nested markup is a query, not a rule, unless the engine admits
     a fold over a relation that is not being derived.
3. **`Plan`, `Maintainer` and layers maintain a view instead of the
   engine's subscription.** Verdict: **needs**, the per-level nested
   fold and (A)'s lowering.
   - They exist because nested markup is one fold per collected query.
     The notation splits it into layer subscriptions and joins them on
     the client.
   - What is genuinely renderer-side: `Places` (where holes land in the
     template), the mount (edits by key path), the appliers, `TextLog`.
     These are **renderer**.
4. **Head labels are not parameters for a view.** Verdict: **unused**.
   - For an ordinary query, `selected` (`expand/query.rs`) puts the
     call's constants into the query.
   - For a query with a `view`, it skips that on purpose: "A query
     whose answer is markup is laid out for whatever entity it is
     rendered for, and is not."
   - `Plan` then keeps only the entity (`given`), and each layer's rule
     concludes every head label. That is why a label that is only
     compared is refused (`RequiredBindings`) and an ask's label
     constant is lost (spike findings 2 and 4).
   - The view path should take the same substitution.
5. **Views and queries are not stored.** Verdict: **needs**.
   - `apply::stage` asserts rules and concepts (`Step::Deduce`,
     `Step::Induce`, `Step::Transient`).
   - A `query` gives no step: `define` keeps it in analyzer memory.
     A `select` or a view is `Did::Asked`.
   - What is needed: definitions as facts (`design-boundary.md`, step
     4, not built; the `definitions-plan.md` it cites is not in the
     repository). Then storage, sync, identity, upgrade and discovery
     come from the general path.
6. **Other view-only paths:**
   - **`(view ?x template)`** is a body form only a query takes. Under
     item 2 it would be the head's markup value. Verdict: **needs**
     item 2's fold.
   - **`compile::compiled`** turns `select` plus `is_markup` into
     `Step::View(Plan)`; `apply::answer` sends that to
     `Live::rendered`, and `Live::watch` gives a `Watched`, not a
     `Standing`. Verdict: goes with item 3.
   - **The template reader's HTML lists** (`view/markup.rs`, `ELEMENTS`,
     `SCRIPTED`, `safe`) are a renderer's acceptance applied in the
     notation. Verdict: **renderer**, the policy move.
   - **A query not found, shown as its source** (`view-source`,
     `CALLED`). Verdict: **view-only**, kept only as a diagnostic aid.
     It should be a diagnostic, not markup. **Done 2026-12-01:** the path
     is removed. Markup holding the whole of a read is refused where the
     view is defined, naming the read and the undefined query
     (`it_refuses_markup_that_collects_a_query_no_document_defines`,
     `rust/dialog-notation/tests/view.rs`).
   - **`:on/` events bound to commands in a template.** Verdict:
     **unused**. Option (a), events on `view:` and a rule to `control:`,
     already moves dispatch to rules (`stack.rs` tests). The template's
     `:on/` command binding duplicates it.

## (c)'s own additions, judged the same way

- **`Drawn`** opens a second subscription per row in notation code, and
  joins it on the client. It stands in for a join: "this row is drawn
  by that view" is a call of a query named by a value. Verdict:
  **needs** a call by name from data, or the list's rule joining the
  member to its row's markup, which item 2 allows for flat rows.
- **`Resolver`** stands in for looking up a definition by name.
  Verdict: **needs** item 5, then the display constant matched by item
  1.
- **`Broadcast::Open`/`Close`** exist only because of `Drawn`'s second
  subscriptions. If the engine evaluated the join, a row's view would be
  levels of the same fold, declared by the plan. Verdict: goes with
  `Drawn`.
- **`Broadcast::Unresolved` and `ViewError`.** An unknown view name is
  an unknown relation: refused at check for a static call, and no rows
  for a call by value. Verdict: goes with `Drawn`.
- **`names` reads `subject` and `data-view` off the row's element.**
  Verdict: wrong layer. The member and its view are fields of the row
  the query answers (`list/item … view:`). Reading them back out of
  presentation attributes is backwards.
- **Not stand-ins:** the mount's move ordering fix, and its taking a row
  retracted by both parent and sibling chains. Verdict: **renderer**.

## Progress, 2026-12-01 (night)

- **Items 1 and 4 are done**, by the notation worker on
  `feat/notation-poc`, merged at `d7f215e`:
  - a query is the union of its definitions, each matched by its own
    head;
  - a view takes an ask's constants.
- **Views over a union are done**, by this branch at `3f44370`: a view
  is laid out from the definition its call answers.
- **Step 3, rows keyed by the whole head,** is what the
  collection-key-as-field decision answers for concept-headed rules:
  the variant is the key. That is the notation worker's.

## A list that binds its rows' entity shows one row, 2026-12-01

Reported, not fixed. Take `(query (todo/list ?l is: ?page display: ?d)
(todo ?t list: ?l ...) (todo/row ?t is: (distinct ?rows) display: ?d)
(view ?page [:ol ?rows]))`. One list holding two to-dos is drawn with
one row: the first, by key. A `select` of the same query answers both.
Found writing `rust/dialog-notation/tests/display.rs`. The tests there
pass the list to the rows' query instead (`todo/row ?t list: ?l …`
called as `(todo/row _ list: ?l is: (distinct ?rows))`), as the
existing fixtures do.

**Cause: the view layers, not the general mechanism.** Three rules of
the plan and the maintainer meet. All three are in
`rust/dialog-notation/src/view/`:

1. **A collected call is not keyed by what is bound above it.**
   `Builder::instantiate` (`plan.rs`) keys a collected query's
   instances by the terms of its head the call leaves free, skipping a
   variable already bound above (`!above.contains(variable)`). `?t` is
   bound by the list's own condition, so the rows' place gets no key,
   and stands once per list.
2. **The repeat rule sees fields read under cardinality many, not an
   entity read backwards.** `many` (`plan.rs`) finds the variables a
   premise reads as several rows by the fields' wrapped cardinality.
   `(todo ?t list: ?l ...)` with `?l` given binds many `?t`, a lookup
   by value, and no field of it is of cardinality many. So nothing
   repeats.
3. **The maintainer shows the first row behind an instance.**
   `Maintainer::shown` (`tree.rs`) takes "the first of those behind
   it". The list's one instance has several rows behind it, one per
   `?t`, and the collected rows join the first.

**What would make it right, in the view layers:** a variable a layer's
conditions bind to several values for one key of the place above is a
repeat, whatever reads it. That generalises step 3's rule from "a field
of cardinality many" to "not determined by the keys above". The engine
answers the rows already. This becomes moot when (A) lowers a view to
nested folds, whose levels are keyed by what they group by.

## The shortest path to a view being a `(query …)`

1. **Item 4:** views take the ordinary query's constant substitution.
   This is a notation change and removes spike findings 2 and 4.
2. **Item 1:** several definitions per query name, compiled as a union,
   in the notation. Overlapping heads are refused at check.
3. **Engine:** a relation's row keyed by its whole head tuple, so a
   head constant such as `display: :tui` tells rows apart. Without this,
   step 2 crosses the rows, as the probe shows.
4. **Item 5:** definitions as facts, which gives storage, sync and
   discovery.
5. **Item 3:** the per-level nested fold, then (A)'s lowering of nested
   markup to it. `Plan`'s layers, `Maintainer` and `Drawn` go; `Places`,
   the mount and the appliers stay.

Steps 1 and 2 are the notation's. Step 3 is the engine's and gates
`display:`. Steps 4 and 5 are already planned elsewhere.

## Terminal or history

The general fix belongs to the notation worker: head constants, several
definitions per name, and query and rule through the same code. Against
it, the items above sort like this.

- **Follows from terminal:**
  - item 2's nested markup: a fold is a terminal rule's;
  - item 3's per-level fold, which a terminal rule's fold needs to be
    maintained incrementally.
- **History:**
  - items 1 and 4, the one-definition rule and the skipped constant
    substitution;
  - item 5, the notation keeping queries in analyzer memory;
  - item 6's `Step::View`, `Watched` and `view-source` paths;
  - (c)'s `Drawn`, `Resolver`, `Open`/`Close`/`Unresolved` and `names`.
- **View-specific after the general fix:** only building markup as a
  value (the `view` formula below), and what a renderer does with it:
  `Places`, the mount, the appliers, and the renderer's accept or refuse
  policy.

## The maintainer's proposal: `view` takes `display:`, 2026-12-01

His words: "If we define view so it also takes display parameter that
would make forgetting difficult and cause compile errors when
forgotten". So `view` is an ordinary formula with `display:` as a term
it requires, `(view ?row [:line ?title] display: ?d)`. A definition
that carries no display fails to compile by the general rule for a
formula's required terms, not by a view-specific check.

**What `view` is today: a form the expander treats specially, not a
formula.**
- In a query's body, the `Some("view")` arm of `body`
  (`expand/query.rs`) takes it apart, keeps it as `Body::view`, and
  reads the template with `view::template`.
- At top level it is refused, and in a rule's body it is refused as
  `Error::Unknown` (probe).
- It never reaches the engine: `Plan` reads it from the analyzed tree.

**Formulas today.**
- A notation formula is compiled by name in `compile.rs`
  (`fn formula`): `+`, `-`, `*`, `/`, the comparisons, `id`,
  `position`, `value`.
- The engine's formulas are structs deriving `Formula`
  (`dialog-query/src/formula/`). Every field that is not `#[output]` is
  a required cell.
- Leaving one out is the engine's general error: "Formula {formula}
  application omits required cell" (`dialog-query/src/error.rs`). So
  is binding one to an unbound variable ("passes unbound variable …
  into required cell").
- A tuple in a premise already compiles to a pattern bound to a fresh
  variable (`Term::Struct`, `shape` in `compile.rs`), so a formula's
  cell can take `[:line ?title]` built from bound variables.

**What it would take to be a plain formula:**
1. An engine formula, say `View { of, display, #[output] is }`, that
   gives `is` as the composite `of` built from its bound parts, with
   `display` a required cell.
2. A `"view"` arm in the notation's `fn formula`, beside `+` and
   `position`.
3. The expander's special arm removed, so `(view …)` is read like any
   formula, in a rule or a query alike.
4. Nested markup collects with `distinct`, a fold: allowed only in a
   terminal rule. That is the one place terminal matters.

**How `display:` behaves:**
- **A leaf for one display**, `(query (todo/row ?t is: ?row display:
  :tui) … (view ?row [:line ?title] display: :tui))`. The cell is a
  constant, so it compiles.
- **A parent that threads**, `(query (todo/list ?l is: ?p display: ?d)
  (todo/row ?t is: (distinct ?rows) display: ?d) (view ?p [:ol ?rows]
  display: ?d))`. `?d` is bound in two ways:
  - by the ask's constant, which needs item 4's substitution;
  - by the child's head constant, where a child definition matches,
    which needs item 1's several definitions and the engine's tuple
    keying (probe).

  If neither binds it, compiling fails by the general rule: an unbound
  variable passed into a required cell.
- **An ask from a renderer**, `(select (todo/list list:1 is: ?p
  display: :tui))`. A constant, substituted down the parent's
  definition (item 4).

**Where the renderer's policy applies.** It is keyed by the value of
the `display` cell:
- **When the cell is a constant in the definition:** at check, under
  the policy for that value.
- **When it is threaded:** at plan, once the ask's constant reaches it,
  under the asking renderer's policy.

**Open, as before:**
- A replica reading synced definitions checks them under its own
  policies before it plans them.
- A build with no `ui` policy, given a definition whose `display` is
  the constant `:ui`, either skips it or refuses the document.
