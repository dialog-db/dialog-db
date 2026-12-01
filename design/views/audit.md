# Audit: where a view is not a rule or a query, 2026-12-01

Held to the principle at the top of [plan](plan.md). Everything below
was read at `de9443f` and probed by a scratch test, since deleted.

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
     It should be a diagnostic, not markup.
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
