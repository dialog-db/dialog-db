# Tonk's libraries rewritten in the relation notation: findings

A paper exercise, 2026-12-04: Tonk's ten shipped libraries
(`rust/tonk-core/assets/library/*.yaml` at tonk `d19a353f5`) rewritten in
the second spelling of [the sketches](../sketches.md). Nothing was built
or run. The ports are beside this file, each following its source form
by form with `; YAML a-b` line references. `profile.yaml` was ported last and its findings are in section 5; sections
1 to 4 count the first nine only. Written by the worker that did the port; saved by the
supervising session.

## Conventions the ports use

- **Attributes:** `(claim (entity :short/name TYPE) {:the :stored/attr :cardinality :one|:many})`.
- **Concepts:** a concept becomes a `query` with a record value. A
  one-field concept becomes just its claim. A partial concept (declared
  only to write some of the fields) is dropped.
- **Views:** the `ui` facet is a second definition under the model's
  name, with `(?view :html/render …)`. Every other facet is its own
  relation, such as `:x/directory` or `:x/label`. A view of no entity (a
  directory) has a constant subject naming the model, such as
  `(:prose :prose/directory ?v)`.
- **Commands:** `(claim ([:action] :x/verb {…}) {:the … :in :control :cardinality :many})`.
- **Events** are inline in the markup: `:on<type> (:action :x/verb {:f .detail.p})`.
- **Rules that make an entity** from a command use `({…} entity/from ?e)`.
- **`dialog.*` attributes** are claimed under their own name, such as
  `:dialog.branch/name`.
- **Bodies not shown:** JavaScript method bodies over about 5 lines and
  `<style>` blocks are written `"…"` with their source lines. Markup is
  ported in full.

## 1. Per library

| library | claims attr + cmd | data queries | views | deduce / assert / retract | data asserts | source: attr / concept / cmd / rule / view / event / other |
|---|---|---|---|---|---|---|
| issue | 6 + 0 | 1 | 0 | 0/0/0 | 0 | 6 / 1 / 0 / 0 / 0 / 0 |
| meta | 8 + 0 | 2 | 0 | 0/0/0 | 0 | 1 / 4 / 0 / 0 / 0 / 0 |
| prose-editor | 1 + 1 | 1 | 2 | 0/1/0 | 2 | 1 / 1 / 1 / 1 / 2 / 1 / element, seed |
| version-control | 11 + 2 | 4 | 7 | 0/1/1 | 3 | 0 / 6 / 2 / 2 / 7 / 2 / 2 routes, element |
| table | 14 + 9 | 5 | 10 | 0/8/1 | 1 | 13 / 10 / 9 / 9 / 6 / 9 / 16 seed forms |
| code-editor | 3 + 0 | 1 | 0 | 0/0/0 | 4 | 0 / 2 / 0 / 0 / 0 / 0 / element, 4 seed forms, 141 components |
| tree-inspector | 52 + 3 | 1 | 1 | 13/9/1 | 3 | 0 / 19 / 3 / 23 / 1 / 3 / 2 routes, element |
| notebook | 7 + 6 | 5 | 5 | 6/6/4 | 6 | 3 / 9 / 6 / 16 / 5 / 4 / 2 routes, element, 7 seeds |
| core | 101 + 13 | 36 | 25 | 2/3/0 | 7 | 6 / 49 / 12 / 9 / 28 / 8 / 4 elements, 8 components, 5 seeds |
| profile | 86 + 30 | 37 | 31 ported, 3 only named | 20 deduce | 31 | see section 5 |

- **meta:** the 8 claims include `:branch/upstream` and
  `:replica/active-branch`, each the whole of a one-field concept.
- **table:** the 10 views are 4 row views, 4 directory wrappers, and the
  grid's `ui` and `directory`, against 6 in the source.
- **tree-inspector:** 19 concepts become 52 claims plus 1 query, because
  a derived concept becomes a claim per field plus a deduce.
- **core:** 6 source views cannot be written at all (`tonk:_`, `site`,
  `space/route`, `directory/route`, `artifact/route`, `adhoc/route`), and
  `workspace/shell` is only partly ported. The 25 view queries include 2
  helper fallbacks that are not in the source.
- **Not in the source:** those 2 fallbacks, a `block/inserted` helper in
  notebook, and core's `:element` query.

## 2. What had to be proposed, and what does not fit

Counts are over the nine ported libraries.

### Proposed (the sketches did not say; the port chose a form)

1. **Descriptions become comments.** Tonk stores them as data and
   requires them on attributes. Every claim, concept and rule loses its
   description from the branch: hundreds. A `:doc` key in the claim map
   would be the natural place.
2. **Pinned URIs.** Pinned concept URIs become relation names (about 60
   pinned concepts). Pinned entity URIs (`id:…`, `tonk:…`, `case:none`)
   are written as literal subjects, in every seed and route.
3. **Content-derived entities in data asserts.** In an assert with no
   premises, an unbound subject means the entity derived from what is
   said about it. 10 elements, 3 unpinned routes.
4. **`&anchor` written as a fact,** `(id:x :name/entity ?e)`. 10.
5. **`(include/text "…")`**, in 4 libraries, about 60 times.
6. **Keyed dictionaries** as a claim typed `{symbol text}`, written as a
   record. Core's 4 claims and every element.
7. **Keyed collections with variable keys:** `{position entity}`, read
   as `{?key ?block}`. Notebook, 9 reads and writes.
8. **Inline events** (`:on<type>` with `.detail.x` paths): 29 bindings.
9. **Directory views with a constant subject:** 12.
10. **Several `...` splices in one template:** 3 views. Their grouping
    is undefined, and in version-control the reads they splice join into
    a cross product.
11. **Ordered splice** `(... ?x :by ?k)`: 1, notebook.
12. **`(str …)` in markup:** 4.
13. **`:html/x` attributes** for the source's `html:`: 10.
14. **Valueless HTML attributes as `true`.**
15. **Relation names as values.** `:route/concept`, `:site/concept`,
    `:intent/command` and `seed/name` pointing at `:blank` all hold a
    relation name, which needs a type the sketches do not list. 9.
16. **Resolvers as record-valued relations** (`tree/node`, `tree/span`,
    `tree/entry`, `tree/value`): 13 premises. Formulas with named inputs
    (`dialog/position`): 2.
17. **Layers other than control:** `:in :session` on 3 tree-inspector
    claims. Core names four layers in prose only and declares none: the
    session overlay, session facts, and the `state:here` and `state:self`
    overlays.
18. **Control-layer claims on an entity, not `:action`:** dialog's probe
    and fetch, and core's `tonk/load`. 3.
19. **Sized types** `natural:64` and `float:64`: 12.
20. **Recursion in deduce:** notebook's block positions.
21. **Optional members in a command's record type:** `intent/suggest`,
    6 fields.
22. **The source's command `this:` becomes a field:** `seed/name`.
23. **Two definitions plus `unless` for a "no row" fallback:** 1.

**Picks.** No library of the nine reads with a pick other than the
default or all, so no attribute is read with two different picks. The
one candidate is notebook's `block/stray-entry`, which the source says
is a workaround for a `min` pick that would be unstratified inside the
position recursion; writing the pick at the read does not fix that.

**A layer as a parameter.** None of the nine reads or writes a layer
chosen at run time. The fixed layers other than control are in item 17.

### Does not fit

1. **A relation named by data.** `model={dom.host/model}` (3:
   prose-editor, table, core's roster); `model={concept}` in the `site`
   view, which every page goes through; `model=tonk/space`, the model a
   name points at (2); `model={model}` and `view={view}` from URL text in
   core's directory, artifact and ad-hoc routes; and `tonk:_`, the
   default directory for any model that has none. Together this is
   Tonk's generic browser and router, about 9 places. The notation reads
   a relation only by a literal name.
2. **Reading another branch or space,** `with="{branch}@{repo}"`: 6 in
   version-control, 2 in notebook, 5 in core.
3. **Host context** `{dom.host/with}`: 1, core's blob view.
4. **A command as one record-valued attribute.** Four things break:
   - palette rules that conclude one field of a command onto an intent
     (notebook's retitle, core's install and expel): 3 rules;
   - palette metadata (`action:` words, `role:` on fields) and
     `intent/action` facts said about the command itself: 4 commands;
   - commands that deliberately share another command's attributes for
     one Rust handler (`space/enable-sync` with `space/create`,
     `agent-handoff` with `new-agent-invite`): 2;
   - `intent/answer` and `intent/reading` pointing at a command's
     entity, which no longer exists.

   Every command a worker handles also changes its stored shape: the
   Rust handlers read one attribute per field.
5. **Overriding a library view by asserting it again.** Core's blob view
   says it is "overridable". A second definition is an alternative, so
   both would render.

## 3. What got shorter or clearer, and what got longer or harder

**Shorter and clearer.**

- **Partial concepts disappear.** table: 5 (`sheet-name`,
  `cell-content`, `cell-style`, `column-width`, `row-height`). notebook:
  2 (`named`, `blocks`). code-editor: 1 (`language/word`). meta: 4
  one-field concepts become plain claims. tree-inspector: the `==`
  premises that existed only to rename a variable for a concept head go.
- **Attributes repeated across concepts collapse to one claim.** issue:
  all 5 attributes were declared twice. notebook: title 3 times, and the
  block sequence twice with different picks. core: `invitation` restates
  authorization and credential under new labels, `seed/prior` twice, and
  site attributes are declared again in every route model.
- **Derived concepts become queries.** Core's `tonk/agent-invite` (a
  concept, a rule, two attributes and a comment explaining the
  workaround) is one query. `member/account` drops an attribute nothing
  stores. The `blob`/`asset` mutual recursion becomes two definitions
  under one name.
- **Route models no longer need pins,** since relations are told apart
  by name. The source warns of this hazard in core, notebook and the
  routes guide.
- **Commands no longer collide structurally,** so the source's
  workaround prose and per-field namespaces lose their reason.
- **Optional on the read fits** route models and core's element listing,
  which the source says needs "a dialog-query change".

**Longer or harder.**

- **Short names are global.** `:branch/name` collided: it means
  `xyz.tonk.branch/name` in meta and `dialog.branch/name` in
  version-control. tree-inspector needed names like
  `:tree-inspector.node/kind`.
- **Derived attributes an element reads by attribute name** need a claim
  plus a deduce whose head lists every field. tree-inspector's node has
  16 fields named 3 times in each of 2 deduces.
- **Directory facets double:** table has 4 views and 8 queries.
- **No command entity.** Notebook needed a helper query so six rules
  derive the same block entity.
- **Inline events duplicate:** notebook's 4 bindings are written twice.
- **Retracts restate their premise:** version-control's uncomment.
- **Facets multiply relation names:** `tonk:repository` has 3 HTML views
  (`ui`, `label`, `title`), and `member/account` gets a label in core and
  a row view in version-control.
- **Two definitions under one name on every model that has a view** (the
  data record and the view). Core's `share/blocked` also puts a claim
  and a query under one name.

## 4. Questions for the maintainer, most consequential first

1. How does a query read a relation whose name is data (the site and
   route model, `/<model>`, `{dom.host/model}`), or is Tonk's generic
   router out of scope?
2. Is a command one record-valued attribute, given that the palette
   concludes single fields, worker handlers read an attribute per field,
   and two command names deliberately share attributes?
3. Can a relation name be a value stored in a fact (`:route/concept`,
   `:intent/command`), and what is its type?
4. How does a read target another branch or space (`with=`)?
5. Are descriptions stored (a `:doc` key)?
6. Can two claims of one attribute coexist across libraries, and is the
   short name global?
7. What does `...` group by when a template has several, and how is
   order given?
8. May a deduce be recursive, and can an attribute be both stored and
   derived?
9. How is a library view overridden, not added to?
10. Do commands get an entity, or does a rule that mints from a command
    restate its record?

## 5. Profile (9,241 lines of YAML, 3,235 ported)

Ported after the first nine. YAML 1 to 1607 was written by a second
agent and reviewed by the worker; a comment in `profile.clj` marks where
the worker's own part begins. One inconsistency is left in the file:
`with:src="look"` is marked DOES NOT FIT in the first part and written
as reads of a proposed fact `(:space :view/style {...})` in the second.

39 lines are marked PROPOSED and 59 DOES NOT FIT.

### Does not fit, new with profile

1. **A ranked pick.** The type is an ordered `case:` list and the field
   reads "the first listed case any rule derives". 3 fields:
   `space/presence`, `space/sync` (YAML 8553), `account/status` (4797).
2. **A receipt written on the command's own entity.** A script mints
   `urn:uuid:` or `ask:`, posts the command there, then subscribes to
   `…/status` on that id. 7 places.
3. **An element script posts a command by its field attributes,** naming
   only the fields that have a value. 7 places.
4. **An attribute name built from a string in script,** such as
   `` `xyz.tonk.${outcome}/status` ``. 4 places.
5. **State that is HTTP, not facts:** agents, connections, space links,
   OAuth approval. About 12 endpoints in 3 elements.
6. **One attribute in two layers.** 3 cases: `tonk/load` with
   `site/path`; `xyz.tonk.replica/subject`; `xyz.tonk.roster/name`.
7. **Branching on whether a relation is defined on a branch.** The space
   chrome uses the `no-model` slot to mean "this space is not replicated
   here" (4398 to 4520).
8. **A route capture's name picks the attribute it writes.** `{*url}`
   writes `xyz.tonk.site/url`. 5 routes.
9. **A restated concept that disagrees.** `db/session` has 1 field here
   and 3 in core under the same pin. Profile restates 13 of core's
   concepts; the other 12 are identical.
10. **Facts carried across branches as JSON text in a command field**
    (`intent/suggest`'s `memory`). 1.

More of kinds already listed: `with="{x}@{y}"` 10 (the space chrome alone
has 6); display-state slots in 4 views; palette metadata or
field-concluding rules, 8; a relation named by data, 1 (the site view).

### Proposed, new with profile

`(option PREMISE)`, 17; `{:assert … :prevent-default true}` on an event,
10; `(or ?x fallback)` in markup for the `empty` slot, 2; `(first ?x)`, a
pick in the type's listed order, for the ranked pick; `:in :device`, a
third fixed layer, 1; `(str ?entity)` as a premise term joining DIDs
stored as text to entities, 1; `case:` enum members, 3 types; facts about
a relation name, 1; `entity/from` for a derived approval entity that
script and Rust must agree on, 1.

### Picks and layers

- **Picks.** The only pick is `pick: :all` on `intent/action`, written as
  a `:many` claim. No attribute is read with two picks. The ranked pick
  above is the one real need.
- **A layer chosen at run time.** Two candidates, both left as comments:
  a per-tab status, `(?command :resend-activation/status (in ?tab ?status))`,
  and the palette transacting into a branch chosen at run time.
- **Fixed layers.** Session: 22 claims. Device-local, never replicated:
  1. Two more named only in prose.

### Views

Ported in full, 31. Only named, 3: `inspector/route` ui, `seed/route`
ui and `not-found` ui, each a repeat of a ported view. `hub` and
`space/chrome` are ported in outline with static markup elided by YAML
range.

### Questions profile adds

1. Profile restates 13 core concepts because a sealed guest resolves a
   definition by querying its own branch, and one copy already
   disagrees. Does a claim belong to a branch, or can a library on one
   branch name claims made in another?
2. Is the ranked pick a pick at the read, by the type's listed order?
3. May one attribute live in two layers, and is "device-local, never
   replicates" a layer?
4. Receipts and script-posted commands (14 places) argue for a command
   having an entity and an attribute per field.
5. The space chrome branches on "this relation is not defined on that
   branch": a cross-branch read, or facts the product states?
6. The source says a view named by URI resolves against the older
   concept stored on the branch and one named by anchor against the
   library being loaded (4 uses). Is that a versioning rule the notation
   needs?
7. Possible bug in the source: buttons carry
   `data-account="tonk:add-passkey"` and
   `data-account="tonk:add-recovery-phrase"` (YAML 2367, 2434), so those
   commands are asserted with the command's own pin as their account.
