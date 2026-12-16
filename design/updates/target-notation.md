# Target notation specification, migration map, and realignment size

This document states the target Dialog notation as decided through 2026-12-16, maps every form from what Milestone 1 ships to the target, measures the realignment size directly from the code, and batches the remaining open questions for the maintainer.

**Sources and baselines inspected:**
- Rules: `.claude/rules/` (especially `design-principles.md`, `no-prolly-tree.md`).
- Design record: `origin/design/updates` at `8a99a68bc` (`design/updates/journal.md`, `forms.md`, `direction.md`, `claims.md`, `questions.md`, `migration.md`, `read-and-write.md`, `glossary.md`).
- Requirements and handoffs: `origin/docs/notation-requirements` at `24b1906fe` (`design/notation-requirements.md`, `design/notation-handoff/track-legacy-spellings.md`, `design/notation-handoff/2026-12-14-cloud/legacy-number-ruling.md`, `design/notation-handoff/2026-12-16-cloud/README.md`).
- Code: `origin/feat/layered-todo-m1` at `b52750a9a` (PR #1025), and the three open slices landing into it: PR #1061 (`wip/m1-port-a-cloud`), PR #1062 (`wip/m1-legacy-fixes-3`), and PR #1063 (`wip/m1-safe-nesting`).

> [!NOTE]
> `journal.md`'s top Status table (lines 3–6), `direction.md`, and `migration.md` still summarize the 2026-12-14 "direction" (`!` is no rule; claims carry `:in :channel`). Later maintainer rulings on 2026-12-14, 2026-12-15, and 2026-12-16 at the end of `journal.md` (lines 700–1021) supersede those summaries. Where records disagree, both are quoted below and marked **OPEN**.

**Status labels used in Part 1:**
- **DECIDED** — backed by the maintainer's verbatim words (date and pointer given).
- **OPEN** — undecided, or two records disagree.
- **READING (to confirm)** — inference from the maintainer's decisions or code; not yet confirmed by the maintainer.

---

## Part 1: Target notation

The guiding shape (**DECIDED**, 2026-12-16, `journal.md:919–921`):
> "As of spelling general direction is that we everything becomes expressed as relation claims are relation from entity to value, concepts are relations from entity to derived records and formulas are relations from inputs to outputs"

And the two non-negotiable principles (`.claude/rules/design-principles.md`, R1 & R2):
1. **What is accepted runs**: any input the system cannot carry is refused at check, compile, or commit with a specific error, never accepted there and failed at select, subscribe, or sync.
2. **Data never breaks a working system**: synced or older data a replica cannot use is set aside and reported where a query can see it; unrelated reads and commits keep working.

### 1. Claims

```clj
(claim (:todo/title text) :app.todo/title)
(claim (:todo/item* entity) :app.todo/item)
(claim (:todo/toggle {:item entity}) :app.todo/toggle)
(claim (:todo/status [:open :done]) :app.todo/status)
(claim (:list/items* {text entity}) :app.list.items) ; collection domain (R23)
```

- **No `command` form; claims declare every stored or channel relation** — **DECIDED** (2026-12-15, `journal.md:886–888`): *"Yeah we use claims, just assert them on a channel and most often on :channel via ! suffix."*
- **Claims carry no `:in` (no layer in declaration)** — **DECIDED** (2026-12-15, `journal.md:870–873`): *"Concepts are defined as `(concept (?todo :todo/model { :title ?title :status ?status }) ...)` so we don't have where :todo/model goes and claims no longer carry `:in` hence it all aligns no ?"* Where a fact lives is stated at the write (`:in`, `!`, or `:memory` default), never on the claim.
- **Claim head has no `entity` placeholder** — **READING (to confirm)** (coordinator call B2, `track-legacy-spellings.md:35`): `(claim (:todo/title text) :app.todo/title)`, not `(claim (entity :todo/title text) ...)`.
- **Attribute identifier required or inferred on a claim?** — **OPEN** (`journal.md:637–640`, `questions.md` Q27). Today `phase/claim.rs:505` requires an explicit `:domain/name` (or `{:the :domain/name}`). On 2026-12-14 the maintainer questioned what `:app.todo/toggle` buys for a local one-off trigger while noting it is worth having for external processes.
- **Are claims stored and synced on the branch?** — **OPEN** (open decision 11 in `notation-requirements.md:595`). However, the maintainer's 2026-12-14 decision on resolving attributes from the database (`journal.md:841–843`: *"Document may not have own declaration so resolution from db and surfacing choice if there are multiple is required"*) and dormancy on revoked triggers (Q9) both require claim/attribute declarations to be stored on the branch.

### 2. Concepts

```clj
(concept (?todo :todo/status {:done ?done})
  (?todo :todo/completed {:done ?done}))

(concept (?todo :todo/visible-title {:rank (max ?rank) :layer ?layer :title ?title})
  (?layer :layer/visibility {:visible true})
  (?layer :layer/rank {:at ?rank})
  (?todo :todo/title ?title :in ?layer))

(concept (?job :job/pending {})
  (?job :job/requested ?kind)
  (unless (?job :job/done _)))
```

- **One definition form for derived relations (`query` is gone)** — **DECIDED** (2026-12-13, R8, `notation-requirements.md:150–155`): *"So maybe just drop query and we simply allow aggregators we have in concepts."*
- **Parameterized reads by filling fields** — **DECIDED** (2026-12-13, R12, `notation-requirements.md:194–199`): `(select (?todo :todo/item {:status :todo :title ?t}))`.
- **No claim required for a concept (inferred from its body)** — **DECIDED** (2026-12-14, `journal.md:785–786`): *"I'm ok with not requiring it and inferring it instead."*
- **No layer on a concept** — **DECIDED** (2026-12-14, `journal.md:646–647`; 2026-12-15, `journal.md:870–873`): deductions live in no layer.
- **No write side on concepts** — **DECIDED** (2026-12-13, `journal.md:218`): *"I did not mean to imply that every concept has write either."* Writing to a concept is refused at the check.
- **Unstarred concept = cardinality one; starred = many** — **DECIDED** (2026-12-13, R14, `notation-requirements.md:243–249`; 2026-12-14, `journal.md:829–830`).

### 3. `!` and `:in` (layers and channels)

```clj
; Unmarked read: all layers (see Open Question OQ2 on whether :channel is excluded)
(?todo :todo/title ?title)

; Unmarked write: defaults to :memory
(assert (?todo :todo/title "Milk"))

; ! shorthand: reads from or asserts into :channel; :in is refused on a ! fact
(assert (:todo/toggle! {:item ?todo}))
(_ :todo/toggle! {:item ?todo})

; Explicit :in: any layer or named channel (position of :in on assert is OPEN, see OQ1)
(assert (?todo :todo/status :done :in :session))       ; M1 fact-internal spelling
(assert (?todo :todo/status :done) :in :session)       ; 2026-12-15 maintainer example
(assert (:mail/send {:to ?u} :in channel:outbox))      ; named channel, no !
```

- **`!` is shorthand for `:channel`, on both reads and writes, and refuses `:in`** — **DECIDED** (2026-12-14, `journal.md:755–760`; 2026-12-15, `journal.md:854–868`):
  > "I think maybe ! implying just assertion to :channel and on read from channel and removing ability to specify :in gets all the benefits without any of the tradeoffs so it could just be a shot form for querying and asserting into channel as opposed to memory"
  > "what we should not allow is `(assert (:todo/toggle! {:todo ?todo}) :in channel:outbox)` because `(assert (:todo/toggle! {:todo ?todo}))` is shortcut for `(assert (:todo/toggle {:todo ?todo}) :in :channel)`"
- **Unmarked read covers all layers; unmarked write defaults to `:memory`** — **DECIDED** (2026-12-15, `journal.md:854–858`, revising 2026-12-14 `journal.md:767–772`):
  > "we actually may have to do that unmarked read should read from all layers and unmarked write maybe writes into :memory by default That said ! marked reads should imply reading from :channel and note accept :in"
- **Conflict / OPEN (OQ2): does an unmarked read ("all layers") exclude `:channel`?** On 2026-12-14 (`journal.md:772`) an unmarked read excluded `:channel` because it defaulted to `:memory`. When revised on 2026-12-15 to "all layers", excluding `:channel` was not re-stated explicitly. **READING (to confirm):** unmarked read covers all *retained* layers (`memory:`, `session:`, named memory/session) and excludes `:channel`; `:channel` is read only via `!` or `:in :channel`.
- **Conflict / OPEN (OQ1): `:in` inside the fact vs after the fact on `assert`/`retract`.** M1 writes `:in` *inside* the fact (`(assert (?todo :todo/title ?t :in ?layer) ...)`). The 2026-12-15 examples write `:in` *after* the fact (`(assert (?todo :todo/status :done) :in :session)`), which collides with R40 (keywords after a form's head are relations on the form's own entity). See Conflicts §12 and OQ1.
- **Layer existence and rules layers (R25–R27)** — **DECIDED** (2026-12-13, `notation-requirements.md:367–400`): reading unknown `session:<name>` or `channel:<name>` reads empty; writing creates it and writes its layer record; `active:` does not exist; `memory:<name>` requires declaration; rules run from `session:` / `session:<name>` and memory layers only.
- **Named channels (`channel:<name>`)** — **DECIDED** (2026-12-15, `journal.md:863–866`): addressed with `:in channel:<name>` without `!`. Note: `journal.md:752–753` ("A handler posts only `!`; rules do every write and all routing") is **READING (to confirm)** (maintainer said *"Seems like a bad idea, but maybe not"*, `journal.md:740–742`).

### 4. Reads and writes (`assert`, `retract`, `assert*`, `retract*`, `effect`, `select`)

```clj
; Top-level one-shot write (no bare facts at top level, R7)
(assert (memory: :layer/label "Base" :layer/position "N"))
(retract (cfg:sidebar :sidebar/dragging _))            ; retraction by pattern (OPEN, migration step 5)

; Effect macro over induce (2026-12-14 direction, combined with 2026-12-15 ! shorthand)
(effect (?todo :todo/toggle! {}) :name :app.todo/flip-status
  (?todo :todo/status ?s)
  (?s boolean/not ?next)
  (assert (?todo :todo/status ?next)))

; Querying
(select (?todo :todo/title ?title))
```

- **No bare facts at top level** — **DECIDED** (2026-12-13, R7, `notation-requirements.md:140–144`): *"We don't support that form. To just assert it needs `(assert (todo:1 :todo…`."*
- **Omitted subject derives entity from relation + payload** — **DECIDED** (2026-12-13, `journal.md:236–237`; 2026-12-14, `journal.md:777–783`): *"I like idea of omitted entity implying derive from relation name + value as shortcut"*, and *"I would start with attribute identifier + payload and consider adding revision in the future if it proves problematic."*
- **Subjectless premise `(:todo/toggle! {:item ?t})` vs explicit `(_ :todo/toggle! {:item ?t})`** — **DECIDED (compromise allowed)** (2026-12-15, `journal.md:880–884`): *"Yes that was decided because I thought writing `(_ :todo/toggle {:todo ?todo})` is not much longer but less ambigius. I'm ok with compromising this though."*
- **Decomposition: causes stand alone, several effects on one relation act as a union** — **DECIDED** (2026-12-13, `journal.md:43–46`, `344–349`).
- **`effect` as a prelude macro over `induce`, with `(assert FACT)` and `(retract FACT)` in its body, one trigger relation in its head (for now), `:name` after head** — **DECIDED (as direction; details OPEN)** (2026-12-14, `journal.md:444–450`, `504–515`, `542–555`):
  - Macro over `induce`: *"Yeah I think effect as a macro seems visible now and arguably a better choice"* (viable).
  - Body writes: *"Maybe effect can then go back to having `(assert (…))` and `(retract (…))`."*
  - Head required (for now): *"I think for now lets say it does because that is how we can revoke them."*
  - Finding & revoking: *"we would want to find it by head signature and than narrow down by name metadata."*
  - `:name` is a built-in relation on the effect entity (R40).
  - **OPEN inside `effect`**: whether premised top-level `assert`/`retract` stays beside `effect` (Q1); what fact stores the head signature (`effect/on` vs pattern, Q26); whether a name holds a set of effects ("adds", Q8, **READING to confirm**); whether revoking a trigger makes effects dormant (Q9); exact spelling of revoking an effect by query (Q7); whether `void` is permanently withdrawn (Q12, **READING to confirm**).
- **Retraction by pattern `(retract (s :a _))`** — **READING (to confirm)** (`migration.md:51–55`). Not built in M1; replaces 9 drag-cleanup rules with 5 in `layered-todo.clj`.
- **Termination of chained effects / self-writes** — **DECIDED** (2026-12-13, Q14, `journal.md:230–231`): *"We already have limit on induction to oscillating cases or runaway loops"* (`MAX_ROUNDS = 16`). See Conflicts §12 for tension with `design-principles.md`.

### 5. `unless` (and `!=`)

```clj
(concept (?layer :layer/visibility {:visible ?visible})
  (?layer :layer/rank _)
  (unless (?layer :layer/hidden true))
  (?visible = true))

(?layer != ?editing) ; expands to (unless (?layer = ?editing))
```

- **Single-premise `unless` and `!=` as `:unless`** — **DECIDED** (in M1 `phase/prelude.clj:299–326`).
- **Division under `unless` with a bound divisor** — **DECIDED for M1** (2026-12-16, `legacy-number-ruling.md:129–133`): refused as `Unsupported` in M1.
- **Multi-premise `unless` (and expressions under `unless`)** — **READING (to confirm)** (`journal.md:939–944`, `forms.md:35–38`): exact expansion is a helper rule laid for that read whose head carries outer bound variables and whose body is the negated premises, with `unless` negating the helper's one premise. After M1 (macros as data). Note: the maintainer's suggestion *"whenever pipelined expression are only captured to pass those could be lifted into premises"* (`2026-12-16-README.md:200–203`) is only sound for total single-valued formulas, not partial ones like division by zero.

### 6. Formulas and number typing

```clj
({:of ?x :with ?y} math/sum ?z)
({:of ?x :by ?d} math/quotient ?q)
({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
({:title ?title :at ?at} entity/from ?todo)
({:text ?s} syntax/read {:at ?n :tree ?t})
(?done boolean/not ?undone)
```

- **Formulas are relations from inputs to outputs; one spelling per formula** — **DECIDED** (2026-12-13 R13 `notation-requirements.md:216–219`; 2026-12-16 `journal.md:919–921`, `967–969`):
  > "Yeah I'll drop all the cute spelling that were added as second path that was never min intention and in fact is a violation of my expectations"
  Operator spellings (`(+ ?x ?y)`, `(?r = (+ ?x : 1))`, `(+ ?a : ?b is: ?c)`) and labelled prefix formulas (`(text/concat ... is: ?x)`, `(dialog/position ... is: ?at)`, `(id ?t ...)`, `(syntax/read text: ?s ...)`) are removed. Any shorthand like `((+ ?x ?y) = ?z)` is at most a prelude macro after M1, never a second check path (`journal.md:933–935`).
- **Formula input shape: named record `{:of ?x :with ?y}` vs positional tuple `[?x ?y]`** — **OPEN** (`journal.md:921–928`, `forms.md:17–19`, `2026-12-16-README.md:196–198`). R13 and M1 use named records; on 2026-12-16 the maintainer recalled `([?x ?y] + ?z)` and said *"I don't know what the spelling is I suppose"* and *"I'm not even sure we need + in first place given math/sum."* See OQ3.
- **Number typing follows Roc + lossy-conversion principle + lossless widening (R41)** — **DECIDED** (2026-12-16, `journal.md:979–1021`, `notation-requirements.md:202–214`):
  1. A number's type comes from its use; agreeing uses are accepted.
  2. Uses that contradict are refused at the check, naming both types and the conversion to use.
  3. **Lossless widening needs no conversion** (amending rule 2, 2026-12-16, `journal.md:1016–1021`: *"Allow lossless widening"*): a narrower type flows into a wider one that holds every value of it (`natural8` → `natural`, `float32` → `float`); Milestone 1 keeps the stricter refusal and Milestone 1.2 builds widening.
  4. A literal takes the type its use needs: a whole literal fits any number type, a fractional one only a float type (nearest value for float types, `legacy-number-ruling.md:99–105`); out-of-range literals are refused at the check.
  5. Conversion is always explicit by formula (`math/floor`, `math/round`, `math/truncate` today; remaining conversions in #1064; inferred output type for `math/round`/`math/truncate` in #1060).
  6. Nothing fails at run time: overflow and division by zero give no row, documented.
  7. `/` (`math/quotient`): in M1 takes any number type and gives a float (`journal.md:996–998`); in Milestone 1.2 refuses `natural` and `integer` operands (whose values past $2^{53}$ do not fit `float` losslessly) until explicitly converted (`journal.md:1004–1010`).
- **OPEN inside R41 (OQ4):** Does "Allow lossless widening" include cross-kind lossless widening (`natural8`/`16`/`32`, `integer8`/`16`/`32` into `float`; `natural8`/`16`, `integer8`/`16` into `float32`) in all formulas, or only same-kind widening plus `/`?

### 7. Constraints

```clj
(?a = ?b)
(?a != ?b)
(?a < ?b)
(?a <= ?b)
(?a > ?b)
(?a >= ?b)
```

- **Constraints are not formulas; infix relation spelling stays** — **DECIDED** (2026-12-16, `journal.md:975–977`):
  > "constraints like = <= >= aren't the same for me, those are constraints not formulas"
- **Prefix/labelled comparisons `(== ?a is: ?b)`, `(= ?a ?b)`, `(< ?a : ?b)` removed** — **DECIDED** (coordinator call B6, `track-legacy-spellings.md:24,37`, reinforced by 2026-12-16 one-spelling ruling).

### 8. `deduce`, `induce`, resolvers, and rules about syntax

```clj
; Short forms
(deduce (?t :todo/flag true) (?t :todo/done true))
(deduce* [(?a :x/p ?v) (?b :x/q ?v)] ...)

; Core forms
(deduce {:when #{...} :unless #{...} :assert #{...} :name :app/my-rule})
(induce {:when #{...} :unless #{...} :assert #{...} :retract #{...} :name :app/my-effect})

; Hand-written primitive facts (resolvers)
(_ claim/one  {:the :app.todo/title :of ?t :is ?v :in ?l})
(_ claim/many {:the :app.todo/tag   :of ?t :is ?v :in ?l})
(_ claim/max  {:the :app.rank/at    :of ?t :is ?v})
(_ claim/min  {:the :app.rank/at    :of ?t :is ?v})

; Rules about syntax (macros as data, concluding multiple (syntax T) instead of (all ...))
(deduce {:when   #{(expand (my/form ?x)) (:keyword ?x)}
         :assert #{(syntax (claim ...)) (syntax (deduce {...}))}
         :name   :my/form})
```

- **Core forms `deduce` and `induce` stay** — **DECIDED** (R7, `notation-requirements.md:138–140`).
- **Hand-written primitive facts (`claim/one`, `claim/many`, `claim/max`, `claim/min`) are allowed as resolvers** — **DECIDED** (2026-12-13, R7, `notation-requirements.md:140–145`): *"I think of them as resolvers and yes we should allow them."*
- **`(all ...)` is removed; multi-form macros conclude multiple `(syntax T)` members in written order** — **DECIDED** (2026-12-13, R10, `notation-requirements.md:174–180`; already built in PR #1061).
- **Rules about syntax (macros) are stored and synced as data (R33–R36), starting after Milestone 1** — **DECIDED** (2026-12-13/14, `notation-requirements.md:465–525`, `801–806`): *"They should have being so please update spec and requirements because I'm tired of saying this"*, and *"Yeah lets get M1 done first or it never gets done."*
- **Un-namespaced macro words reserved for core?** — **OPEN** (R40, `notation-requirements.md:226–235` vs R8 `notation-requirements.md:150–155`). See Conflicts §12 and OQ6.
- **Deterministic macro application order & macro resolution API** — **OPEN** (`notation-requirements.md:856–859`).

### 9. Views

```clj
(view/html (?p :todo/page [:main ?list ?sidebar])
  (?p :todo/list {:html ?list})
  (?p :todo/sidebar {:html ?sidebar}))

; Spreads and inline handlers
[:ul {:class "todo-list"}
  ... {?at [:li {:onclick (:todo/remove! {:item ?todo})} ?title]}]
[:ul ... #{[:li ?tag]}]
```

- **A view is a macro expanding to an unstarred concept; starred views are refused** — **DECIDED** (2026-12-13, R15, `notation-requirements.md:259–264`).
- **Check-time markup and handler validation** — **DECIDED** (2026-12-13, R16, `notation-requirements.md:268–273`).
- **Spelled `view/html`; head holds markup directly (macro adds `:html` key)** — **DECIDED** (2026-12-13/14, R17, `notation-requirements.md:278–288`). Note: `src/phase/view.rs:112` on M1 already accepts both direct markup and the bound variable form `(?p :todo/page ?html)` + `(?html = [...])`.
- **Two displays of one thing use two relation names (`:todo.html/card`, `:todo.tui/card`)** — **READING (to confirm)** (R18, `notation-requirements.md:290–300`).
- **Unmounted displays are never computed; views are not special against subscriptions; incremental updates; one rendering path; no nesting depth limit; no React-style `key`/`by`** — **DECIDED** (R19, R21, R24, R29–R32).
- **Handlers are inline data in HTML spelling (`:onclick (:todo/add! {...})`)** — **DECIDED** (R20, `notation-requirements.md:311–319`). Note: once `command` is dropped and `!` is the channel shorthand, `:onclick (:todo/add! {...})` is unchanged in spelling and means asserting `:todo/add` into `:channel`.
- **`view/html` as a stored data macro (no display-specific Rust), proven by `view/svg`** — **DECIDED (after M1)** (R34–R36, `notation-requirements.md:494–525`, `808–838`).
- **Spread forms `[:ul ... {?at ROW}]` and `[:ul ... #{ROW}]`** — **READING (to confirm)** (open decision 13, `notation-requirements.md:599–600`).
- **Stylesheets as data (R37) and custom web components (R38)** — **DECIDED (deferred)** (`notation-requirements.md:529–542`).

### 10. Attributes and their types

```clj
; Scalar & sized numeric types: text, boolean, entity, bytes, any,
;   natural, natural8/16/32/64, integer, integer8/16/32/64, float, float32
; Records:     {:title text :done boolean}
; Listings:    [:open :done]
; Collections: {text entity}, {position entity}  (requires * on claim name, R22/R23)
```

- **Shared notion is the *attribute*; `:app.todo/toggle` is the attribute identifier, and the attribute includes its value type** — **DECIDED** (2026-12-14, `journal.md:678–693`, `841–845`):
  > "I think attribute is a more correct term, it's an attribute without stating channel / layer or entity it comes from or goes to"
  > "`app.todo/toggle` is attribute identifier not an attribute itself."
  > (On type becoming part of the attribute so two types are no conflict and `Unlike` goes away): *"I like that."*
- **Ambiguous resolution from DB refused at compile time, listing choices; compiled output inlines unambiguously** — **DECIDED** (2026-12-14, `journal.md:826–828`, `841–843`):
  > "if there is an ambiguity compiler rejects and list out options to choose from and compiled version inlines unambiguously so other forms added have no impact."
  > "Document may not have own declaration so resolution from db and surfacing choice if there are multiple is required."
- **Does an attribute imply cardinality?** — **OPEN** (2026-12-14, `journal.md:690–698`). Maintainer: *"Although I'm still not sure if attribute implies cardinality or not."* Coordinator recommended no (cardinality stays with `*` on the claim/concept).
- **Keywords on forms are relations on the form's own entity; un-namespaced are built-ins (R40)** — **DECIDED** (2026-12-14, `journal.md:508–515`, `notation-requirements.md:222–235`).
- **No application or rule write may name a `dialog.` relation (R39)** — **DECIDED** (2026-12-14, `notation-requirements.md:414–425`). Refused at check, install, and commit; peer data tolerated on read (R2).
- **Collections: positional list vs reorderable set (R22); domain-named collection claims with value-type filtering (R23)** — **DECIDED** (`notation-requirements.md:330–356`).

### 11. Election and the star (`*`)

```clj
; Unstarred = one value per subject (default elector across layers / definitions)
(?todo :todo/title ?t)

; Starred = many values per subject (set)
(cfg:sidebar :todo/item* ?todo)

; Electors (max/min) and aggregators (count/distinct) in heads and bodies (R9)
(concept (?l :list/size {:n (count ?t)}) (?l :list/item* ?t))
(concept (?l :list/top {:at (max ?at) :item ?t}) (?l :list/item* ?t) (?t :todo/position ?at))
(?t :todo/tag* (distinct ?tags))
```

- **Keep the `*` suffix for cardinality many; unstarred is cardinality one** — **DECIDED (leaning / kept)** (2026-12-14, `journal.md:829–830`): the star-less design *"leaves write ambiguous whereas `*` suffix handled it for us. So maybe what we have today is better ?"*
- **No implicit winner within a definition (R11)** — **DECIDED** (`notation-requirements.md:183–192`): undetermined head field on an unstarred relation is refused at check, naming remedies (`max`, `min`, `distinct`, `count`, or `*`).
- **Same-name definitions elect whole record, then narrow (R14)** — **DECIDED** (2026-12-13, `notation-requirements.md:243–255`).
- **Cross-layer election by last then tie-break (R28); explicit strategy via `:in (max ?layer)`** — **DECIDED** (`notation-requirements.md:402–412`; `:in (max ?layer)` is currently `Error::Unbuilt` in M1).
- **Electors (`max`/`min`) and aggregators (`count`/`distinct`) work in both heads and bodies (R9)** — **DECIDED** (2026-12-13, `notation-requirements.md:161–172`; body support lands in PR #1061/#1062).
- **Inspecting all candidates of an unstarred claim with a read-only `*`** — **OPEN** (open decision 5, `notation-requirements.md:581–583`; `journal.md:790–793, 831–833`).

---

### 12. Conflicts between decisions and with `design-principles.md`

1. **`:in` placement on `assert`/`retract` conflicts with R40.**
   - By R40 (2026-12-14), a keyword after a form's head is a relation on the form's own entity: `(effect HEAD :name :app/flip ...)`.
   - On 2026-12-15 (`journal.md:863–868`), the maintainer wrote `(assert (?todo :todo/status :done) :in :session)`.
   - Concrete conflict: in `(assert (?todo :todo/status :done) :in :session (?todo :todo/toggle! {}))`, does `:in :session` say *where the rule is stored* (R40) or *where `:todo/status` is written*? In M1 (`layered-todo.clj:237`), `:in` is inside the fact: `(assert (?todo :todo/title ?title :in ?layer) ...)`. Keeping `:in` inside the fact resolves the conflict cleanly.

2. **Type as part of attribute identity vs `dialog-corpus` storage, R23, and R2.**
   - On 2026-12-14 (`journal.md:843–845`), the maintainer approved making the type part of the attribute and removing `QuarantineReason::Unlike`.
   - Concrete conflict with `design-principles.md` (R2): in `dialog-corpus`, stored facts are keyed by `domain/name` alone (untyped). If `QuarantineReason::Unlike` is removed *without* making the type part of the stored attribute key in `dialog-corpus` / `dialog-query`, a peer's rule concluding `app.todo/x` as `text` will silently collide with a local rule concluding `app.todo/x` as `integer` in the same index — breaking R2. Conversely, changing the stored attribute key in `dialog-corpus` is a **v0.5.0 breaking stored-format change** (R3) and conflicts with R23's domain-sharing model where *"value types filter out things that misalign."*

3. **Runaway effect cycles caught by `MAX_ROUNDS` (Q14) conflicts with `design-principles.md` (R1).**
   - Concrete example:
     ```clj
     (claim (:c/ping integer) :app.c/ping)
     (effect (?e :c/ping! ?n) ({:of ?n :with 1} math/sum ?m) (assert (?e :c/ping! ?m)))
     ```
   - This document installs cleanly at check and commit time (when no `:c/ping!` is present). Later, when a user sends `(e:1 :c/ping! 0)`, the commit fails at round 16 with `InductionDivergence`. That violates R1 (*"Whatever a check accepts must work afterwards... It is never accepted there and failed later"*). `MAX_ROUNDS` satisfies R2 for *peer* rules, not R1 for local rules. (Acknowledged in `questions.md` Q14; still a live principle tension.)

4. **R40's second half (un-namespaced macro words reserved for core) conflicts with R8 (`query` free for a document macro).**
   - R8 (`notation-requirements.md:150–158`) and `tests/query_word.rs` (`a_document_may_define_a_macro_named_query`) explicitly allow a document to define an un-namespaced macro named `query`.
   - R40 (`notation-requirements.md:226–235`) suggests reserving un-namespaced macro words for core/built-ins. Both cannot hold simultaneously.

5. **Unmarked read = "all layers" (2026-12-15) vs `!` = `:channel` isolation.**
   - If an unmarked read `(?t :todo/title ?v)` reads `:channel` in addition to `:memory` and `:session`, then an instant `(?t :todo/title! "draft")` sent on `:channel` will be read by every unmarked reader and elected against stored titles in that round, defeating the isolation between retained state and channel events.

6. **R41 lossless widening vs overflow on sized types (`natural8`, `integer8`) under R1.**
   - In `dialog-corpus`, all numbers share one stored number band (`ordvalue.rs`). Under R41 rule 5, overflow gives no row (never crashes). If `({:of ?a :with ?b} math/sum ?c)` on `natural8` computes `200 + 100 = 300` without clamping/filtering at the `natural8` bound, it would either store an out-of-range value or fail at commit — violating R1. Every arithmetic formula over a sized type must enforce the target type's range at evaluation time so overflow yields no row.

---

## Part 2: Migration map (Milestone 1 → Target)

| Form / Feature | Milestone 1 (`feat/layered-todo-m1` + #1061–#1063) | Target notation | Rule of change | Stored data / Rule identity impact |
|---|---|---|---|---|
| **Command declaration** | `(command (:todo/add! {:title text}) :app.todo/add)` (macro → `claim` with `:in :channel`) | `(claim (:todo/add {:title text}) :app.todo/add)` | Drop `command` from prelude and `phase/claim.rs`; declare as `claim` with no `:in` and no `!` on declared name. | **Stored data:** none (commands are never stored). **Rule identities:** unchanged if `:app.todo/add` attribute name is kept. |
| **Claim with `:in`** | `(claim (:layer/hidden boolean :in :session) :app.layer/hidden)` | `(claim (:layer/hidden boolean) :app.layer/hidden)` | Remove `:in` from claim head and map; move `:in :session` onto writes (and onto reads that want `:session` alone). | **Stored data:** none (claims are not stored today; facts stay in `session:`). **Rule identities:** **CHANGES** for rules whose unmarked reads previously inherited `claim.layer` (`:session`) and now read `Blank` (all retained layers). |
| **Channel send / read (`!`)** | `(:todo/add! {:title ?t})` / `(_ :todo/add! {:title ?t})` (`!` is a literal character of the command's name; channel comes from claim) | `(:todo/add! {:title ?t})` / `(_ :todo/add! {:title ?t})` (`!` is shorthand for `:in :channel` on claim `:todo/add`; `:in` refused with `!`) | Resolve strips trailing `!`, looks up `:todo/add`, sets layer to `:channel`, refuses `:in` on that fact. | **Stored data:** none (channel facts are transient). **Rule identities:** unchanged for rules already reading/writing `:channel` under the same attribute. |
| **Named channel send** | `(command (:mail/send {…} :in channel:outbox) :app/send)` then `(:mail/send {…})` | `(claim (:mail/send {…}) :app/send)` then `(assert (:mail/send {…} :in channel:outbox))` | Drop `:in` from declaration; put `:in channel:outbox` on the write (no `!`). | **Stored data:** none. **Rule identities:** unchanged. |
| **Unmarked read / write** | Unmarked write → `claim.layer` or `:memory`; unmarked read → `claim.layer` or `Blank` (all layers) | Unmarked write → `:memory`; unmarked read → all retained layers (open: confirm `:channel` excluded) | Remove `claim.layer` branch in `phase/resolve.rs:744`. | **Stored data:** none. **Rule identities:** **CHANGES** only where `claim.layer` was previously set. |
| **Premised write / Effect** | `(assert HEAD premise…)` / `(retract HEAD premise…)` / `assert*` / `retract*` | `(effect HEAD :name :app/x premise… (assert …) (retract …))` (macro over `induce`; Q1 open on retiring premised `assert`) | Add `effect` macro to `phase/prelude.clj`; store `:name` and trigger fact (`effect/on`, Q26) beside rule; add retraction by pattern `(retract (s :a _))` and dormancy (Q9). | **Stored data:** **ADDITIVE BREAKING** (new `dialog.rule/name`, trigger fact, and stored claims/declarations for dormancy; compatible with v0.5.0 per R3). **Rule identities:** unchanged if metadata sits outside rule hash (`migration.md:94`); **CHANGES** if `assert`/`retract` rules are combined into one multi-head `effect`. |
| **Effect revocation** | `(retract rule:<hash>)` | Query by head signature + `:name`, retract matched effect (spelling open, Q7/Q26) | Retraction by pattern over stored rule metadata. | **Stored data:** none beyond stored metadata above. **Rule identities:** unchanged. |
| **Formulas (one spelling)** | Both relation form `({:of ?x :with 1} math/sum ?s)` AND operator/labelled forms `(+ ?x ?y)`, `(?r = (+ ?x : 1))`, `(dialog/position … is: ?at)`, `(id ?t …)` | Relation form only: `({:of ?x :with 1} math/sum ?s)` (open: record vs tuple, OQ3). Sugar only via prelude macros after M1. | Delete operator/labelled formula paths in `phase/view.rs`, `compile.rs`, `expand.rs`, `syntax.rs` (M1.2 criteria 4a–4c). | **Stored data:** none. **Rule identities:** **CHANGES** for rules rewritten from infix/operator forms (already moved in PR #1062 for arithmetic/`!=`). |
| **Number typing (R41)** | M1 (#1062): single declared type per formula; `/` takes any number → float; no conversions beyond `math/floor`/`round`/`truncate` | Roc + lossless widening (`natural8`→`natural`, `float32`→`float`); `/` refuses `natural`/`integer`; explicit conversions (#1064) | Update `number_holds` / `arithmetic` / `formula_result` in `phase/claim.rs`, `phase/view.rs`, `compile.rs`; add conversion formulas (#1064). | **Stored data:** none (single number band in `dialog-corpus`). **Rule identities:** **CHANGES** for rules whose operand/result numeric coercion changes. |
| **Constraints** | Infix `(?a = ?b)`, `(?a < ?b)`, `(?a != ?b)` plus legacy prefix `(== ?a is: ?b)`, `(< ?a : ?b)` | Infix only: `=`, `!=`, `<`, `<=`, `>`, `>=` | Drop prefix/labelled constraint spellings with legacy removal (M1.2). | **Stored data:** none. **Rule identities:** unchanged for infix rules. |
| **`unless`** | Single premise `(unless P)`; division under `unless` refused (`Unsupported`) | Same in M1.2; multi-premise `unless` via helper-rule macro after M1 | No change in M1.2; helper-rule expansion in Macros as data. | **Stored data:** none. **Rule identities:** new helper rule identity for multi-premise `unless` (post-M1). |
| **Views (`view/html`)** | Rust built-in macro (`phase/view.rs`); accepts direct markup head `(?p :todo/page [:main …])` or bound var `(?p :todo/page ?h)` + `(?h = […])` | Direct markup head (R17); `view/html` defined as stored data macro (R35, post-M1) | Port fixtures/tests to direct markup head; replace Rust `phase/view.rs` with stored macros after M1. | **Stored data:** **ADDITIVE** (stored syntax rules after M1). **Rule identities:** unchanged if expanded `concept` matches. |
| **Attribute = identifier + type; DB resolution** | `Relations::fitting` resolves by value fit in analyzer memory; `QuarantineReason::Unlike` quarantines conflicting rule types | Claims stored on DB; compiler resolves from DB, refuses ambiguity listing choices, inlines unambiguously; type is part of attribute; `Unlike` removed | Store claims on branch; replace `Relations::fitting`; remove `QuarantineReason::Unlike` (`dialog-query`, `dialog-repository`); encode type in attribute identity. | **Stored data:** **BREAKING** (stored-format change if `dialog-corpus` attribute keys include type — breaks v0.5.0 compatibility; see Conflicts §12 #2 and OQ5). **Rule identities:** **BREAKING** (every rule referencing typed attributes changes identity). |
| **Reserved `dialog.` namespace (R39)** | M1: `dialog.branch/*` refused; PR #1061 refuses `dialog.rule/*` in `dialog_owned` | All `dialog.*` writes refused at check, install, and commit; rule storage written as machinery | Complete R39 across `dialog-corpus`, `dialog-repository`, `dialog-notation` (M1.2 criterion 15). | **Stored data:** none (read/upgrade path still tolerates v0.5.0 `dialog.rule/*` per R2). **Rule identities:** unchanged. |
| **Legacy pipeline (L1–L19)** | `src/prelude.clj` (63L), `src/expand.rs` (6,131L), `src/declare.rs` (326L), `src/definition.rs` (704L), `:fact` & `:rule` in `phase/prelude.clj`, `FORMER_WORDS` | Removed completely; unknown forms fail uniformly (R5, R8, R10) | Delete legacy pipeline and port remaining legacy tests (M1.2 criteria 4a–4c). | **Stored data:** none. **Rule identities:** unchanged for agreed-spelling rules. |

---

## Part 3: Measured size estimate

Every count below was measured directly on `origin/feat/layered-todo-m1` (`b52750a9a`), with deltas noted for PR #1061 (`wip/m1-port-a-cloud`), PR #1062 (`wip/m1-legacy-fixes-3`), and PR #1063 (`wip/m1-safe-nesting`). Any command can be rerun from any branch in the repo.

**How PRs #1061, #1062, and #1063 change the baseline:**
- **PR #1061 (Port A + Port B)** removes `marks_command` (4→0 hits in `src/`), removes `(all …)` from `phase/prelude.clj`, ports `todo.clj`, `table.clj`, `notebook.clj`, `core.clj`, `done.clj` off legacy `(rule …)` (reducing `(rule ` in `tests/` from 293→96 hits and in `fixtures/` from 54→4), adds `dialog_owned` checks (0→4 hits in `src/`), and *increases* `(command ` in `tests/` from 92→146 (fixtures 37→46) and `:domain/name!` from 240→448 because legacy fixtures were ported to M1's `command` spelling.
- **PR #1062 (Legacy/numbers)** adds single-type number checking in `phase/claim.rs`, `phase/view.rs` (+1,151L), `phase/resolve.rs` (+814L), `compile.rs` (+583L), and adds 29 more operator-arithmetic test hits (13→42 in `tests/`) for number-typing probes.
- **PR #1063 (Keyed read)** touches `dialog-query/src/` and adds 6 test files in `dialog-notation/tests/`; it does not touch `dialog-notation/src/`.

### Item-by-item measurements

#### C1. Drop `command`, remove `:in` from `claim`, add `!` channel shorthand, unmarked read/write defaults
- **Files touched (`src/`):** `phase/prelude.clj` (remove `:command` rules), `phase/claim.rs` (drop `Claim::layer`, `Claim::command`, `Claim::marks_command`, `trim_end_matches('!')` handling), `phase/resolve.rs` (strip trailing `!` → `:channel`, refuse `!` + `:in`, drop `claim.layer` fallback at line 744), `phase/handler.rs` (handler sends via `!`), `phase/view.rs` (handler payload check), `phase/compile.rs` (`commanded()` check from PR #1061), `phase/document.rs`. (~7 files, ~400–700 LoC net change.)
- **Measured uses:**
  - `git grep -n -F '(command ' origin/feat/layered-todo-m1 -- rust/dialog-notation/src` → **13 hits in 5 files** (PR #1061: 14 in 6; PR #1062: 14 in 6)
  - `git grep -n -F '(command ' origin/feat/layered-todo-m1 -- rust/dialog-notation/tests` → **92 hits in 27 files** (PR #1061: **146 hits in 34 files**; fixtures: 37 in 6 → **46 in 8**)
  - `git grep -n -E '\(claim .*:in ' origin/feat/layered-todo-m1 -- rust/dialog-notation/src` → **4 hits in 2 files** (PR #1061/#1062: 8 in 3)
  - `git grep -n -E '\(claim .*:in ' origin/feat/layered-todo-m1 -- rust/dialog-notation/tests` → **41 hits in 7 files** (PR #1061: **58 hits in 11 files**; fixtures: 14 in 2 → **15 in 3**: `layered-todo.clj` 11, `paged-query.clj` 3, `notebook.clj` 1)
  - `git grep -n -E ':[a-zA-Z0-9._-]+/[a-zA-Z0-9._-]+!' origin/feat/layered-todo-m1 -- rust/dialog-notation/tests` → **240 hits in 16 files** (PR #1061: **448 hits in 25 files**; fixtures: 95 in 3 → 134 in 7)
  - `git grep -n -E 'marks_command|is_command|commanded|Claim::command' origin/feat/layered-todo-m1 -- rust/dialog-notation/src` → **4 hits in 2 files** (PR #1061/#1062: 0)
- **Tests & fixtures to port:** 8 fixtures (`layered-todo.clj`, `chat.clj`, `grocery.clj`, `haiku-list.clj`, `haiku-todo.clj`, `notebook.clj`, `table.clj`, `todo.clj`) plus `paged-query.clj`; ~34 test files (after #1061). All writes to previously `:in :session` claims (e.g., `:layer/hidden`, `:sidebar/destination`, `:sidebar/dragging`, `:sidebar/over`, `:list/dragging` in `layered-todo.clj`) must move `:in :session` onto their writes.
- **Macros as data?** **No.** `!` channel resolution and refusing `:in` on `!` live in `phase/resolve.rs`; removing `:in` from `claim` lives in `phase/claim.rs`.

#### C2. One spelling per formula + remove legacy pipeline (M1.2 criteria 4a–4c, L1–L19)
- **Files touched (`src/`):** Delete `src/prelude.clj` (63L), `src/expand.rs` (6,131L), `src/declare.rs` (326L), `src/definition.rs` (704L); remove `:fact` and `:rule` from `phase/prelude.clj`; remove operator formula paths in `phase/view.rs`, `compile.rs`, `syntax.rs`; re-point `select` lowering in `phase/ask.rs` + `compile.rs`; remove `Error::Retired` / `FORMER_WORDS`; update printer (`print.rs`, F10 / A5). (~10 files; **~7,500 LoC deleted**, ~800–1,200 LoC rewritten for `select`/printer.)
- **Measured uses:**
  - `git grep -n -E '\([\+\-\*/] ' origin/feat/layered-todo-m1 -- rust/dialog-notation/src` → **13 hits in 5 files** (PR #1062: **21 hits in 6 files**)
  - `git grep -n -E '\([\+\-\*/] ' origin/feat/layered-todo-m1 -- rust/dialog-notation/tests` → **13 hits in 4 files** (PR #1062: **42 hits in 8 files**)
  - `git grep -n -E '\((==|=|<|>|<=|>=) ' origin/feat/layered-todo-m1 -- rust/dialog-notation/tests` → **52 hits in 5 files** (PR #1061: **37 hits in 3 files**)
  - `git grep -n -F '(rule ' origin/feat/layered-todo-m1 -- rust/dialog-notation/tests` → **293 hits in 32 files** (PR #1061: **96 hits in 16 files**; fixtures: 54 in 5 → **4 in 1**)
  - `git grep -n -E 'Error::Retired|FORMER_WORDS' origin/feat/layered-todo-m1 -- rust/dialog-notation/src` → **2 hits in 1 file**
- **Tests & fixtures to port:** Remaining 16 test files with `(rule `, 3–8 test files with prefix/operator formulas, `core-form*.clj`, plus ~800 expected printed strings for A5/F10 (`track-legacy-spellings.md:39`).
- **Macros as data?** **No** for deleting the Rust legacy pipeline and operator check paths. Any future operator alias like `((+ ?x ?y) = ?z)` *would* be a prelude macro after M1.

#### C3. Number typing R41 (lossless widening, `/` refusing `natural`/`integer`, conversions #1064)
- **Files touched (`src/`):** `dialog-notation/src/phase/claim.rs` (`number_holds`), `phase/view.rs` (`formula_result`, `arithmetic`, `arithmetic_misfit`), `compile.rs`, `primitive.rs`; `dialog-query/src/formula/` (new conversion formulas for #1064, range checks on sized types). (~6–8 files, ~600–1,000 LoC on top of PR #1062.)
- **Measured uses:** PR #1062 already touches `phase/claim.rs` (+285L), `phase/view.rs` (+1,151L), `compile.rs` (+583L), and adds `tests/numbers.rs`, `tests/legacy4_review_probes.rs`, `tests/legacy5_review_probes.rs`.
- **Tests & fixtures to port:** `tests/numbers.rs`, `tests/quotient.rs`, `tests/accepted.rs`, `tests/legacy*_review_probes.rs` (division probes dividing `natural`/`integer` update to expect refusal or add explicit conversion; widening probes added).
- **Macros as data?** **No.** Type inference, widening, and conversion formulas are compiler + engine primitives.

#### C4. `effect` macro, stored `:name` + trigger, retraction by pattern, dormancy (Q7, Q9, Q24, Q26)
- **Files touched (`src/`):**
  - `effect` macro: `phase/prelude.clj` (~40–60L).
  - Stored `:name` + trigger fact (`effect/on`) + retraction by pattern: `dialog-notation/src/phase/compile.rs` (`Compiled::name` at line 43 is already parsed and discarded), `compile.rs`, `apply.rs`; `dialog-query/src/rule/statement.rs` (new `dialog.rule/name` and head-trigger attributes beside `dialog.rule/on`); `dialog-repository/src/repository/branch/transaction/induce.rs`.
  - Dormancy (Q9): requires storing claim declarations on the branch (`dialog-repository`, `dialog-query`, `dialog-notation/src/store/`).
  - (~10–14 files across 3 crates, ~1,200–2,000 LoC.)
- **Measured uses:**
  - `git grep -n -E '^\((assert|retract|assert\*|retract\*) ' origin/feat/layered-todo-m1 -- rust/dialog-notation/tests/fixtures` → **96 hits in 10 files** (PR #1061: **111 hits in 10 files**; of which 50 in agreed fixtures are command-triggered rules, 30 in `layered-todo.clj`).
- **Tests & fixtures to port:** 10 fixtures (if ported to `effect`; optional while premised `assert` remains, Q1) + new peer tests for stored `:name`, revocation by query, retraction by pattern, and dormancy on both volatile and filesystem providers.
- **Macros as data?** **Partially.** The `effect` surface form itself is a prelude macro over `induce`; storing `:name`/trigger, retraction by pattern, and dormancy are Rust engine/storage work.

#### C5. Attribute = identifier + type, DB resolution, remove `QuarantineReason::Unlike`
- **Files touched (`src/`):**
  - `dialog-notation/src/phase/claim.rs` (`Relations::fitting` at line 1066, DB-backed claim lookup, ambiguity refusal listing choices), `dialog-notation/src/store/repository.rs` (storing/loading claims).
  - `dialog-query/src/session/dependencies.rs` (remove `QuarantineReason::Unlike`), `dialog-repository/src/rules/error.rs` (remove `RuleError::Unlike`), `dialog-repository/src/repository/branch/unlike_tests.rs`.
  - If stored attribute identity in `dialog-corpus` includes type: `dialog-corpus/src/` (`The` / `Relation` / `Attribute` encoding), `dialog-query/src/attribute/`, `dialog-repository/src/` — a **cross-crate stored-format change** (~1,500–3,000 LoC + migration).
- **Measured uses:**
  - `git grep -n -F 'QuarantineReason::Unlike' origin/feat/layered-todo-m1 -- rust/` → **5 hits in 2 files**
  - `git grep -n -F 'RuleError::Unlike' origin/feat/layered-todo-m1 -- rust/` → **5 hits in 1 file**
  - `git grep -n -F 'fn fitting' origin/feat/layered-todo-m1 -- rust/dialog-notation/src` → **1 hit (`phase/claim.rs:1066`)**
- **Tests & fixtures to port:** `unlike_tests.rs`, `tests/claims.rs`, `tests/relations.rs`, plus new DB-resolution & ambiguity-listing peer tests.
- **Macros as data?** **No.** Core resolution, schema storage, and engine attribute identity.

#### C6. R39 (`dialog.` namespace refusal) & R17 (`view/html` direct markup head)
- **Files touched (`src/`):**
  - R39: `dialog-corpus/src/tree.rs` (`is_reserved`), `dialog-query/src/rule/statement.rs` (machinery lane for rule storage), `dialog-repository/src/repository/branch/transaction/`, `dialog-notation/src/phase/compile.rs` (`dialog_owned` — PR #1061 already has 4 hits in 2 files). Estimate from `track-legacy-spellings.md:214`: ~400–800 LoC.
  - R17: `phase/view.rs:112` already accepts direct markup in M1; only fixture/test porting if desired.
- **Measured uses:**
  - `git grep -n -F 'dialog_owned' origin/pr/1061 -- rust/dialog-notation/src` → **4 hits in 2 files** (M1: 0)
  - `git grep -n -F '(view/html ' origin/feat/layered-todo-m1 -- rust/dialog-notation/tests` → **177 hits in 45 files** (PR #1062: **215 hits in 55 files**; fixtures: 27 in 10)
- **Macros as data?** **No** for R39 (security/commit gate). **Yes (post-M1)** for `view/html` itself (R35).

#### C7. Source maps (#1056) & Macros as data (R33–R36, post-M1)
- **Source maps (#1056):** Draft PR exists (`feat/source-maps`); deferred until after C1/C2 realignment (`journal.md:903–907`).
- **Macros as data (R33–R36):** Stored syntax rules, deterministic load order, nested-value rewriting, macro-time resolution, author refusal codes, `view/html` rewritten as data, `view/svg` + SVG namespace in `dialog-html`. Estimated **~3,000–5,000 LoC** across `dialog-notation`, `dialog-repository`, `dialog-html` (see `notation-requirements.md:845–855` gap table). Decided to start after Milestone 1.

---

### Totals and comparison with Milestone 1

| Work package | Est. `src/` churn (LoC) | Est. `tests/` + fixtures churn | Stored format? | Can macros as data carry it? |
|---|---:|---:|---|---|
| **A. Core notation realignment (M1.2):** C1 (`command`→`claim`, no `:in`, `!`), C2 (one formula spelling + delete legacy pipeline), C3 (R41 widening + `/` + #1064), C6 (R39) | **+2,200–3,700 / −7,500** (net negative!) | ~45–55 test files, 10–12 fixtures (~2,500–4,000 LoC) | No | No |
| **B. Effects & typed attributes (post-M1.2 engine work):** C4 (`effect` macro, stored `:name`/trigger, pattern retract, dormancy), C5 (stored claims, DB resolution, typed attribute identity, drop `Unlike`) | **+2,700–5,000** | ~15–20 test files + new peer tests (~2,000–3,500 LoC) | **Yes (BREAKING for C5; additive for C4)** | Only `effect` surface syntax (~50L) |
| **C. Macros as data (separate milestone):** R33–R36 (`view/html` as data, `view/svg`, macro-time resolution, nested rewrites) | **+3,000–5,000** | ~15–20 new test files (~2,000–3,000 LoC) | **Yes (additive)** | Is the macro system itself |
| **Combined A + B (full realignment to target)** | **+4,900–8,700 / −7,500** | **~4,500–7,500 LoC** | **Yes (C5)** | — |

**Milestone 1's own measured size** (exact `git diff --numstat`):
- Merged on `origin/feat/layered-todo-m1` vs `origin/feat/notation-integration`: **246 files, +65,115 / −25,044** (`src/`: 120 files, +25,078 / −14,164; `tests/`: 107 files, +35,549 / −9,517). In `rust/dialog-notation` alone: 126 files, +28,830 / −17,895 (`src/`: +9,421 / −9,127).
- Pending slices into M1: PR #1061 (+17,861 / −3,844), PR #1062 (+17,239 / −869), PR #1063 (+8,978 / −371). Note: #1061 and #1062 share earlier `feat/m1-legacy-removal` commits (e.g., `phase/fold.rs`), so their unique combined addition is smaller than the raw sum (~+25,000–30,000 LoC), putting completed Milestone 1 at roughly **~90,000+ insertions (~35,000+ in `src/`)**.

**Straight comparison verdict:**
- **The core notation realignment (Package A: `!` instead of `command`, no `:in` on claims, one formula spelling, R41 widening + conversions, R39, legacy removal) is MUCH SMALLER than Milestone 1** — roughly **10–15% of Milestone 1's `src/` additions** and **net negative in lines of code** once the 7,200-line legacy pipeline is deleted. Almost all of it stays inside `dialog-notation` plus small conversion formulas in `dialog-query`.
- **Even adding Package B (`effect` storage/dormancy + DB-resolved typed attributes)** brings the total to roughly **20–30% of Milestone 1's size** — still clearly **smaller** than Milestone 1, though C5 (if type enters `dialog-corpus` attribute keys) carries high architectural risk because it is a stored-format break across `dialog-corpus`, `dialog-query`, and `dialog-repository`.
- **Only if you bundle Package C (Macros as data)** does the combined effort approach ~40–50% of Milestone 1's `src/` size — and Macros as data is already sequenced as its own milestone after the realignment.

### What was verified vs. not checked
- **Verified in code:** `phase/prelude.clj`, `tests/fixtures/layered-todo.clj`, `phase/claim.rs` (`Claim::declared`, `Claim::inferred`, `Relations::fitting`, `number_holds`), `phase/resolve.rs` (`placed`, default layer logic at lines 743–748), `phase/view.rs` (`view/html` direct markup head, PR #1062 number typing), `phase/compile.rs` (`Compiled::name`), `dialog-query/src/rule/statement.rs` (`dialog.rule/on`), `dialog-query/src/session/dependencies.rs` (`QuarantineReason::Unlike`), `dialog-repository/src/rules/error.rs` (`RuleError::Unlike`), and all `git grep` and `git diff --numstat` counts above.
- **Not checked:** Runtime execution / running `cargo test` (documentation-only task); `dialog-corpus/src/` internal attribute key byte layout (so the C5 stored-format estimate is a range, not an exact line count); `dialog-html/src/` SVG namespace work for Macros as data; whether subjectless sends preserve a trailing `:in` through `phase/prelude.clj`'s `:send` rules.

---

## Part 4: Batched open questions for the maintainer

Each question states a concrete case, the options with trade-offs, and a recommendation.

### OQ1. Where does `:in` sit on `assert`/`retract` — inside the fact or after the head?
- **Case:** M1 writes `(assert (?todo :todo/title ?title :in ?layer) ...)` (`layered-todo.clj:237`). Your 2026-12-15 examples (`journal.md:863–868`) wrote `(assert (?todo :todo/status :done) :in :session)` and `(assert (:todo/toggle {:todo ?todo}) :in channel:outbox)`. By R40, a keyword *after* a form's head is a relation asserted on the form's own entity (like `:name :app/flip` on `effect`).
- **Options:**
  1. **Inside the fact** — `(assert (?todo :todo/status :done :in :session))`, `(assert (:todo/toggle {:todo ?todo} :in channel:outbox))`. Consistent with premises, `assert*`, and R40 (leaving `:in` after the head free to place the *rule* itself if ever needed).
  2. **After the head on `assert`/`retract`** — matches the 2026-12-15 examples, but breaks R40 and cannot distinguish "rule stored in `:session`" from "fact written to `:session`" or place two heads of `assert*` in different layers.
- **Recommendation:** **Option 1 (inside the fact)** everywhere.

### OQ2. Does an unmarked read ("all layers") exclude `:channel`?
- **Case:** On 2026-12-15 you revised unmarked reads to cover all layers (`journal.md:855–858`), with `!` reading `:channel`. Suppose `:todo/title` is a claim, `t:1` has title `"Milk"` in `:memory`, and something sends `(t:1 :todo/title! "temp")` on `:channel`. Does an unmarked read `(?t :todo/title ?v)` see `"temp"` in that round?
- **Options:**
  1. **Exclude `:channel` (all *retained* layers: `memory:*` + `session:*`)** — `:channel` is read only with `!` or `:in :channel`. Prevents transient channel events from leaking into state reads and electing against stored facts.
  2. **Include `:channel`** — literally all layers; any `!` assertion on a retained claim leaks into every unmarked read during that tick.
- **Recommendation:** **Option 1 (exclude `:channel`)**.

### OQ3. Formula input shape: named record or positional tuple?
- **Case:** R13 and M1 write `({:of ?x :with ?y} math/sum ?z)` and `({:member ?t :after ?lo :before ?hi} dialog/position ?at)`. On 2026-12-16 (`journal.md:921–928`) you recalled `([?x ?y] + ?z)` and asked whether `+` is even needed beside `math/sum`.
- **Options:**
  1. **Named record for all formulas** — `({:of ?x :with ?y} math/sum ?z)`. Already built across M1, self-documenting for non-commutative/optional inputs (`math/difference`, `math/quotient`, `dialog/position`), and matches concept records.
  2. **Positional tuple for binary arithmetic, named record for the rest** — shorter for arithmetic, but introduces two input conventions for formulas.
- **Recommendation:** **Option 1 (named record)** as the single canonical spelling; if a shorter arithmetic form is wanted later, add it as a prelude macro once macros as data land.

### OQ4. Scope of R41 lossless widening: same-kind only, or cross-kind into `float`/`float32` too?
- **Case:** Under *"Allow lossless widening"* (2026-12-16, `journal.md:1016–1021`), `natural8` → `natural` and `float32` → `float` need no conversion. What about `({:of ?n :with ?f} math/sum ?r)` where `?n` is `natural32` and `?f` is `float` (every `natural32` is exact in `f64`), or `natural16` + `float32` (exact in `f32`)?
- **Options:**
  1. **All lossless widenings (including `natural8/16/32` and `integer8/16/32` into `float`, and `8/16` into `float32`)** — follows the lossy-conversion principle literally; matches `/` accepting `natural8/16/32` into `float`.
  2. **Same-kind only** (`natural8`→`natural`, `integer8`→`integer`, `float32`→`float`, plus `natural8/16/32`→`integer`) — simpler mental model (never silently crosses integer↔float), with `/` as the one float-producing exception.
- **Recommendation:** **Option 1** if judged strictly by the lossy-conversion principle, or **Option 2** if you want integer→float always explicit outside `/`. Please pick one before Milestone 1.2 implements widening.

### OQ5. How does "type is part of the attribute" work in storage (`dialog-corpus`)?
- **Case:** On 2026-12-14 (`journal.md:841–845`) you approved making the type part of the attribute so two types of one name do not conflict and `QuarantineReason::Unlike` goes away. Today `dialog-corpus` keys facts by `domain/name` alone (untyped).
- **Options:**
  1. **Encode type into the stored attribute identity in `dialog-corpus`** — completely eliminates cross-type collisions and `Unlike`, but is a **breaking stored-format change** against v0.5.0 (R3) and affects R23's domain-sharing collections.
  2. **Keep `domain/name` in `dialog-corpus`; type lives in stored claim/attribute descriptors in `dialog-notation`/`dialog-query`** — avoids a v0.5.0 corpus format break, and compiler resolves from DB + refuses ambiguity; however, two peers writing different types under one `domain/name` still share one stored slot, so `Unlike` (or value-type filtering on read) must stay for R2.
- **Recommendation:** **Option 2** for the realignment (keeps v0.5.0 corpus compatibility and R23 intact while delivering DB resolution and unambiguous compilation), unless you explicitly want a corpus v0.6 format break now.

### OQ6. R40 vs R8: may a document define an un-namespaced macro like `query`?
- **Case:** R8 (`tests/query_word.rs`) requires that a document may define a macro named `query` (un-namespaced). R40 (`journal.md:513–515`) suggested reserving un-namespaced macro words for core/built-ins, like `concept`/`claim`/`effect`, with library macros namespaced (`view/html`).
- **Options:**
  1. **Reserve un-namespaced macro words for core (enforce R40)** — update R8 / `tests/query_word.rs` to define a namespaced macro (e.g., `app/query`). Prevents user macros from colliding with future core forms.
  2. **Allow un-namespaced document macros (keep R8)** — R40 applies to form-metadata keywords (`:name`), not macro words; `view/html` is namespaced by convention.
- **Recommendation:** **Option 1 (reserve un-namespaced macro words for core)**, since it prevents future core additions from breaking user documents.

### OQ7. What fact stores an effect's head signature (Q26), and does a retracted trigger make effects dormant (Q9)?
- **Case:** Today `dialog.rule/on` indexes *every* premise attribute of an `induce` rule, not just the head trigger. Finding effects "by head signature and then narrow down by name metadata" (`journal.md:506–507`) needs a dedicated head fact. And revoking a trigger claim leaves existing effects on it.
- **Options:**
  - Trigger fact: **(a) `dialog.rule/trigger` (or `effect/on`) storing the resolved attribute identifier** (recommended: invariant under variable renaming), vs **(b) storing a quoted pattern** (sensitive to variable names).
  - Revoked trigger: **(a) dormant** — effects stop firing, are reported, and wake if the claim is reasserted (recommended; matches your 2026-12-02 rule for concepts), vs **(b) cascade delete** (reaches into other authors' documents).
- **Recommendation:** **(a) resolved attribute identifier** for the trigger fact, and **(a) dormant** for revoked triggers.

### OQ8. Does premised top-level `assert`/`retract` stay once `effect` lands (Q1)?
- **Case:** Once `(effect HEAD :name :app/x premise… (assert …) (retract …))` is in the prelude, `(assert HEAD premise…)` and `(retract HEAD premise…)` are a second way to write an inductive rule (while premise-less `(assert FACT)` writes once).
- **Options:**
  1. **Retire premised `assert`/`retract` once `effect` lands** — top-level `assert`/`retract` always write once (eliminating the dual meaning); every reactive rule is an `effect` (or core `induce`).
  2. **Keep both** — no porting pressure for existing tests, but top-level `assert` keeps two meanings.
- **Recommendation:** **Option 1 (retire premised `assert`/`retract`)** as part of the `effect` rollout, keeping core `induce` for low-level rules.

### OQ9. Does an attribute imply cardinality? (`journal.md:690–698`)
- **Case:** `:app.todo/tag` declared with `*` in one document and without `*` in another.
- **Options:**
  1. **No — cardinality stays on the claim/concept (`*`), not the attribute** (recommended: single-valuedness is an election among candidates; also allows read-only `*` inspection of candidates if adopted).
  2. **Yes — cardinality is part of the attribute** (prevents two documents from disagreeing on cardinality for one attribute identifier, matching M1's `Relations::uncardinal`).
- **Recommendation:** **Option 2** if claims are stored on the branch and shared across documents (preventing one document from writing `Replace` while another writes `Assert` on the same attribute), paired with a read-only candidate-inspection syntax if needed.

### OQ10. Runaway effect cycles vs `design-principles.md` (R1)
- **Case:** On 2026-12-13 (Q14) you chose `MAX_ROUNDS` (16) for oscillating/runaway effects instead of a check-time cycle refusal. A self-triggering effect accepted at check can then fail on a later commit when triggered, which breaks R1 (*"What is accepted runs"*).
- **Options:**
  1. **Keep `MAX_ROUNDS` and record it as an explicit exception to R1** (allows bounded stepping loops in one commit; peers are already protected by quarantine).
  2. **Refuse static effect cycles at check time** (strictly keeps R1; forbids bounded multi-round loops in one commit).
- **Recommendation:** **Option 1**, with an explicit note in `design-principles.md` or the notation spec that induction termination is bounded at `MAX_ROUNDS` (like general recursion), while peer-synced runaways are quarantined per R2.
