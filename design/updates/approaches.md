# Approaches, rewritten: the layered todo's command handling

Each approach below rewrites the command handling of
`rust/dialog-notation/tests/fixtures/layered-todo.clj` (branch
`feat/layered-todo-m1`, `b94aaccc3`): toggle, rename and check;
creating a layer; raising and lowering; and the whole drag section, of
layers and of todos. Claims, concepts and views stay as they are, except
where a send changes shape. B1, the leading approach, is given whole, so
its counts can be checked.

Counts are of forms and of lines that hold code (comments and blank
lines left out), over the command handling only: `command` declarations
and the rules that write. They were counted with a small script over the
fixture and over the rewrites as written here.

| | forms | code lines | of which `command` |
|---|---|---|---|
| A, today | 48 (18 `command`, 16 `assert`, 11 `retract`, 3 `assert*`) | 142 | 18 |
| B1, `update` as a prelude macro, today's sends | 49 (20 `command`, 29 `update`) | 138 | 20 (two internal: `:sidebar/clear-drag!`, `:list/clear-drag!`) |
| B, `update` with subject-shaped actions, types inferred | 27 `update` | 114 | 0; 18 more lines where `command` stays |
| B with retraction by pattern, `(retract (s :a _))` | 26 `update` | 110 | as B |
| C, effects in the head | as B: the effects move, the count does not | as B | as B |
| D, effects as derived records | about A's: one deduction per group of effects with one body, as `assert*` groups them today | about A's | 18 |

What the numbers say: no approach makes the notebook much shorter. The
cases stay: raising, lowering, dropping and adding each have two because
the new position is made two ways (a neighbour on each side, or one).
What moves is where things are and what names them, not how much there
is.

## A. Status quo

`command` declares the action and its payload's types; each effect is a
rule premised on the command. As in the fixture (line numbers there).

Rename and check (lines 49 to 50, 314 to 319):

```clj
(command (:todo/rename! {:item entity :title text}) :app.todo/rename)
(command (:todo/check! {:item entity :done boolean}) :app.todo/check)

(assert (?todo :todo/title ?title :in ?layer)
  (_ :todo/rename! {:item ?todo :title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
(assert (?todo :todo/done ?done :in ?layer)
  (_ :todo/check! {:item ?todo :done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
```

The view computes the next value and sends it: `(?done boolean/not
?undone)` among its premises, `:onchange (:todo/check! {:item ?todo
:done ?undone})`. A toggle that reads the state itself is expressible
today. It is the same shape as `grocery.clj`'s `:grocery/flip`:

```clj
(command (:todo/toggle! {:item entity}) :app.todo/toggle)
(assert (?todo :todo/done ?next :in ?layer)
  (_ :todo/toggle! {:item ?todo})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
```

Create a layer (lines 43, 80 to 86):

```clj
(command (:todo/create-layer! {:name text}) :app.todo/create-layer)
(assert* [(?layer :layer/type :branch :layer/label ?name :layer/position ?at)
          (cfg:sidebar :sidebar/layer* ?layer)]
  (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:at ?top})
  ({:member ?layer :after ?top :before ""} dialog/position ?at))
```

Raise and lower (lines 44 to 45, 93 to 115): four `assert` rules, two
each, the same as B1's below with `assert` for `update` and the head
first.

The drag (lines 139 to 196 and 279 to 309): 9 `command` declarations
and 18 rules. Their parts:

- start, enter, leave: 3 rules, one each;
- drop of a layer: 2 `assert` rules (lines 161, 170), and 2 `retract`
  rules further down, in the clearing block (185, 188);
- end of a layer drag: 2 `retract` rules (179, 182);
- `:page/begun!`: 2 `retract` rules for the layer drag (191, 194) and a
  third, in the todo section, for the todo drag (307);
- the todo drag: start 1 rule, drop 2 `assert` rules and 1 `retract`
  rule, end 1 rule.

The clearing pair, retract `:sidebar/dragging` and retract
`:sidebar/over`, is written three times: once for each of the three
actions that end a drag. Each copy is a rule of 3 lines whose only
difference is the command in its second line.

A is not forced to repeat itself. A concept that holds when any of the
three actions arrived, read by one pair of `retract` rules, would write
the pair once. Whether an inductive rule fires on a concept derived from
a channel fact is hypothesis H3 in the [claims](claims.md); nothing in
the fixtures does it.

## B1. `update` as a prelude macro over `induce` (leading)

The maintainer, 2026-12-13: "sounds like update could just be a macro
also compiling to induce we already have". B1 is that macro, and nothing
else. Its head is today's command fact, `(_ :todo/rename! {:item ?todo
:title ?title})`: its subject is the invocation entity, as in a premise
today, so `_` ignores it and `?task` binds it. Premises and effects
follow, in any order. Each `(assert …)` and `(retract …)` is an effect.
A send among the effects is written as a rule head writes one today,
`(assert (:sidebar/clear-drag! {}))`. `command` stays as written.

### The rules about syntax

These go in `rust/dialog-notation/src/phase/prelude.clj`, in the agreed
form. They follow the pattern the prelude's `:unless` rule already uses
to move a member out of `:when`. An `update` becomes an intermediate
form, `update*`, holding the action, the premises and the effects found
so far. One rule moves each `(assert …)` out of the premises and another
each `(retract …)`. Since the first rule that applies is the step, the
last rule, which makes the `induce`, applies only once no effect is left
among the premises. Each rule yields one form, so each concludes one
`(syntax …)` member.

```clj
; An update: the fact of its action, then premises and effects in any
; order. It is one `induce`, named by its action, whose premises are the
; action's fact and the rest; the rules after it move each effect out of
; the premises, then make the `induce`.
(deduce {:when   #{(expand (update (?subject ?action ?payload) ... ?part))
                   (:keyword ?action)}
         :assert #{(syntax (update* {:action  ?action
                                     :when    #{(?subject ?action ?payload) ... ?part}
                                     :assert  #{}
                                     :retract #{}}))}
         :name   :update})
; An action written with no payload, `(_ :page/begun!)`, reads any.
(deduce {:when   #{(expand (update (?subject ?action) ... ?part))
                   (:keyword ?action)}
         :assert #{(syntax (update* {:action  ?action
                                     :when    #{(?subject ?action _) ... ?part}
                                     :assert  #{}
                                     :retract #{}}))}
         :name   :update})
(deduce {:when   #{(expand (update ?head ... _))}
         :assert #{(refusal ?head "is no action: an update's head is the fact of its action, `(_ :todo/rename! {:item ?todo :title ?title})`")}
         :name   :update})

; An effect among the premises moves to the writes.
(deduce {:when   #{(expand (update* {:when   #{(assert ?effect) ... ?premise}
                                     :assert #{... ?asserted}
                                     ... ?keys}))}
         :assert #{(syntax (update* {:when   #{... ?premise}
                                     :assert #{... ?asserted ?effect}
                                     ... ?keys}))}
         :name   :update})
(deduce {:when   #{(expand (update* {:when    #{(retract ?effect) ... ?premise}
                                     :retract #{... ?retracted}
                                     ... ?keys}))}
         :assert #{(syntax (update* {:when    #{... ?premise}
                                     :retract #{... ?retracted ?effect}
                                     ... ?keys}))}
         :name   :update})

; An update that writes nothing is refused.
(deduce {:when   #{(expand (update* {:action ?action :assert #{} :retract #{} ... _}))}
         :assert #{(refusal ?action "is updated by a case that writes nothing: an update ends with what it writes, `(assert (?todo :todo/title ?title))`")}
         :name   :update})

; No effect is left among the premises: the update is an `induce`, named
; by its action.
(deduce {:when   #{(expand (update* {:action  ?action
                                     :when    #{... ?premise}
                                     :assert  #{... ?asserted}
                                     :retract #{... ?retracted}}))}
         :assert #{(syntax (induce {:when    #{... ?premise}
                                    :assert  #{... ?asserted}
                                    :retract #{... ?retracted}
                                    :name    ?action}))}
         :name   :update})
```

What then runs is the prelude as it is: `:unless` and `:unequal` move
`(unless …)` and `(?a != ?b)` into `:unless`, and `:send` turns a send
in `:assert` into the invocation's fact and its derivation.

Three points in these rules are not checked against the expander, and
are listed as hypotheses in the [claims](claims.md) (H5 to H7). Does
`#{}` in a pattern match only the empty set? Does the core form accept
an `induce` whose `:assert` or `:retract` is empty? If not, two more
rules drop an empty key, as `... ?keys` lets them. And can a member
pattern such as `(assert ?effect)` stand in a set beside `... ?premise`?
The `:unless` rule does exactly that with `(unless ... ?not)`, so the
last is likely.

### What the macro gives

- **One place per action.** Every case of `:todo/drop-layer!` begins
  with `(update (_ :todo/drop-layer! …)`. A reader, or a search, finds
  them by the head.
- **Cases.** Several `update` forms of one action are its cases. Each
  is its own `induce`. All of them watch the action's attribute, and the
  first round of the commit that carries the action evaluates them
  together against one view (`induce.rs`, module comment, step 2:
  "Sibling rules in a round read identical state").
- **Effects as one firing.** A case's effects are the `:assert` and
  `:retract` of one `induce`. They land in one firing, with every other
  case's, in one commit.
- **A rule named by its action.** The `induce` carries `:name
  :todo/drop-layer!`. Today that name is held on the compiled definition
  and stored nowhere (`phase/compile.rs`, `Compiled::name`: "Nothing
  stores it yet"), so it names the rule in what the check reports, and
  nothing more. See below.
- **One meaning per word in the body.** Inside an `update`, `(assert …)`
  is always an effect of this case.

### What the macro does not give, and what each would take

- **Revoking by the action's name.** A rule is stored as `dialog.rule/*`
  facts under its entity, a hash of its body. `:name` is "a fact about
  the definition and not part of what it is" (`phase/core.rs`), so it
  is not in the hash and is not stored. A rule is removed today only by
  `(retract rule:<hash>)` (`tests/retract_rule.rs`; `Step::Unrule` in
  `compile.rs`). Several cases share one name and have different
  bodies, so they have different hashes. What it would take:
  1. Store the name beside the rule, outside its identity:
     `<rule> dialog.rule/name :todo/drop-layer!`. It is many-valued,
     since two documents may name one body. It is stored and synced
     with the other `dialog.rule/*` facts.
  2. A form that retracts by name. At apply time, the notation reads
     every rule entity holding that name and issues today's `Unrule` for
     each. The spelling is open ([questions](questions.md), Q7).
  3. A peer's name fact is data like any other. A rule this replica
     cannot use is still quarantined or reported as today, and its name
     does not change that.

  The trigger index already gets close. Every case of an action is
  stored with `dialog.rule/on` naming the action's attribute. Retracting
  every rule `on` that attribute would also remove a rule that merely
  reads the action beside another, so the name is the owner and the
  index is not.
- **The subject-shaped action, `(?todo :todo/toggle!)`.** Today a
  command's fact has the invocation entity as its subject. The prelude's
  `:send` rule derives that entity from `{:relation … :payload …}`.
  `haiku-todo.clj` binds it to write a receipt, `(?task :command/status
  :done)`. `table-views.clj` makes it the new sheet, `(?c
  :table/create-sheet! {…})`. The macro passes the subject through, so
  in B1 it still means the invocation. Making it the thing acted on
  takes one of two things:
  - *Prelude only.* `(?todo :todo/toggle! {…})` is rewritten to `(_
    :todo/toggle! {:subject ?todo …})`, in `update` heads and in sends.
    Sends in markup are not expanded by the prelude (`expand.rs`, "Not a
    rule about syntax"), so that path changes in Rust. The `command`
    claim gains a `:subject entity` field. This needs a template that
    adds a key to a record taken whole (`{:subject ?s ... ?fields}`),
    which no prelude rule does today (H8).
  - *In the engine and the notation.* The action's fact has the subject
    as its entity, and the invocation is derived from subject, relation
    and payload. The two fixtures that read the invocation entity then
    derive their own (`({…} entity/from ?c)`).

  Either way, a subject sent to an action declared without one, or the
  reverse, is refused at the check. That closes the open defect where
  `(todo:9 :todo/add! {…})` is accepted and fires as `todo:9` (port
  finding F1(b)).
- **Consuming the action after it is applied.** Nothing is needed, if
  hypothesis H1 holds. A command is a row of `channel:` and never
  committed. It is the stimulus of the dispatch's first round only, and
  is gone after that tick (`stack.rs`, module comment on channels;
  `induce.rs`, step 3). So a case is evaluated once, against the state
  at arrival, and the action does not outlive the commit. H1 says a case
  is not re-evaluated in a later round of the same commit when a round
  changes what its other premises read. A test pins it: a drop whose
  move changes `:layer/rank`, the rule's own premise, fires once. If H1
  is false, the engine needs to restrict a channel row to the first
  round.
- **Top-level `assert` with premises going away.** The macro adds a
  form and removes none. `(assert FACT premise…)` still expands to an
  installed `induce` by the prelude's `:assert` rule. Retiring it is a
  separate, breaking change. Narrow the `:assert` and `:retract` rules
  to a head with no premise, and either refuse a premised one (pointing
  at `update`) or run it once, as the older spelling did with `once:
  true` (`compile.rs`, `Step::Write`). Then port the tests that use it:
  `layers.rs` `NOTES`, the state-only `retract` in `forms.rs`, and the
  `PING` sends in `commands.rs` and `round_trip.rs`. No fixture
  uses it for anything but a command ([survey](survey.md)).
- **Typing the payload.** The macro emits no `command` claim. A rule
  about syntax sees syntax, not types, so it has nothing to type the
  claim from. In B1, every action an `update` reads still needs its
  `command`. An `update` of an action no claim declares fails as a
  premise of an undeclared relation does. To drop `command`, the
  compiler would infer the claim from the cases, as it does for a
  concept of a short name (`phase/document.rs`, `declare_concept`,
  `Claim::inferred`). It cannot always: `:todo/add!`'s `:at` reaches
  only `entity/from`, which takes any value, while the page's
  `.timeStamp` read is typed against the field. Such an action keeps its
  `command`, or is refused at the check (Q3).

### The notebook in B1, whole

The `command` declarations stay as in the fixture, plus two internal
ones, `(command (:sidebar/clear-drag! {}) :app.sidebar/clear-drag)` and
`(command (:list/clear-drag! {}) :app.list/clear-drag)`. Ending a drag
is one action whose cases clear it. The three actions that end a drag
send it, in the same commit (a send from a rule head is the next
round's stimulus, `induce.rs`, step 3). A chained case reads the state
after the earlier round, not before the commit, unlike a Datomic
transaction function (see [prior art](prior-art.md)).

```clj
(update (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:at ?top})
  ({:member ?layer :after ?top :before ""} dialog/position ?at)
  (assert (?layer :layer/type :branch :layer/label ?name :layer/position ?at))
  (assert (cfg:sidebar :sidebar/layer* ?layer)))

(update (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/below {:layer ?next :at ?hi})
  (?next :layer/below {:at ?lo})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/below {:layer ?next :at ?hi})
  (unless (?next :layer/below _))
  ({:member ?layer :after "" :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (_ :todo/raise-layer! {:layer ?layer})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (?over :layer/below {:layer ?next})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (_ :todo/raise-layer! {:layer ?layer})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (unless (?next :layer/covered _))
  ({:member ?layer :after ?lo :before ""} dialog/position ?at)
  (assert (?layer :layer/position ?at)))

(update (_ :todo/hide-layer! {:layer ?layer :hidden ?hidden})
  (assert (?layer :layer/hidden ?hidden)))
(update (_ :todo/select-layer! {:layer ?layer})
  (assert (cfg:sidebar :sidebar/destination ?layer)))

(update (_ :todo/drag-layer! {:layer ?layer})
  (assert (cfg:sidebar :sidebar/dragging ?layer)))
(update (_ :todo/drag-enter! {:layer ?layer})
  (assert (cfg:sidebar :sidebar/over ?layer)))
(update (_ :todo/drag-leave! {:layer ?layer})
  (cfg:sidebar :sidebar/over ?layer)
  (retract (cfg:sidebar :sidebar/over ?layer)))
(update (_ :todo/drop-layer! {:onto ?onto})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (?over :layer/below {:layer ?onto})
  (?over != ?layer)
  (?onto :layer/rank {:at ?lo})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (_ :todo/drop-layer! {:onto ?onto})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (unless (?onto :layer/covered _))
  (?onto :layer/rank {:at ?lo})
  ({:member ?layer :after ?lo :before ""} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (_ :todo/drop-layer! {:onto ?onto})
  (assert (:sidebar/clear-drag! {})))
(update (_ :todo/drag-end! _)
  (assert (:sidebar/clear-drag! {})))
(update (_ :sidebar/clear-drag! _)
  (cfg:sidebar :sidebar/dragging ?layer)
  (retract (cfg:sidebar :sidebar/dragging ?layer)))
(update (_ :sidebar/clear-drag! _)
  (cfg:sidebar :sidebar/over ?layer)
  (retract (cfg:sidebar :sidebar/over ?layer)))
(update (_ :page/begun! _)
  (assert (:sidebar/clear-drag! {}))
  (assert (:list/clear-drag! {})))

(update (_ :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/title ?title :in ?layer))
  (assert (cfg:sidebar :todo/item* ?todo)))
(update (_ :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :todo/last {:at ?last})
  ({:member ?todo :after ?last :before ""} dialog/position ?place)
  (assert (?todo :todo/position ?place)))
(update (_ :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (unless (cfg:sidebar :todo/last _))
  ({:member ?todo :after "" :before ""} dialog/position ?place)
  (assert (?todo :todo/position ?place)))
(update (_ :todo/remove! {:item ?todo})
  (cfg:sidebar :todo/item* ?todo)
  (retract (cfg:sidebar :todo/item* ?todo)))

(update (_ :todo/drag-todo! {:item ?todo})
  (assert (cfg:sidebar :list/dragging ?todo)))
(update (_ :todo/drop-todo! {:onto ?onto})
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (?onto :todo/previous {:item ?above :at ?lo})
  (?above != ?todo)
  (?onto :todo/position ?hi)
  ({:member ?todo :after ?lo :before ?hi} dialog/position ?at)
  (assert (?todo :todo/position ?at)))
(update (_ :todo/drop-todo! {:onto ?onto})
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (unless (?onto :todo/previous _))
  (?onto :todo/position ?hi)
  ({:member ?todo :after "" :before ?hi} dialog/position ?at)
  (assert (?todo :todo/position ?at)))
(update (_ :todo/drop-todo! _)
  (assert (:list/clear-drag! {})))
(update (_ :todo/drag-todo-end! _)
  (assert (:list/clear-drag! {})))
(update (_ :list/clear-drag! _)
  (cfg:sidebar :list/dragging ?todo)
  (retract (cfg:sidebar :list/dragging ?todo)))

(update (_ :todo/rename! {:item ?todo :title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/title ?title :in ?layer)))
(update (_ :todo/check! {:item ?todo :done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/done ?done :in ?layer)))
```

## B. `update`, subject-shaped, the effects in the body (the target)

As B1, with three changes, each from the list above. The head's subject
is the thing acted on. A send has the same shape, `(?todo
:todo/toggle!)`. The payload's types are inferred where the cases
determine them. A send among the effects is the bare action, legal
because an action is read nowhere but in an `update`'s head.

```clj
(update (?todo :todo/toggle!)
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/done ?next :in ?layer)))
(update (?todo :todo/rename! {:title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/title ?title :in ?layer)))
(update (?todo :todo/check! {:done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/done ?done :in ?layer)))
```

The view then sends `:onchange (?todo :todo/toggle!)`, and its premise
`(?done boolean/not ?undone)` goes. Toggle and check differ in meaning,
not only in spelling. Toggle reads the state at arrival, so it is
relative. Check carries the value the page showed, so it is absolute and
can be repeated. Two replicas that toggle one todo at once both read
false and both write true. Sync elects true, though two toggles were
meant. That is so in every approach that syncs effects and not actions
([direction](direction.md), "sync and peers").

```clj
(update (cfg:sidebar :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:at ?top})
  ({:member ?layer :after ?top :before ""} dialog/position ?at)
  (assert (?layer :layer/type :branch :layer/label ?name :layer/position ?at))
  (assert (cfg:sidebar :sidebar/layer* ?layer)))

(update (?layer :todo/lower-layer!)
  (?layer :layer/below {:layer ?next :at ?hi})
  (?next :layer/below {:at ?lo})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (?layer :todo/lower-layer!)
  (?layer :layer/below {:layer ?next :at ?hi})
  (unless (?next :layer/below _))
  ({:member ?layer :after "" :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (?layer :todo/raise-layer!)
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (?over :layer/below {:layer ?next})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (?layer :todo/raise-layer!)
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (unless (?next :layer/covered _))
  ({:member ?layer :after ?lo :before ""} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
```

The create-layer action names the sidebar as its subject, the set the
layer joins. A form sends `(cfg:sidebar :todo/create-layer! {:name
.currentTarget.elements.name.value})`.

The drag. The view's `:ondragend` sends `(cfg:sidebar :todo/drag-end!)`,
so ending a drag needs no internal action:

```clj
(update (?layer :todo/drag-layer!)
  (assert (cfg:sidebar :sidebar/dragging ?layer)))
(update (?layer :todo/drag-enter!)
  (assert (cfg:sidebar :sidebar/over ?layer)))
(update (?layer :todo/drag-leave!)
  (cfg:sidebar :sidebar/over ?layer)
  (retract (cfg:sidebar :sidebar/over ?layer)))
(update (?onto :todo/drop-layer!)
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (?over :layer/below {:layer ?onto})
  (?over != ?layer)
  (?onto :layer/rank {:at ?lo})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (?onto :todo/drop-layer!)
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (unless (?onto :layer/covered _))
  (?onto :layer/rank {:at ?lo})
  ({:member ?layer :after ?lo :before ""} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(update (?onto :todo/drop-layer!)
  (cfg:sidebar :todo/drag-end!))
(update (cfg:sidebar :todo/drag-end!)
  (cfg:sidebar :sidebar/dragging ?layer)
  (retract (cfg:sidebar :sidebar/dragging ?layer)))
(update (cfg:sidebar :todo/drag-end!)
  (cfg:sidebar :sidebar/over ?layer)
  (retract (cfg:sidebar :sidebar/over ?layer)))
(update (_ :page/begun!)
  (cfg:sidebar :todo/drag-end!)
  (cfg:sidebar :todo/drag-todo-end!))

(update (?todo :todo/drag-todo!)
  (assert (cfg:sidebar :list/dragging ?todo)))
(update (?onto :todo/drop-todo!)
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (?onto :todo/previous {:item ?above :at ?lo})
  (?above != ?todo)
  (?onto :todo/position ?hi)
  ({:member ?todo :after ?lo :before ?hi} dialog/position ?at)
  (assert (?todo :todo/position ?at)))
(update (?onto :todo/drop-todo!)
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (unless (?onto :todo/previous _))
  (?onto :todo/position ?hi)
  ({:member ?todo :after "" :before ?hi} dialog/position ?at)
  (assert (?todo :todo/position ?at)))
(update (?onto :todo/drop-todo!)
  (cfg:sidebar :todo/drag-todo-end!))
(update (cfg:sidebar :todo/drag-todo-end!)
  (cfg:sidebar :list/dragging ?todo)
  (retract (cfg:sidebar :list/dragging ?todo)))
```

`:page/begun!` keeps no subject: the host posts it, and the host does
not know what a notebook calls its root (Q2).

With retraction by pattern, `(retract (s :a _))` retracts every value
of the attribute and nothing when there is none. The two
`:todo/drag-end!` cases then become one:

```clj
(update (cfg:sidebar :todo/drag-end!)
  (retract (cfg:sidebar :sidebar/dragging _))
  (retract (cfg:sidebar :sidebar/over _)))
```

The prelude could expand that pattern into one `induce` of its own for
each such effect, with the effect's fact as a premise. That needs a
syntax test for `_` that the prelude lacks (H7), and a rule that yields
the case's `induce` and one more per pattern: several `(syntax …)`
members in one conclusion.

## C. `update`, the effects in the head

The action, then the effects in a list, then the premises, as `assert*`
takes its heads. Semantics as B. Only the order differs.

```clj
(update (?todo :todo/toggle!)
  [(assert (?todo :todo/done ?next :in ?layer))]
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
(update (?todo :todo/rename! {:title ?title})
  [(assert (?todo :todo/title ?title :in ?layer))]
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
(update (?todo :todo/check! {:done ?done})
  [(assert (?todo :todo/done ?done :in ?layer))]
  (cfg:sidebar :sidebar/editing {:layer ?layer}))

(update (cfg:sidebar :todo/create-layer! {:name ?name})
  [(assert (?layer :layer/type :branch :layer/label ?name :layer/position ?at))
   (assert (cfg:sidebar :sidebar/layer* ?layer))]
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:at ?top})
  ({:member ?layer :after ?top :before ""} dialog/position ?at))

(update (?layer :todo/lower-layer!)
  [(assert (?layer :layer/position ?at))]
  (?layer :layer/below {:layer ?next :at ?hi})
  (?next :layer/below {:at ?lo})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(update (?layer :todo/lower-layer!)
  [(assert (?layer :layer/position ?at))]
  (?layer :layer/below {:layer ?next :at ?hi})
  (unless (?next :layer/below _))
  ({:member ?layer :after "" :before ?hi} dialog/position ?at))
(update (?layer :todo/raise-layer!)
  [(assert (?layer :layer/position ?at))]
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (?over :layer/below {:layer ?next})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(update (?layer :todo/raise-layer!)
  [(assert (?layer :layer/position ?at))]
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (unless (?next :layer/covered _))
  ({:member ?layer :after ?lo :before ""} dialog/position ?at))

(update (?layer :todo/drag-layer!)
  [(assert (cfg:sidebar :sidebar/dragging ?layer))])
(update (?layer :todo/drag-enter!)
  [(assert (cfg:sidebar :sidebar/over ?layer))])
(update (?layer :todo/drag-leave!)
  [(retract (cfg:sidebar :sidebar/over ?layer))]
  (cfg:sidebar :sidebar/over ?layer))
(update (?onto :todo/drop-layer!)
  [(assert (?layer :layer/position ?at))]
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (?over :layer/below {:layer ?onto})
  (?over != ?layer)
  (?onto :layer/rank {:at ?lo})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(update (?onto :todo/drop-layer!)
  [(assert (?layer :layer/position ?at))]
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (unless (?onto :layer/covered _))
  (?onto :layer/rank {:at ?lo})
  ({:member ?layer :after ?lo :before ""} dialog/position ?at))
(update (?onto :todo/drop-layer!)
  [(cfg:sidebar :todo/drag-end!)])
(update (cfg:sidebar :todo/drag-end!)
  [(retract (cfg:sidebar :sidebar/dragging ?layer))]
  (cfg:sidebar :sidebar/dragging ?layer))
(update (cfg:sidebar :todo/drag-end!)
  [(retract (cfg:sidebar :sidebar/over ?layer))]
  (cfg:sidebar :sidebar/over ?layer))
(update (_ :page/begun!)
  [(cfg:sidebar :todo/drag-end!) (cfg:sidebar :todo/drag-todo-end!)])

(update (?todo :todo/drag-todo!)
  [(assert (cfg:sidebar :list/dragging ?todo))])
(update (?onto :todo/drop-todo!)
  [(assert (?todo :todo/position ?at))]
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (?onto :todo/previous {:item ?above :at ?lo})
  (?above != ?todo)
  (?onto :todo/position ?hi)
  ({:member ?todo :after ?lo :before ?hi} dialog/position ?at))
(update (?onto :todo/drop-todo!)
  [(assert (?todo :todo/position ?at))]
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (unless (?onto :todo/previous _))
  (?onto :todo/position ?hi)
  ({:member ?todo :after "" :before ?hi} dialog/position ?at))
(update (?onto :todo/drop-todo!)
  [(cfg:sidebar :todo/drag-todo-end!)])
(update (cfg:sidebar :todo/drag-todo-end!)
  [(retract (cfg:sidebar :list/dragging ?todo))]
  (cfg:sidebar :list/dragging ?todo))
```

In C, an effect is known by its place, so a send in the list needs no
rule about where actions may be read. The list may also hold a plain
fact. Whether a bare fact there means assert, as in `assert*`, is one
more thing to decide; it is not used above.

## D. Effects as a derived relation

Rules stay deductive. A deduction derives an effect record of a
reserved, starred relation: `:dialog/assert*` and `:dialog/retract*`,
their records `{:the attribute :is value :in layer}`. At the end of the
tick, the system applies every record derived. The action is in the
channel for one tick, so its effects are derived and applied once. This
is Bloom's `<+` and `<-`, with the deferral done by the system rather
than by a rule. Commands stay as in A. A deduced fact is in no layer
(`design/notation-integration.md`, "Which layer a deduced fact is in"),
so the destination is a field of the record, and so is the attribute,
written in full.

```clj
(deduce (?todo :dialog/assert* {:the :app.todo/done :is ?next :in ?layer})
  (_ :todo/toggle! {:item ?todo})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
(deduce (?todo :dialog/assert* {:the :app.todo/title :is ?title :in ?layer})
  (_ :todo/rename! {:item ?todo :title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
(deduce (?todo :dialog/assert* {:the :app.todo/done :is ?done :in ?layer})
  (_ :todo/check! {:item ?todo :done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer}))

(deduce* [(?layer :dialog/assert* {:the :dialog.layer/type :is :branch :in :memory})
          (?layer :dialog/assert* {:the :app.layer/label :is ?name :in :memory})
          (?layer :dialog/assert* {:the :app.layer/position :is ?at :in :memory})
          (cfg:sidebar :dialog/assert* {:the :app.sidebar/layer :is ?layer :in :memory})]
  (_ :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:at ?top})
  ({:member ?layer :after ?top :before ""} dialog/position ?at))

(deduce (?layer :dialog/assert* {:the :app.layer/position :is ?at :in :memory})
  (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/below {:layer ?next :at ?hi})
  (?next :layer/below {:at ?lo})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(deduce (?layer :dialog/assert* {:the :app.layer/position :is ?at :in :memory})
  (_ :todo/lower-layer! {:layer ?layer})
  (?layer :layer/below {:layer ?next :at ?hi})
  (unless (?next :layer/below _))
  ({:member ?layer :after "" :before ?hi} dialog/position ?at))
(deduce (?layer :dialog/assert* {:the :app.layer/position :is ?at :in :memory})
  (_ :todo/raise-layer! {:layer ?layer})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (?over :layer/below {:layer ?next})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(deduce (?layer :dialog/assert* {:the :app.layer/position :is ?at :in :memory})
  (_ :todo/raise-layer! {:layer ?layer})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (unless (?next :layer/covered _))
  ({:member ?layer :after ?lo :before ""} dialog/position ?at))
```

The drag. Ending one is an ordinary concept that three deductions
derive, and the clearing reads it. This is the one place where D reads
better than A: the clearing is written once with nothing new. A could
do the same (H3).

```clj
(deduce (cfg:sidebar :dialog/assert* {:the :app.sidebar/dragging :is ?layer :in :session})
  (_ :todo/drag-layer! {:layer ?layer}))
(deduce (cfg:sidebar :dialog/assert* {:the :app.sidebar/over :is ?layer :in :session})
  (_ :todo/drag-enter! {:layer ?layer}))
(deduce (cfg:sidebar :dialog/retract* {:the :app.sidebar/over :is ?layer :in :session})
  (_ :todo/drag-leave! {:layer ?layer})
  (cfg:sidebar :sidebar/over ?layer))
(deduce (?layer :dialog/assert* {:the :app.layer/position :is ?at :in :memory})
  (_ :todo/drop-layer! {:onto ?onto})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (?over :layer/below {:layer ?onto})
  (?over != ?layer)
  (?onto :layer/rank {:at ?lo})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at))
(deduce (?layer :dialog/assert* {:the :app.layer/position :is ?at :in :memory})
  (_ :todo/drop-layer! {:onto ?onto})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (unless (?onto :layer/covered _))
  (?onto :layer/rank {:at ?lo})
  ({:member ?layer :after ?lo :before ""} dialog/position ?at))

(concept (cfg:sidebar :sidebar/drag-ended {:ended true}) (_ :todo/drag-end! _))
(concept (cfg:sidebar :sidebar/drag-ended {:ended true}) (_ :todo/drop-layer! _))
(concept (cfg:sidebar :sidebar/drag-ended {:ended true}) (_ :page/begun! _))
(deduce (cfg:sidebar :dialog/retract* {:the :app.sidebar/dragging :is ?layer :in :session})
  (cfg:sidebar :sidebar/drag-ended _)
  (cfg:sidebar :sidebar/dragging ?layer))
(deduce (cfg:sidebar :dialog/retract* {:the :app.sidebar/over :is ?layer :in :session})
  (cfg:sidebar :sidebar/drag-ended _)
  (cfg:sidebar :sidebar/over ?layer))

(deduce (cfg:sidebar :dialog/assert* {:the :app.list/dragging :is ?todo :in :session})
  (_ :todo/drag-todo! {:item ?todo}))
(deduce (?todo :dialog/assert* {:the :app.todo/position :is ?at :in :memory})
  (_ :todo/drop-todo! {:onto ?onto})
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (?onto :todo/previous {:item ?above :at ?lo})
  (?above != ?todo)
  (?onto :todo/position ?hi)
  ({:member ?todo :after ?lo :before ?hi} dialog/position ?at))
(deduce (?todo :dialog/assert* {:the :app.todo/position :is ?at :in :memory})
  (_ :todo/drop-todo! {:onto ?onto})
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (unless (?onto :todo/previous _))
  (?onto :todo/position ?hi)
  ({:member ?todo :after "" :before ?hi} dialog/position ?at))
(concept (cfg:sidebar :list/drag-ended {:ended true}) (_ :todo/drag-todo-end! _))
(concept (cfg:sidebar :list/drag-ended {:ended true}) (_ :todo/drop-todo! _))
(concept (cfg:sidebar :list/drag-ended {:ended true}) (_ :page/begun! _))
(deduce (cfg:sidebar :dialog/retract* {:the :app.list/dragging :is ?todo :in :session})
  (cfg:sidebar :list/drag-ended _)
  (cfg:sidebar :list/dragging ?todo))
```

What D costs shows in the records. `:is` holds values of every
attribute, so it is typed `any`, and `:in` is a value. The check can
type `:is` against the claim `:the` names, and test `:in` against that
claim's layer, only when both are constants, as they are above. Where
either comes from data, the record is checked when it is applied, and
set aside if it fails. And a D rule over state alone, with no action
among its premises, derives its effect on every tick its premises hold.
That is Dedalus's persistence, level-triggered. Today's `induce` fires
when a match comes to hold, which is edge-triggered.
