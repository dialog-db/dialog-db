# Approaches, rewritten: the layered todo's command handling

Each approach below rewrites the command handling of
`rust/dialog-notation/tests/fixtures/layered-todo.clj` (branch
`feat/layered-todo-m1`, `b94aaccc3`): toggle, rename and check;
creating a layer; raising and lowering; and the whole drag section, of
layers and of todos. Claims, concepts and views stay as they are, except
where a send changes shape. B1 is given whole, so its counts can be
checked. E, added after the maintainer asked that causes be declared
apart from their effects, changes A only where the duplication is. F,
the maintainer's effects on actions with storing as a claim's built-in
effect, is given whole too; its model and semantics are in
[read and write](read-and-write.md). (F was first written as "every
relation has a read definition and a write definition", which he did not
propose; corrected 2026-12-13.) Rewritten again 2026-12-14 as the
direction ([F](#f-effect-as-a-macro-over-induce-a-claims-layer-says-whether-it-is-retained)):
`effect` is a macro over `induce`, its writes `(assert FACT)` and
`(retract FACT)`, and a claim in the channel replaces `command`; the
earlier F spellings stay in that section as history. The last two
sections show every approach on that requirement and ask whether
`update` still earns its place.

Counts are of forms and of lines that hold code (comments and blank
lines left out), over the command handling only: `command` declarations
and the rules that write. They were counted with a small script over the
fixture and over the rewrites as written here.

| | forms | code lines | of which `command` |
|---|---|---|---|
| A, today | 48 (18 `command`, 16 `assert`, 11 `retract`, 3 `assert*`) | 142 | 18 |
| E, A decomposed, with retraction by pattern | 44 (18 `command`, 26 rules) | 123 | 18 |
| B1, `update` as a prelude macro, today's sends | 49 (20 `command`, 29 `update`) | 138 | 20 (two internal: `:sidebar/clear-drag!`, `:list/clear-drag!`) |
| B, `update` with subject-shaped actions | 45 (18 `command`, 27 `update`) | 132 | 18 |
| B with retraction by pattern, `(retract (s :a _))` | 44 (18 `command`, 26 `update`) | 128 | 18 |
| C, effects in the head | as B: the effects move, the count does not | as B | as B |
| D, effects as derived records | about A's: one deduction per group of effects with one body, as `assert*` groups them today | about A's | 18 |
| F, the direction of 2026-12-14: `effect` as a macro, writes `(assert …)` and `(retract …)`, causes claims in the channel | 44 (18 `claim` in the channel, 26 `effect`) | 131 | 18 (as claims in the channel) |
| F as written 2026-12-13, superseded: `effect` with `!` assertions | 44 (18 `claim` named with `!`, 26 `effect`) | 131 | 18 (as not-retained claims) |

The `command` declarations are counted in every row. The cause is always
declared, so it costs the same 18 lines in each.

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

## E. Status quo, decomposed (recommended)

A, with the cause made data and each effect made addressable. No new
form for effects. Five changes, none of which needs `update`:

1. **The cause is `command`, stored.** A `command` declaration is kept
   on the branch as rules are, and synced. It may declare a subject:
   `(command (entity :todo/toggle! {}) :app.todo/toggle)`. It is valid
   with no effect, and a send of it is accepted and writes nothing.
2. **Each effect is a rule premised on its cause, with its own name.**
   `(assert … :name :audit/toggle (?task :todo/toggle! {…}) …)`, as
   today, with `:name` stored (`dialog.rule/name`) so the effect can be
   revoked by it (Q7).
3. **The effects of a cause are found by query**, over the trigger index
   every inductive rule already has (`dialog.rule/on`).
4. **Retracting the cause makes its effects dormant** and reasserting it
   wakes them (Q9).
5. **The measured duplication goes with retraction by pattern**, `(s :a
   _)` in a `retract` or `retract*` head: every value of the attribute,
   or nothing where there is none.

The drag's cleanup in E. These 5 rules replace 9 (27 lines become 8):

```clj
(retract* [(cfg:sidebar :sidebar/dragging _) (cfg:sidebar :sidebar/over _)]
  (_ :todo/drag-end! _))
(retract* [(cfg:sidebar :sidebar/dragging _) (cfg:sidebar :sidebar/over _)]
  (_ :todo/drop-layer! _))
(retract* [(cfg:sidebar :sidebar/dragging _) (cfg:sidebar :sidebar/over _) (cfg:sidebar :list/dragging _)]
  (_ :page/begun! _))
(retract (cfg:sidebar :list/dragging _) (_ :todo/drag-todo-end! _))
(retract (cfg:sidebar :list/dragging _) (_ :todo/drop-todo! _))
```

Everything else in E is A as it stands. The command handling is then 44
forms and 123 lines, against A's 48 and 142.

The prelude can expand a pattern retraction into an `induce` that reads
the fact, with a fresh variable for `_`, and retracts it. Each pattern
then needs its own `induce`, since a shared body would need every fact
present. So `retract*` with three patterns yields three forms: one rule
about syntax concluding several `(syntax …)` members. That needs a
syntax test for `_` the prelude lacks (H7). Without one, it is a change
in compile.

The smaller alternative, with no new feature: a concept that holds when
any action ending a drag arrives, read by one retract per fact (H3).
That is 5 concept definitions and 3 rules, 8 forms against 9. It saves
little, because the concept needs one definition per action.

## B1. `update` as a prelude macro over `induce`

The maintainer, 2026-12-13: "sounds like update could just be a macro
also compiling to induce we already have". B1 is that macro, and nothing
else. With causes declared apart (E), B1 is sugar for writing one effect:
whether it earns its place is weighed at the end of this file. Its head is today's command fact, `(_ :todo/rename! {:item ?todo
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
; An update: the fact of the action it reacts to, its own attributes
; (`:name`, `:description`), then premises and effects in any order. It
; is one `induce`. Its premises are the action's fact and the rest; the
; rules after it move each effect out of the premises, then make the
; `induce`. The action is its cause, read as a premise; the `:name` is
; the effect's own, given by its author.
(deduce {:when   #{(expand (update (?subject ?action ?payload) ... {?key ?value} ... ?part))
                   (:keyword ?action)}
         :assert #{(syntax (update* {:cause   ?action
                                     :when    #{(?subject ?action ?payload) ... ?part}
                                     :assert  #{}
                                     :retract #{}
                                     ... {?key ?value}}))}
         :name   :update})
; An action written with no payload, `(_ :page/begun!)`, reads any.
(deduce {:when   #{(expand (update (?subject ?action) ... {?key ?value} ... ?part))
                   (:keyword ?action)}
         :assert #{(syntax (update* {:cause   ?action
                                     :when    #{(?subject ?action _) ... ?part}
                                     :assert  #{}
                                     :retract #{}
                                     ... {?key ?value}}))}
         :name   :update})
(deduce {:when   #{(expand (update ?head ... _))}
         :assert #{(refusal ?head "is no action: an update's head is the fact of the action it reacts to, `(_ :todo/rename! {:item ?todo :title ?title})`")}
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

; An update that writes nothing is refused: a cause with no effect is a
; `command`, declared alone.
(deduce {:when   #{(expand (update* {:cause ?action :assert #{} :retract #{} ... _}))}
         :assert #{(refusal ?action "has an update that writes nothing: an update ends with what it writes, `(assert (?todo :todo/title ?title))`; an action with no effect is declared alone, by `command`")}
         :name   :update})

; No effect is left among the premises: the update is an `induce`,
; keeping the attributes its author gave it.
(deduce {:when   #{(expand (update* {:cause   _
                                     :when    #{... ?premise}
                                     :assert  #{... ?asserted}
                                     :retract #{... ?retracted}
                                     ... ?keys}))}
         :assert #{(syntax (induce {:when    #{... ?premise}
                                    :assert  #{... ?asserted}
                                    :retract #{... ?retracted}
                                    ... ?keys}))}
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

- **The trigger written first.** Every `update` of `:todo/drop-layer!`
  begins with `(update (_ :todo/drop-layer! …)`. Where an author keeps
  them together, a reader finds them there. The form does not force it.
  Effects of one action may sit in other documents, written by other
  authors, as the [decomposition use case](#decomposition-one-cause-effects-attached-apart)
  needs.
- **Several effects in one firing, assert and retract mixed.** A case's
  effects are the `:assert` and `:retract` of one `induce`. `assert*`
  and `retract*` cannot mix the two today; `induce` written out can.
- **One meaning per word in the body.** Inside an `update`, `(assert …)`
  is always an effect of this case.
- **An effect's own name.** `(update (_ :todo/toggle! {:item ?todo})
  :name :audit/toggle …)` passes `:name` to the `induce`, as `assert`
  passes it today. The cause is not the name: it is the action the head
  reads.

### What the macro does not give, and what each would take

- **Revoking one effect by its name.** A rule is stored as `dialog.rule/*`
  facts under its entity, a hash of its body. `:name` is "a fact about
  the definition and not part of what it is" (`phase/core.rs`), so it is
  not in the hash, and it is not stored (`phase/compile.rs`,
  `Compiled::name`: "Nothing stores it yet"). A rule is removed today
  only by `(retract rule:<hash>)` (`tests/retract_rule.rs`;
  `Step::Unrule` in `compile.rs`). What it would take: store the name
  beside the rule, outside its identity, `<rule> dialog.rule/name
  :audit/toggle`. It is many-valued, since two documents may name one
  body, and it is synced with the rest of `dialog.rule/*`. Then a form
  that retracts by name issues today's `Unrule` for each rule holding
  it (Q7). This is the same work for `update` and for today's
  `assert`, which also takes `:name`.
- **Finding the effects of a cause.** Every rule premised on a command
  is stored with `dialog.rule/on` naming the command's attribute. That
  is the trigger index, and it answers "what reacts to
  `:todo/toggle!`" by query, in every approach that compiles to
  `induce`. Nothing new is needed, beyond exposing it to a query a
  document can write.
- **Revoking the cause.** A `command` declaration is not stored today.
  A claim lives only in the analyzer's relations, read from the
  documents it checks, and is not synced (`design/notation-integration.md`,
  §5, "Claims of one attribute that differ in cardinality"). So there is
  nothing to retract. What it would take: store a command declaration as
  data, as rules are stored, and let a retraction of it make its effects
  dormant ([questions](questions.md), Q9). This is independent of
  `update`.
- **The subject-shaped action, `(?todo :todo/toggle!)`.** Today a
  command's fact has the invocation entity as its subject. The prelude's
  `:send` rule derives that entity from `{:relation … :payload …}`.
  `haiku-todo.clj` binds it to write a receipt, `(?task :command/status
  :done)`. `table-views.clj` makes it the new sheet, `(?c
  :table/create-sheet! {…})`. The macro passes the subject through, so
  in B1 it still means the invocation. Making it the thing acted on
  takes one of two things:
  - *Prelude only.* `(?todo :todo/toggle! {…})` is rewritten to `(_
    :todo/toggle! {:subject ?todo …})`, in heads and premises and in
    sends. Sends in markup are not expanded by the prelude (`expand.rs`,
    "Not a rule about syntax"), so that path changes in Rust. The
    `command` gains a `:subject entity` field. This needs a template
    that adds a key to a record taken whole (`{:subject ?s ... ?fields}`),
    which no prelude rule does today (H8).
  - *In the engine and the notation.* The action's fact has the subject
    as its entity, and the invocation is derived from subject, relation
    and payload. The two fixtures that read the invocation entity then
    derive their own (`({…} entity/from ?c)`).

  The subject is declared by `command`, the cause: `(command (entity
  :todo/toggle! {}) :app.todo/toggle)`, or with no subject as today. A
  send, or an effect's premise, that does not match is refused at the
  check. That closes the open defect where `(todo:9 :todo/add! {…})` is
  accepted and fires as `todo:9` (port finding F1(b)). None of this
  needs `update`: an `assert` premised on `(?todo :todo/toggle!)` reads
  the same.
- **Consuming the action after it is applied.** Nothing is needed, if
  hypothesis H1 holds. A command is a row of `channel:` and never
  committed. It is the stimulus of the dispatch's first round only, and
  is gone after that tick (`stack.rs`, module comment on channels;
  `induce.rs`, step 3). So an effect is evaluated once, against the
  state at arrival, and the action does not outlive the commit. H1 says
  an effect is not re-evaluated in a later round of the same commit when
  a round changes what its other premises read. A test pins it: a drop
  whose move changes `:layer/rank`, the rule's own premise, fires once.
  If H1 is false, the engine needs to restrict a channel row to the
  first round.
- **Top-level `assert` with premises going away.** The macro adds a
  form and removes none. `(assert FACT premise…)` still expands to an
  installed `induce` by the prelude's `:assert` rule. Retiring it is a
  separate, breaking change, and it is wanted only if every effect is
  then written as `update` (Q1). Narrow the `:assert` and `:retract`
  rules to a head with no premise, and either refuse a premised one or
  run it once, as the older spelling did with `once: true`
  (`compile.rs`, `Step::Write`). Then port the tests that use it.
- **Typing the payload.** The cause is always a declared `command`. It
  says the action's name, its subject or none, and its payload's types.
  It is valid with no effect at all. The macro emits no claim, and none
  is inferred: an `update` over an action no `command` declares is
  refused at the check, naming `command` as the remedy. Today such a
  premise is refused as a read of an undeclared relation is; the
  refusal only needs a message that names `command`. (Inference from
  `update` heads, proposed in the first draft, is withdrawn. A cause
  inferred from its effects cannot exist without one, which decomposition
  rules out. It also fails on `:todo/add!`'s `:at`, which reaches only
  `entity/from`.)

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

## B. `update`, subject-shaped, the effects in the body

As B1, with two changes from the list above. The head's subject is the
thing acted on, as the action's `command` declares. A send has the same
shape, `(?todo :todo/toggle!)`. A send among the effects is the bare
action: an `update` reads one action, the one in its head, so any other
action fact in its body is a send. The `command` declarations stay as
in A, with subjects added; they are left out below.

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
That is Dedalus's persistence. (Revised 2026-12-13: this paragraph said
that today's `induce` "fires when a match comes to hold, which is
edge-triggered". That was loose.) What `induce` does (fact,
`rust/dialog-repository/src/repository/branch/transaction/induce.rs`,
module comment, steps 1 to 4): a rule is evaluated in a round only if
an attribute it watches was touched in that round; it is then evaluated
against everything that holds in the round's view, seeded by the
round's rows or in full; a durable head passes a novelty check, so a
write that changes nothing contributes nothing; and the loop ends when
a round produces no novelty and no transients, or errors after
`MAX_ROUNDS`. So `induce` fires while its match holds, in each round in
which something it watches was touched, until a write leaves nothing
new. The maintainer (2026-12-13): "our model is also while holds, but
we simply use channels so it holds for single run and in other cases we
retract so it again does not hold more than once". What D changes is
that a deduction re-derives its records on every tick, whether or not
anything it reads was touched.

## F. `effect` as a macro over `induce`; a claim's layer says whether it is retained

**The direction, 2026-12-14.** The coordinator's formulation, which the
maintainer agreed to as a whole: "Yeah I think effect as a macro seems
visible now and arguably a better choice" (he meant viable). Each line
is to confirm where he has not spoken to it directly; the whole is
stated in [read and write](read-and-write.md#the-direction-2026-12-14).
In short:

- a cause is a claim in the channel, an *instant*: it holds one round,
  is not retained and does not replicate; `command` goes;
- `!` is no rule of the language, only a character a name may hold;
- `effect` is a prelude macro over `induce`: one relation in its head as
  trigger, premises in its body, its writes `(assert FACT)` and
  `(retract FACT)` in the body, `_` for any value in a retraction.

The layered todo in this spelling. The 18 `command` declarations become
claims in the channel, one line each, for example:

```clj
(claim (:todo/rename! {:title text}) :in :channel)
(claim (:page/begun! {}) :in :channel)
```

The names keep the `!` the fixture gives them: the agent's choice for
this rewrite, since nothing interprets the character and keeping it
renames no send, no handler and nothing the host posts
(`:page/begun!`). A document may drop it; the toggle example below does.
How such a claim is written is not settled: today a claim must say its
attribute after its head and takes no `:in` there (fact,
`phase/claim.rs`, `declared`, around line 532), and a claim a document
writes with `:cardinality :many` and no star is refused, while
`command`'s claim says `:many` (fact, `Claim::unstarred_many`, the doc
comment above `declared`); see [Q27](questions.md#q27-how-a-claim-in-the-channel-is-written).

The effects, whole:

```clj
(effect (cfg:sidebar :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:at ?top})
  ({:member ?layer :after ?top :before ""} dialog/position ?at)
  (assert (?layer :layer/type :branch :layer/label ?name :layer/position ?at))
  (assert (cfg:sidebar :sidebar/layer* ?layer)))

(effect (?layer :todo/lower-layer! {})
  (?layer :layer/below {:layer ?next :at ?hi})
  (?next :layer/below {:at ?lo})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(effect (?layer :todo/lower-layer! {})
  (?layer :layer/below {:layer ?next :at ?hi})
  (unless (?next :layer/below _))
  ({:member ?layer :after "" :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(effect (?layer :todo/raise-layer! {})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (?over :layer/below {:layer ?next})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(effect (?layer :todo/raise-layer! {})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (unless (?next :layer/covered _))
  ({:member ?layer :after ?lo :before ""} dialog/position ?at)
  (assert (?layer :layer/position ?at)))

(effect (?layer :todo/hide-layer! {:hidden ?hidden})
  (assert (?layer :layer/hidden ?hidden)))
(effect (?layer :todo/select-layer! {})
  (assert (cfg:sidebar :sidebar/destination ?layer)))

(effect (?layer :todo/drag-layer! {})
  (assert (cfg:sidebar :sidebar/dragging ?layer)))
(effect (?layer :todo/drag-enter! {})
  (assert (cfg:sidebar :sidebar/over ?layer)))
(effect (?layer :todo/drag-leave! {})
  (cfg:sidebar :sidebar/over ?layer)
  (retract (cfg:sidebar :sidebar/over ?layer)))
(effect (?onto :todo/drop-layer! {})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (?over :layer/below {:layer ?onto})
  (?over != ?layer)
  (?onto :layer/rank {:at ?lo})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (assert (?layer :layer/position ?at)))
(effect (?onto :todo/drop-layer! {})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (unless (?onto :layer/covered _))
  (?onto :layer/rank {:at ?lo})
  ({:member ?layer :after ?lo :before ""} dialog/position ?at)
  (assert (?layer :layer/position ?at)))

; The drag's state goes when it ends, lands, or the page begins again.
(effect (?onto :todo/drop-layer! {})
  (retract (cfg:sidebar :sidebar/dragging _))
  (retract (cfg:sidebar :sidebar/over _)))
(effect (cfg:sidebar :todo/drag-end! {})
  (retract (cfg:sidebar :sidebar/dragging _))
  (retract (cfg:sidebar :sidebar/over _)))
(effect (:page/begun! {})
  (retract (cfg:sidebar :sidebar/dragging _))
  (retract (cfg:sidebar :sidebar/over _))
  (retract (cfg:sidebar :list/dragging _)))

(effect (cfg:sidebar :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/title ?title :in ?layer)))
(effect (cfg:sidebar :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :todo/last {:at ?last})
  ({:member ?todo :after ?last :before ""} dialog/position ?place)
  (assert (cfg:sidebar :todo/item* ?todo))
  (assert (?todo :todo/position ?place)))
(effect (cfg:sidebar :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (unless (cfg:sidebar :todo/last _))
  ({:member ?todo :after "" :before ""} dialog/position ?place)
  (assert (cfg:sidebar :todo/item* ?todo))
  (assert (?todo :todo/position ?place)))
(effect (?todo :todo/remove! {})
  (cfg:sidebar :todo/item* ?todo)
  (retract (cfg:sidebar :todo/item* ?todo)))

(effect (?todo :todo/drag-todo! {})
  (assert (cfg:sidebar :list/dragging ?todo)))
(effect (?onto :todo/drop-todo! {})
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (?onto :todo/previous {:item ?above :at ?lo})
  (?above != ?todo)
  (?onto :todo/position ?hi)
  ({:member ?todo :after ?lo :before ?hi} dialog/position ?at)
  (assert (?todo :todo/position ?at)))
(effect (?onto :todo/drop-todo! {})
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (unless (?onto :todo/previous _))
  (?onto :todo/position ?hi)
  ({:member ?todo :after "" :before ?hi} dialog/position ?at)
  (assert (?todo :todo/position ?at)))
(effect (?onto :todo/drop-todo! {})
  (retract (cfg:sidebar :list/dragging _)))
(effect (cfg:sidebar :todo/drag-todo-end! {})
  (retract (cfg:sidebar :list/dragging _)))

(effect (?todo :todo/rename! {:title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/title ?title :in ?layer)))
(effect (?todo :todo/check! {:done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/done ?done :in ?layer)))
```

Counted with the same script, recounted 2026-12-14: 26 effects in 113
code lines; with the 18 claims, 44 forms and 131 lines. The same as the
2026-12-13 spelling: every write that was `(s :a! v)` is now
`(assert (s :a v))` on its line, and every `(s :a! (retract v))` is
`(retract (s :a v))`, so the shape of a line changes and the number
does not. No effect is named here; a `:name` written after the head is
on the head's line and adds none. The drag's cleanup is 5 effects and
14 lines, as before (E's is 5 rules and 8 lines). The views' handlers do
not change: every send keeps its name.

Today's prelude already has a form close to this: `(rule (assert fact)
premise…)` and `(rule (retract fact) …)` expand to `induce`
(`phase/expand.rs`, the module table). `effect` differs in putting the
trigger first and the writes among the premises, several of either kind
in one firing (fact for `rule`, from the table; the rest is the
coordinator's formulation).

Toggle, which the fixture does not have (2 forms more), in the example
the coordinator gave:

```clj
(claim (:todo/toggle {}) :in :channel)

(effect (?todo :todo/toggle {}) :name :app.todo/flip-status
  (?todo :todo/status ?s)
  (?s boolean/not ?next)
  (assert (?todo :todo/status ?next)))
```

Here `:todo/status` is a retained claim, so asserting it persists it.

### F as written on 2026-12-13, superseded 2026-12-14

*Superseded by the direction above. Kept as history: what follows wrote
the writes as `!` mentions, made storing a claim's "built-in effect",
and marked a not-retained claim by a `!` on its name. Each of those is
replaced: the writes are `(assert …)` and `(retract …)`, persisting is
what `assert` on a retained claim does, and the layer says whether a
claim is retained.*

The maintainer's idea of 2026-12-13, worked in
[read and write](read-and-write.md): effects are defined on actions,
and "every claim has builtin effect because well that is what asserting
claim does" (maintainer statement, 2026-12-13). A user-defined effect
does not replace or intercept a claim's storing. This section was first
written as "every relation has a read definition and a write
definition", with a write side for concepts; he did not propose that
("I did not mean to imply that every concept has write either"), and
the correction is in
[read and write](read-and-write.md#correction-2026-12-13-what-the-maintainer-proposed).
The rewrite below holds under the correction, except where marked. What
was a command is a relation declared by a `claim` whose name ends in
`!`, which says it is not retained (the maintainer, 2026-12-13:
"Probably claim could absorb it instead and ! will signal it's not
retained"); a send is an assertion of it. Spelled with the
recommendations of that file: the word `effect` ((i)), `!` on a mention
an assertion of the relation (the maintainer, 2026-12-13: "! just means
assert relation and when claim is asserted builtin effect persists
it"), and a
retraction a `!` write whose value is wrapped,
`(s :a! (retract v))`, with `(retract _)` for whatever value is there
((h): the maintainer's wrapper shape). The wrapper's word is open
(`retract` or `void`, Q12); the examples write `retract`, the language
today. `!` only asserts; whether a retraction wrapped inside a `!`
mention fits that, or removal gets another spelling, is part of Q12,
open. Subjects as B: the thing acted on, declared by the claim (Q2);
that is E's work, and orthogonal to F.

The 18 declarations become claims that keep their `!`, with the subject
and no layer or attribute, in the coordinator's reading of the
maintainer's answer (to confirm, Q18): `(claim (entity :todo/rename!
{:title text}))`, and `(claim (:page/begun! {}))` with none. They are
counted, not repeated. Recounted 2026-12-13: each declaration stays one
line, so F is still 44 forms (18 `claim`, 26 `effect`) and 131 code
lines; the effects below are unchanged by the answer. The effects,
whole:

```clj
(effect (cfg:sidebar :todo/create-layer! {:name ?name})
  ({:name ?name} layer/memory ?layer)
  (unless (?layer :layer/rank _))
  (cfg:sidebar :sidebar/top {:at ?top})
  ({:member ?layer :after ?top :before ""} dialog/position ?at)
  (?layer :layer/type! :branch :layer/label! ?name :layer/position! ?at)
  (cfg:sidebar :sidebar/layer*! ?layer))

(effect (?layer :todo/lower-layer! {})
  (?layer :layer/below {:layer ?next :at ?hi})
  (?next :layer/below {:at ?lo})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (?layer :layer/position! ?at))
(effect (?layer :todo/lower-layer! {})
  (?layer :layer/below {:layer ?next :at ?hi})
  (unless (?next :layer/below _))
  ({:member ?layer :after "" :before ?hi} dialog/position ?at)
  (?layer :layer/position! ?at))
(effect (?layer :todo/raise-layer! {})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (?over :layer/below {:layer ?next})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (?layer :layer/position! ?at))
(effect (?layer :todo/raise-layer! {})
  (?next :layer/below {:layer ?layer})
  (?next :layer/rank {:at ?lo})
  (unless (?next :layer/covered _))
  ({:member ?layer :after ?lo :before ""} dialog/position ?at)
  (?layer :layer/position! ?at))

(effect (?layer :todo/hide-layer! {:hidden ?hidden})
  (?layer :layer/hidden! ?hidden))
(effect (?layer :todo/select-layer! {})
  (cfg:sidebar :sidebar/destination! ?layer))

(effect (?layer :todo/drag-layer! {})
  (cfg:sidebar :sidebar/dragging! ?layer))
(effect (?layer :todo/drag-enter! {})
  (cfg:sidebar :sidebar/over! ?layer))
(effect (?layer :todo/drag-leave! {})
  (cfg:sidebar :sidebar/over ?layer)
  (cfg:sidebar :sidebar/over! (retract ?layer)))
(effect (?onto :todo/drop-layer! {})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (?over :layer/below {:layer ?onto})
  (?over != ?layer)
  (?onto :layer/rank {:at ?lo})
  (?over :layer/rank {:at ?hi})
  ({:member ?layer :after ?lo :before ?hi} dialog/position ?at)
  (?layer :layer/position! ?at))
(effect (?onto :todo/drop-layer! {})
  (cfg:sidebar :sidebar/dragging ?layer)
  (?layer != ?onto)
  (unless (?onto :layer/covered _))
  (?onto :layer/rank {:at ?lo})
  ({:member ?layer :after ?lo :before ""} dialog/position ?at)
  (?layer :layer/position! ?at))

; The drag's state goes when it ends, lands, or the page begins again.
(effect (?onto :todo/drop-layer! {})
  (cfg:sidebar :sidebar/dragging! (retract _))
  (cfg:sidebar :sidebar/over! (retract _)))
(effect (cfg:sidebar :todo/drag-end! {})
  (cfg:sidebar :sidebar/dragging! (retract _))
  (cfg:sidebar :sidebar/over! (retract _)))
(effect (:page/begun! {})
  (cfg:sidebar :sidebar/dragging! (retract _))
  (cfg:sidebar :sidebar/over! (retract _))
  (cfg:sidebar :list/dragging! (retract _)))

(effect (cfg:sidebar :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?todo :todo/title! ?title :in ?layer))
(effect (cfg:sidebar :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (cfg:sidebar :todo/last {:at ?last})
  ({:member ?todo :after ?last :before ""} dialog/position ?place)
  (cfg:sidebar :todo/item*! ?todo)
  (?todo :todo/position! ?place))
(effect (cfg:sidebar :todo/add! {:title ?title :at ?at})
  ({:title ?title :at ?at} entity/from ?todo)
  (unless (cfg:sidebar :todo/last _))
  ({:member ?todo :after "" :before ""} dialog/position ?place)
  (cfg:sidebar :todo/item*! ?todo)
  (?todo :todo/position! ?place))
(effect (?todo :todo/remove! {})
  (cfg:sidebar :todo/item* ?todo)
  (cfg:sidebar :todo/item*! (retract ?todo)))

(effect (?todo :todo/drag-todo! {})
  (cfg:sidebar :list/dragging! ?todo))
(effect (?onto :todo/drop-todo! {})
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (?onto :todo/previous {:item ?above :at ?lo})
  (?above != ?todo)
  (?onto :todo/position ?hi)
  ({:member ?todo :after ?lo :before ?hi} dialog/position ?at)
  (?todo :todo/position! ?at))
(effect (?onto :todo/drop-todo! {})
  (cfg:sidebar :list/dragging ?todo)
  (?todo != ?onto)
  (unless (?onto :todo/previous _))
  (?onto :todo/position ?hi)
  ({:member ?todo :after "" :before ?hi} dialog/position ?at)
  (?todo :todo/position! ?at))
(effect (?onto :todo/drop-todo! {})
  (cfg:sidebar :list/dragging! (retract _)))
(effect (cfg:sidebar :todo/drag-todo-end! {})
  (cfg:sidebar :list/dragging! (retract _)))

(effect (?todo :todo/rename! {:title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?todo :todo/title! ?title :in ?layer))
(effect (?todo :todo/check! {:done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?todo :todo/done! ?done :in ?layer))
```

Counted with the same script: 26 effects in 113 lines, with the 18
declarations 44 forms and 131 lines. The drag's cleanup is 5 effects and
14 lines (E's is 5 rules and 8 lines: `retract*` puts the patterns on
one line). Under the nested spelling, `(retract (cfg:sidebar
:sidebar/dragging _))`, the counts are the same: the wrapper changes
the shape of a line, not the number. The structure is B's; what
changes is the spelling of the writes and of the cleanup. Each cleanup is an effect of its own, not
part of the drop's position effects, because it applies whether or not
either drop case matches, and because the position effects read
`:sidebar/dragging`: all effects of one write read the state before any
of them ([read and write](read-and-write.md#a-a-body-mixes-reads-and-writes), (a)).

The views' handlers change only where a send had no `!` (none here):
`:onclick (?layer :todo/raise-layer! {})`, as B writes them.

Toggle, which the fixture does not have (2 forms more). Revised
2026-12-13: this example first wrote the toggle and check through a
write side of the status concept, which the maintainer did not propose
(it stays the agent's extension, [writing through](writing-through.md)).
In F as corrected, the toggle asserts `:todo/done` into the editing
layer itself, as check does above, and the claim's built-in effect
persists it:

```clj
(claim (entity :todo/toggle! {}))

(effect (?todo :todo/toggle! {})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?todo :todo/done! ?next :in ?layer))
```

The toggle reads the status, elected over the shown layers, and asserts
into the editing layer, so reading the status back need not give what
was asserted when a higher shown layer says otherwise ((e)).

## Decomposition: one cause, effects attached apart

The maintainer, 2026-12-13: "I want to be able to decompose so you can
define causes separately from their effects." The case every approach
must carry:

- a base document declares the cause, `:todo/toggle!`;
- a second document attaches the status effect;
- a third, installed and revocable on its own, attaches an audit-log
  effect;
- a third replica holds only the declaration.

The base document, the same in A, E, B1 and D (B and C add the subject;
F declares it by a `claim` in the channel, revised 2026-12-14 with the
direction):

```clj
(command (:todo/toggle! {:item entity}) :app.todo/toggle)
```

### A and E

```clj
; status document
(assert (?todo :todo/done ?next :in ?layer)
  :name :todo/toggle-status
  (_ :todo/toggle! {:item ?todo})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer}))

; audit document
(assert* [(cfg:audit :audit/entry* ?task) (?task :audit/item ?todo)]
  :name :audit/toggle
  (?task :todo/toggle! {:item ?todo}))
```

- In A, each effect is its own rule, so decomposition holds already. But
  the audit effect is revoked only by its hash, and the cause cannot be
  revoked at all: the `command` is not stored.
- In E, a retraction of the name `:audit/toggle` (Q7) removes the audit
  effect and leaves the status effect. How that retraction is spelled is
  open: the first draft wrote `(retract (rule :audit/toggle))`, but the
  word `rule` was removed from the notation, so that spelling is not
  available. It is the same question as how any stored rule is retracted
  by name. Retracting the base document's
  `command` makes both dormant (Q9). The effects of `:todo/toggle!` are
  listed by a query over `dialog.rule/on`.
- On the third replica, a send of `:todo/toggle!` is accepted and writes
  nothing. When a pull brings the other documents' rules, they fire on
  the next send. They are data like any rule.

### B1

```clj
; status document
(update (_ :todo/toggle! {:item ?todo})
  :name :todo/toggle-status
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/done ?next :in ?layer)))

; audit document
(update (?task :todo/toggle! {:item ?todo})
  :name :audit/toggle
  (assert (cfg:audit :audit/entry* ?task))
  (assert (?task :audit/item ?todo)))
```

Each `update` is an independent `induce`, so this works as E does. The
first draft named the `induce` by its action. That is withdrawn: two
documents' effects would share one name, and revoking one would revoke
both.

### B and C

As B1, with the subject: `(command (entity :todo/toggle! {})
:app.todo/toggle)`, then `(update (?todo :todo/toggle!) :name
:audit/toggle …)`. In C, the effects come in a list after the head. The
audit log can no longer use the invocation as its entry, since the
subject is now the todo, so it derives one: `({:todo ?todo :at ?at}
entity/from ?entry)`, which needs a time in the payload. This is the
cost of the subject-shaped action that `haiku-todo.clj` and
`table-views.clj` also pay ([B1](#what-the-macro-does-not-give-and-what-each-would-take)).

### D

```clj
(deduce (?todo :dialog/assert* {:the :app.todo/done :is ?next :in ?layer})
  (_ :todo/toggle! {:item ?todo})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
(deduce* [(cfg:audit :dialog/assert* {:the :app.audit/entry :is ?task :in :memory})
          (?task :dialog/assert* {:the :app.audit/item :is ?todo :in :memory})]
  (?task :todo/toggle! {:item ?todo}))
```

The effects decompose as deductions do. Revoking either is revoking a
deductive rule, by hash today, by name once names are stored.

### F

The direction of 2026-12-14 (coordinator's formulation, agreed to as a
whole by the maintainer; the stored-effect lines from his sketch (a)):

```clj
; base document: the cause, an instant
(claim (:todo/toggle {:at float}) :in :channel)

; status document
(effect (?todo :todo/toggle {}) :name :todo/toggle-status
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/done ?next :in ?layer)))

; audit document
(effect (?todo :todo/toggle {:at ?at}) :name :audit/toggle
  ({:todo ?todo :at ?at} entity/from ?entry)
  (assert (cfg:audit :audit/entry* ?entry))
  (assert (?entry :audit/item ?todo)))
```

- The cause is a claim in the channel: it holds one round, is not
  retained and does not replicate. Each effect is its own `induce`,
  stored with its name and its trigger as facts, so the audit is removed
  by a retraction that finds it by its head signature and narrows by its
  `:name` (the maintainer, 2026-12-14, Q23; `:name` a built-in relation
  on the effect's entity, R40; the retraction by premises is not
  built). Two effects under one name are
  removed together (Q8, "adds").
- On the third replica, an assertion of `:todo/toggle` is accepted and
  writes nothing until an effect arrives; the dispatch never loads an
  effect whose trigger is not asserted (fact, `induce.rs` module doc,
  lines 1 and 9 to 13), and the maintainer: "if no one asserts that
  relation effect will have nothing to do and will have no overhead".
- The audit is triggered by an instant, so it runs only on the replica
  where the toggle was asserted. A fourth document could audit
  `:todo/done` instead, a retained claim, and that effect runs wherever
  the persisted fact arrives.

#### F as written on 2026-12-13, superseded 2026-12-14

*Kept as history: the cause was a claim named with `!`, and the writes
were `!` mentions.*

```clj
; base document: :todo/toggle! is claimed, and its `!` says it is not retained
(claim (entity :todo/toggle! {:at float}))

; status document: what asserting a toggle does
(effect (?todo :todo/toggle! {})
  :name :todo/toggle-status
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?todo :todo/done! ?next :in ?layer))

; audit document
(effect (?todo :todo/toggle! {:at ?at})
  :name :audit/toggle
  ({:todo ?todo :at ?at} entity/from ?entry)
  (cfg:audit :audit/entry*! ?entry)
  (?entry :audit/item! ?todo))
```

- The cause is the relation `:todo/toggle!`, claimed once, not retained. Each effect
  is its own rule, named, and revoked by its name as in E (the spelling
  open, Q7). Retracting the declaration makes both dormant (Q9).
- As in B, the subject is the todo, so the audit derives its entry from
  a time in the payload.
- Revised 2026-12-13: the status document wrote the toggle through a
  second effect on `:todo/status`, a write side for a concept, which the
  maintainer did not propose. It now asserts `:todo/done` into the
  editing layer itself; the claim's built-in effect persists it. A
  fourth document could attach an audit triggered by `:todo/done!`,
  seeing every local assertion of it, or by `:todo/done`, seeing it
  hold whoever wrote it.
- On the third replica, an assertion of `:todo/toggle!` is accepted and
  persists nothing, as in E: its claim says it is not retained, and no
  effect is installed there yet. Q22, as narrowed, refuses only a `!` on
  a concept's relation, so this stays accepted.

### What the case shows

Every approach decomposes, because each compiles an effect to its own
rule. None needs `update` to do so. What decomposition asks of the
system is not a new effect form. It asks for three things:

- a cause stored as data, so it exists alone and can be retracted;
- an effect's name stored, so one effect can be revoked;
- a query from a cause to its effects.

## Does `update` still earn its place?

Once the cause is declared apart, an `update` is one effect, written
trigger first. Set against today's `(assert FACT (_ :cmd {…})
premise…)`, what is left is:

- **Several effects, assert and retract mixed, in one firing.** Today's
  `induce` written out does this already, as `haiku-list.clj`'s move
  does. `assert*` and `retract*` cannot mix. The layered todo never mixes
  them in one rule, and the drag's cleanup is all retractions.
- **The trigger written first.** This is readability. In the fixture,
  every rule writes its command as its first premise already.
- **The one-shot top-level `assert`.** This comes from retiring the
  premised form (Q1), not from `update`. With `update`, every effect has
  a spelled form once the premised `assert` goes. Without it, the
  premised `assert` stays the effect form, and a standing reaction keeps
  its meaning too.
- **The subject-shaped action.** This is a property of the cause and the
  send, declared by `command`, and an `assert` premise reads it as well
  as an `update` head does.

So the gain is now small. The measured duplication, the drag's cleanup,
is removed by retraction by pattern (E), with no `update`. The
problem's other parts, removing by name, refusing at the check and the
cause standing alone, are storage and check work that `update` does not
provide. `update` remains a cheap macro: it could be added later, as a
spelling, if retiring the premised `assert` (Q1) is chosen and effects
need a form of their own.

F changes this answer in one respect. Its form is B's `update` with the
writes marked by `!`, so for commands it adds what `update` adds, and no
more. What it adds beyond that is a meaning for a write to any relation:
a write to a concept is interpreted by the concept's effects, by the
same mechanism as a send, and a standing reaction is an effect on a
claim. That is the reason to take a form at all, if one is taken
([read and write](read-and-write.md)).

Revised 2026-12-13 after the correction of F's scope: a write to a
concept is not part of F (the maintainer did not propose it). What F
adds beyond `update`, as corrected, is one meaning for `!` (an
assertion of the relation that holds one round, which a claim's
built-in effect persists; the maintainer's answer to Q18's core) and
effects triggered by any relation, stored state included,
which the queue needs ([read and write](read-and-write.md#effects-triggered-by-stored-state-the-queue)).

Revised 2026-12-14 with the direction. `effect` is now B's `update`
under another word: one relation as trigger, premises in the body, the
writes `(assert …)` and `(retract …)` among them (Q5 answered "body").
`!` is no longer part of it. What F adds over E is then the form itself,
a prelude macro like `concept` (macros are data, stored and synced: R33
in `design/notation-requirements.md` on branch
`origin/docs/notation-requirements`), and the claim in the channel in
place of `command`. The storage work (a stored name, retraction by
pattern, dormancy) is E's and is what the engine must build.
