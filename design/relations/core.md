# The core form and the forms defined over it (draft)

2026-12-04. The maintainer: "I want us to define core form of the rule
and then define macro that would expand into it". This is a draft by
the supervising session. What is decided is marked; the rest is
proposed. What it assumes of the macro system is being checked by
running it on `feat/notation-poc`, and is marked **unverified** until
then.

## What exists today

On the notation branch the primitive is `rule`: its first part is its
head and the rest are premises. A bare head is derived; `(assert h)`,
`(retract h)` and `(report h)` are the other heads; a rule has one
head. Every other form is a rule about syntax, kept in
`rust/dialog-notation/src/prelude.clj`:

    (rule (syntax (rule (report ?head) ?premise ... ?more))
      (expand (select ?head ?premise ... ?more)))

`(expand pattern)` holds of the form being expanded and `(syntax
template)` is what it becomes. A variable only the template names is
fresh at each place it is expanded.

## The core form: two shapes proposed

The maintainer's first, a set for each kind of effect:

    (do {:when    #{premise…}
         :deduce  #{fact…}
         :assert  #{fact…}
         :retract #{fact…}})

His second: "not have individual sets but instead have effect set and
conditional `when` set":

    (do {:when   #{premise…}
         :effect #{(deduce fact) (assert fact) (retract fact) …}})

The supervising session prefers the second, an opinion. The kinds of
effect are already more than three: today's heads include `report`,
what a `select` answers, and `syntax` and `warning`, what a macro
concludes. With an effect set each is one more word inside it, and a
macro is itself a `do`. With a set a kind, each is one more key.

## What a `do` means

A *match* is a binding of the variables in `:when` under which every
premise holds. A `do` with no `:when` has one match, which binds
nothing.

- `(deduce f)`: for every match, `f` holds, for as long as the match
  does. It is never stored.
- `(assert f)`: when a match comes to hold, `f` is written. Whether it
  is kept or transient is its relation's `claim`.
- `(retract f)`: when a match comes to hold, `f` is taken back.
- The assertions and retractions of one match land in one commit.

Any other key of the map is a fact about the definition: `:name`,
`:description`, and a library's own, which carry a namespace. They are
not part of what the definition is (decided, 2026-12-04). What it is,
is its `:when` and its effects, as sets: the order they are written in
does not matter.

## What makes a `do` well formed

1. It has at least one effect.
2. Every variable in an effect is bound by `:when` (the maintainer:
   "no parameter is required to find matches"). So with no `:when` the
   effects hold no variables, and an `assert` there is plain data.
3. A variable `:when` binds with `(option ?x)` or `(distinct ?x)` is
   written the same way in an effect (decided, 2026-12-04).
4. `assert` and `retract` are of relations a `claim` declares. `deduce`
   is of a relation no `claim` declares. A relation is stored or
   derived, never both.
5. A premise is a read of a fact, an application of a formula such as
   `({…} entity/from ?e)` or `(?a = b)`, or `(unless premise…)`.

## What stays a base form beside `do`

- `claim` (the maintainer: "I think `claim` would need to be base form
  though").
- The two directives of a macro, `(expand pattern)` as a premise and
  `(syntax template)` as an effect.
- A fact with several relations, `(?t :todo/title ?x :todo/status
  :todo)`, read as one fact a relation. Proposed as the reader's work
  and not a macro's.

## The forms, each as what it expands to

Each line `written => core` stands for a `do` whose `:when` is
`(expand written)` and whose effect is `(syntax core)`. `... ?ps` is
the rest of the parts. **Unverified**: that `... ?ps` matches no parts
as well as some, and that a template can place a rest inside a set.

    (deduce   ?h ... ?ps)     =>  (do {:effect #{(deduce ?h)}  :when #{... ?ps}})
    (assert   ?h ... ?ps)     =>  (do {:effect #{(assert ?h)}  :when #{... ?ps}})
    (retract  ?h ... ?ps)     =>  (do {:effect #{(retract ?h)} :when #{... ?ps}})

The starred forms take their heads in a list. Each head is wrapped in
the effect's word, which a template cannot do to a rest in one step, so
they are defined by taking one head off at a time. **Unverified**: that
a rule about syntax can do so.

    (assert*  [... ?hs] ... ?ps)  =>  (do {:effect #{(assert h) for each h of ?hs} :when #{... ?ps}})
    (retract* [... ?hs] ... ?ps)  =>  likewise with retract
    (deduce*  [... ?hs] ... ?ps)  =>  likewise with deduce

    (concept ?h ... ?ps)      =>  (deduce ?h ... ?ps)

As written here `concept` and `deduce` are one form under two words.

    (view (?s ?name {?display ?markup}) ... ?ps)
      =>  (do {:effect #{(deduce (?s ?name {?display ?m}))}
               :when   #{... ?ps (?m = ?markup)}})

`?m` is the template's own, so it is fresh in each view.

## What this does not yet give

1. **Attributes written after the head.** `(assert ?h :name :todo/add
   (p1) (p2))` has to become `{:name :todo/add :effect … :when …}`. A
   pattern has to tell a keyword from a premise to know where the pairs
   stop. **Unverified** whether a rule about syntax can.
2. **A second view replacing the first.** The expansion above makes
   two views of one name and display two derivations, both standing.
   Nothing in it replaces. The one candidate already decided is `:name`
   ("names are unique"), if a second definition of one name replaces
   the first; then `view` would also have to make a name from its
   relation and display. Not decided.
3. **Repeats in markup.** A premise binds the many with `(distinct
   ?todo)` and the markup places them with `... ?todo`. The macro adds
   neither; the author writes both. What `=` does with markup, and the
   order `...` places things in, are the engine's and not a macro's.
4. **Asking.** `(select …)` is today a rule whose head is `(report
   h)`. With an effect set it is `(do {:effect #{(report h)} :when
   #{…}})`. With a set a kind it needs a fifth key.
5. **What `deduce` may collect and what may read it.** Today a query
   collects and is read by nothing but a `select` or another query, and
   a concept does neither. One `deduce` for both leaves that rule to be
   stated.

## What running it showed

A worker ran each assumption on `feat/notation-poc` at `7aea9d73`, in
scratch tests that are not committed (`rust/dialog-notation/tests/
scratch_macros.rs` in its worktree; `cargo test -p dialog-notation
--test scratch_macros -- --nocapture --test-threads=1`). This replaces
every "unverified" above.

**The core form can be had today with no change to Rust**, as rules
about syntax over the existing `rule`, in the shape with a key a kind
and with vectors for sets. A document with two concepts, a command, a
form asserting two facts on the command, a derived relation and three
selects installed with no diagnostics and answered as meant. The rules
as run:

    (rule (syntax (all ... (assert ?a))) (expand (asserting [... ?a])))
    (rule (syntax (all ... (retract ?r))) (expand (retracting [... ?r])))
    (rule (syntax (all ... ?d)) (expand (deducing [... ?d])))
    (rule (syntax (all (all ... (assert ?a)) (all ... (retract ?r))))
      (expand (asserting-retracting [... ?a] [... ?r])))

    (rule (syntax (rule (asserting [... ?a]) ... ?w))
      (expand (do assert: [... ?a] when: [... ?w])))
    (rule (syntax (rule (retracting [... ?r]) ... ?w))
      (expand (do retract: [... ?r] when: [... ?w])))
    (rule (syntax (rule (deducing [... ?d]) ... ?w))
      (expand (do deduce: [... ?d] when: [... ?w])))
    (rule (syntax (rule (asserting-retracting [... ?a] [... ?r]) ... ?w))
      (expand (do assert: [... ?a] retract: [... ?r] when: [... ?w])))

    (rule (syntax (do assert: [... ?h] when: [... ?p]))
      (expand (asserts [... ?h] ... ?p)))
    (rule (syntax (do retract: [... ?h] when: [... ?p]))
      (expand (retracts [... ?h] ... ?p)))
    (rule (syntax (do deduce: [?h] when: [... ?p]))
      (expand (deduce ?h ... ?p)))
    (rule (syntax (do deduce: [... ?h] when: [... ?p]))
      (expand (deduces [... ?h] ... ?p)))

`(do {:assert […] :when […]})` and `(do assert: […] when: […])` are the
same tree to the parser, with the keys in any order.

| assumed | found |
|---|---|
| `... ?ps` matches no parts as well as some | It does. `?first ... ?more` needs one. |
| a template places a rest inside a set | No. `#{a b}` parses, as a map whose keys are all the empty name, and a rule about syntax can neither take one apart nor build one. A pattern `#{?p ?q}` matches and binds both variables to the first member, losing the second with no diagnostic. Vectors work in both directions. |
| a starred form takes heads off one at a time | Not needed: `(all ... (assert ?a))` wraps each member of a rest. |
| a pattern can tell a keyword from a premise | No formula tests what a part is. A keyword written out in the pattern, `(m ?h :name ?n ... ?p)`, is matched, and a rule can peel one such pair a step. So the runtime's own attributes can be peeled, each by its own rule; a library's cannot. |
| a key may be left out of the map | Only by a definition for each combination of keys. |
| a template's own variable is fresh at each place | It is. |

Three more things it met:

- A name may not hold `*`: `assert*` is refused as a macro's name
  today. `assert`, `retract`, `rule` and `concept` are the notation's
  own words and cannot be defined again.
- A rule has one head. A head written `(all (assert a) (retract b))`
  is refused, "a rule has one head, so write a rule for each"; the
  crate's test of it is a test of the refusal. A macro that expands to
  `(all …)` in a head's place is taken, and becomes a rule for each.
  So a `do` that asserts and retracts is two rules over the same
  premises today. Whether both land in one commit was not tested.
- Only the first `...` in a run of a template splices, which is why
  the mixed case nests `(all (all …) (all …))`.

The supervising session had written on 2026-12-04 that the branch has
`(rule (all (assert A) (retract B)) …)` for doing both in one rule.
That was a misreading of the refusal's test, and is withdrawn.

## What the macro system would need for the forms as proposed

1. Set patterns and templates that take and build `#{... ?r}`, or the
   core form written with vectors.
2. A key left out of a map pattern, with nothing in its place. The
   shape with one effect set needs less of this: `:effect` and `:when`
   are two keys, where a key a kind is four and their combinations.
   Not run in that shape.
3. A test of what a part is (keyword, application, vector), for a
   library's attributes after a head.
4. `*` in a name.
5. More than one `...` in a run of a template.

## The gaps closed, on a branch

Branch `feat/notation-core-form`, four commits from `feat/notation-poc`
at `7aea9d73`, head `bb299c75`, pushed, no pull request. `dialog-
notation` only; nothing a replica stores changes. The supervising
session read the set matching and ran `tests/core_form.rs` and
`tests/canonical.rs`: all pass.

| needed | now |
|---|---|
| sets in patterns and templates | `#{... ?r}` and `#{?a ... ?r}` match and build. `#{?p ?q}` takes two members. A set a template builds is sorted by the bytes its members are kept as, which is the order the definition's hash already used, and has each member once. |
| a key left out | A key whose pattern is a rest alone, `:when #{... ?w}`, matches an absent key as empty. `... ?rest` in a map pattern takes the keys it does not name, and a template's map takes them back. |
| a test of what a part is | `(:keyword ?k)`, `(:application ?a)`, `(:vector ?v)`, `(:set ?s)`, `(:map ?m)`, `(:variable ?x)` as premises of a rule about syntax. |
| `*` in a name | A macro's name may end with one `*`. A concept's may not. |
| more than one `...` in a run | Done for templates. |

The core form in the effect-set shape, as the fixture has it
(`rust/dialog-notation/tests/fixtures/core-form.clj`):

    (rule (syntax ?fact)
      (expand (deduce ?fact)))

    (rule (syntax (all ... ?effect))
      (expand (effects #{... ?effect})))

    (rule (syntax (rule (effects #{... ?effect}) ... ?premise))
      (expand (do {:effect #{... ?effect} :when #{... ?premise} ... _})))

    (rule (syntax (keyed {?key ?value ... ?keys} ?effects ... ?rest))
      (expand (keyed {... ?keys} ?effects ?key ?value ... ?rest))
      (:keyword ?key))
    (rule (syntax (do {:effect ?effects :when #{?first ... ?more} ... ?keys}))
      (expand (keyed {... ?keys} ?effects ?first ... ?more))
      (:application ?first))
    (rule (syntax (do {:effect ?effects ... ?keys}))
      (expand (keyed {... ?keys} ?effects)))

    (rule (syntax (keyed {} #{... (assert ?fact)} ... ?rest))
      (expand (assert* #{... ?fact} ... ?rest)))
    (rule (syntax (keyed {} #{... (retract ?fact)} ... ?rest))
      (expand (retract* #{... ?fact} ... ?rest)))
    (rule (syntax (keyed {} #{... (deduce ?fact)} ... ?rest))
      (expand (deduce* #{... ?fact} ... ?rest)))
    (rule (syntax (keyed {} #{(deduce ?fact)} ?next ... ?rest))
      (expand (deduce ?fact ?next ... ?rest)))

Ten rules about syntax in this shape, nine with a key a kind
(`core-form-keys.clj`); the one more is `(deduce f)` becoming its
fact. A document using them ran on a branch in both shapes.

An assertion and a retraction of one match land in one commit: the
branch's edition goes up by one.

## What is still not there

These are not the macro system's; they are what a `do` expands to.

1. **A `do` is not one stored definition.** Each effect becomes a
   primitive rule of its own over the same premises, because a rule
   has one head. So a `do` with three effects is three stored rules,
   and naming it, replacing it or retracting it is not one act.
2. **The other keys go nowhere.** The fixture's `do` matches `:name`
   and a library's keys and drops them, `... _`: a primitive rule has
   no place for facts about itself.
3. **Today's fact syntax.** The forms were run over `(xyz.item/name of:
   ?i is: ?n)` facts. `(subject :relation value)` and `claim` are not
   on any branch.
4. **A set as written is not put in order.** A template's set and a
   pattern's match are; two sets an author writes in different orders
   are one for the definition's hash and not for the tree's own
   equality.
5. **Set matching tries members in turn.** With several fixed patterns
   in one set it is a search; fine for the sizes a macro has.
