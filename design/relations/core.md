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
