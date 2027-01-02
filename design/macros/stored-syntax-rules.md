# Rules about syntax, stored and synced

2026-12-25, branch `claude/project-thread-5mnftx`. For review while the build
goes on. The maintainer asked for this now: "it is pretty fundamental to the
whole thing so can we please stop deferring this". Calls marked **[mine]** are
this session's, taken while he was away, each with what was not taken. The
decisions this rests on are in `design-clauses.md` and
`design/specification/001-*` on `claude/spec-001-inner-forms`.

## The slice

A rule about syntax is committed on one replica, pushed, and pulled by a second
that holds none of the blocks. The second compiles a form: it finds the rules
of the form's operator, reads those and no others, and expands the form as the
first replica would.

## Which dependencies are real

The order of work on #1189 puts this last, after the stack is on integration
(#1409) and after the 0.6 side's switch (#1613, #1630).

| Said to come first | Real? |
|---|---|
| The switch of every rule to the new form (#1630, the sixth part of #1613) | **No.** A rule about syntax was never stored before, so it has nothing to migrate. It can be the first kind of rule stored in the new form |
| The type `Definition`, its reader and writer (#1669), its canonical value (#1696) | **Yes.** They are in draft and pushed; this builds on `5f45b209c` |
| Lowering a `Definition` for the engine (#1663) | **No**, for a rule about syntax: the notation's driver takes the rule as syntax and lowers it |
| The notation making a `Definition` of every rule (#1664) | **In part.** A rule about syntax uses a small part of the grammar, and the conversion here covers that part |
| The stack on integration (#1409) | **Only to run a form through the rule**, since the driver and `Definition` stand on two bases. Storing, syncing, finding and setting aside do not need it |
| The meaning of patterns (#1659, #1685) | **No**, for what is stored: a pattern is stored as written. Yes, for what may be accepted |

One real gap stays: a rule that joins two rules about syntax and names no
relation of syntax itself, `(?f :app/b* ?x)` of `(?f :app/a* ?x)`, cannot be
told from an ordinary rule by what it says. Until #1630 it is refused here with
an error of its own.

## What is stored

```clj
; deduce:1:‹reference of the value below›
(deduce
  {:version "1"
   :when    #{(_ claim/one  {:the :dialog.syntax/form :of ?0 :is `(app/greet ?1 ?2)})}
   :assert  #{(_ claim/many {:the :dialog.syntax/expansion :of ?0
                             :is `(assert (?1 :app/greeting ?2))})}})
```

| Attribute | Value | One for each |
|---|---|---|
| `dialog.rule/source` | the value above, a composite | rule |
| `dialog.rule/operator` | `operator:app/greet` | operator a pattern that must hold names |
| `dialog.rule/derives` | `on:app.do/assert` | relation of its author's it concludes |
| `dialog.rule/reads` | `on:app.do/effect` | relation of its author's it reads |

`derives` and `reads` are the indexes every rule has. `operator` is new.

## A claim is closed

Decided 2026-12-25: a name resolves to one relation. So the relation a premise
names is known when the rule is stored, and it stands in the value.

## Calls

1. **The same attribute as every rule, `dialog.rule/source`. [mine]** A value
   that is a composite under a `deduce:` entity is a definition; bytes are a
   rule body as before. This is what the plan on #1613 stores after the switch.
   Not taken: a family of attributes for rules about syntax, which he ruled out
   ("I do not think we should make custom forms for the syntax rules").
2. **The version stands in the value, `:version "1"`, and in the entity.** Both
   are his; the key and its spelling were confirmed on 12-24.
3. **A version counts the newest construct a rule uses.** Confirmed by him on
   2026-12-26 ("Exactly").
   So only a rule that uses an addition gets the higher number. It stands in one
   function, `Definition::version`. Not taken: one number for the whole grammar,
   which renames every rule each time.
4. **A written number carries its lens, `(integer 4)`.** Agreed by him on
   2026-12-25: the stored rule keeps the relation and not the claim, so the
   number has to say how it is meant. An author still writes `4`. **Not built
   here:** it needs a term `(TYPE CONSTANT)` in the grammar of #1669, which has
   `(TYPE ?0)` alone and belongs to the 0.6 side.
5. **The grammar gains a set and `... SHAPE`, under a quasiquote alone. [mine]**
   #1669 lets `...` stand only last and before a variable, and has no set. Most
   rules about syntax write `#{…}` in what they conclude. In a list `...` and
   what follows are two items, as #1669 has them; in a set, which has no order,
   they are one member, `(... SHAPE)`. A list in a set that says `...` and
   nothing else would be read as that, and is refused. Not taken: the one-node
   form everywhere, which would change values #1669 already writes.
6. **Variables inside a set are numbered by what they stand beside. [mine]** A
   member of a set that holds a variable is given a place of its own in the
   graph #1696 numbers, and so is the premise that holds the set. Both are left
   out of the final numbers. No value without such a set changes.
7. **A name in an expansion is stored as written, with what its author's claim
   says of it beside it.** `:app/greeting` in the template stays in the
   template, and the rule's `:names` keeps the relation, whether it is of many
   values and the type. A name the author claims nowhere has no entry and is
   resolved where the form is used. How, and what was not taken, is in
   `template-names.md`.
8. **The relations of syntax a rule reads are indexed, the ones it concludes are
   not. [mine]** A rule that reads `:syntax-expansion` and names no operator is
   found by that read alone, so it is looked up with every form.
9. **A rule is found by operator, then to a fixpoint: [mine]** for each relation
   a rule concludes, the rules that conclude it and the rules that read it; for
   each it reads, the rules that conclude it. The spike did not look up the
   readers, so it missed a rule with no pattern of its own that turns a relation
   into an expansion.
10. **A rule for an operator of Dialog's own is refused at the commit, and a
    peer's is set aside.** One with no namespace is such an operator
    (specification 001), and so is one under `dialog/`, which the first is short
    for **[his, 2026-12-26]**: "reserving un-namespaced and dialog namespaced
    names for dialog and make user land use others". This replaces seven
    namespaces that were reserved (`claim/`, `math/`, `view/` and others).
    `view/html` is a library's name by the same rule ("a library like any other
    third party library") and stays refused all the same while it is not a rule
    **[mine]**: a review stored a rule for it, and every view of every document of
    the space was gone with nothing said. A word a host registers a display for
    (`view/tui`) is left to that host, and is open everywhere else **[mine]**. No
    rule is looked up for any of these.
11. **What cannot be read is set aside, a newer version too.
    [his, 2026-12-25 20:39Z]** Every other rule keeps working, and the operator's rules that this
    release can read still apply. `SyntaxRules::unread` says which rules an
    operator leads to that were set aside, so a compile can warn. The cost: two
    releases can compile one form two ways. The alternative is to refuse the
    forms of that operator until the replica is upgraded, by which a peer that
    can write can stop an operator.
12. **Of rules that are bad only together, the newest is set aside. [mine]**
    Such are a cycle of relations of authors' own through an `unless` or a fold,
    and a rule that reads, under an `unless`, by a pattern or into a fold, what
    a rule with a fold concludes, which the driver cannot evaluate yet. The
    newest is the one installed last, by the order `Installed` gives rules over
    data, so replicas that hold the same rules agree, and a rule that worked
    keeps working. An author's commit that would set its own rule aside is
    refused. Not taken: setting aside every rule of the cycle, as this first
    did. A peer could then turn off a rule that worked by writing one more.
    A rule is as old as the first of the claims that store it and still stand
    **[mine]**, so one saved again is as old as it was. A commit that saves a rule
    the branch holds writes its claim again all the same, as it does for every
    other rule (#2165): a rule withdrawn on one replica while another saves it
    again stands whole once they sync. Not taken: writing no claim of a rule the
    branch holds, as this first did. The withdrawal then took the body and left
    what was written beside it. A document applied again says nothing new, so it
    saves none of the rules that are stored (#2368), and there the withdrawal
    holds.
13. **A peer's rule is bounded. [mine]** 64 KiB for the value, and the bound on
    work that #1696 sets for the numbering.
14. **A rule only the driver refuses is set aside at the compile. [mine]**
    `stored` asks the driver before it makes a rule, so an author of the notation
    is refused at the check. The repository does not depend on the notation, so a
    `SyntaxRule` made from a value by hand is committed after the checks of its
    form and its relations alone, and a peer's arrives after none.
    `expand_stored` asks the driver of each rule by itself, leaves out what it
    refuses, and names it in `Compiled::unread`. Of rules the driver accepts alone
    and refuses beside each other it takes the older, as call 12 does: two rules
    that give a relation on a loop two types are such a pair. Not taken: the driver's checks
    copied into the repository, two lists that would drift apart.
15. **`:a` and `"a"` are one key where a rule is stored, and it is the name.
    [mine]** The driver tells them apart: a struct with the key `:a` is not one
    with the key `"a"`. The stored form writes both
    as text. A key of text that could be a name is refused when the rule is
    stored. Not taken: a name kept as a symbol, which #1669 keeps for words of
    the grammar.
16. **Every check of a document takes the branch it is for. [his, 2026-12-25]**
    `check`, `check_trees` and `check_forms` read the stored rules a text's forms
    lead to, and are waited on. A caller with no branch writes
    `StoredRules::None`; there is no default. This was a call beside `check`
    until he chose "Yes, now" over waiting for the old expander to go. A form of
    an operator with a namespace of an author's is asked about even where no rule
    takes it, since what a word stands for is known only by asking. A text with
    none, a page's send above all, asks nothing. A rule of the document is looked
    up with the first of these, for its age. A document's own rule that cannot be
    stored or used beside the stored ones, or that the driver does not read, is
    refused at its form, and is no error of the call. A stored rule that takes no
    part is a warning at each form that leads to it. Not taken: loading every
    stored rule into the `Analyzer`, which a partial replica would have to fetch
    whole. The compiler under the three stays as it was, private to the crate and
    open to its tests (`compiler`, under the feature `inspect`), which is what the
    tests of core forms call.

17. **A rule is told by the entity it is stored under, everywhere. [the lead's]**
    A warning, an origin, an approval and `Rules::told` give that one entity,
    whether the rule is stored or not. It was the entity of the ordinary rule the
    driver lowers a rule to, so a release that lowers one another way would have
    undone every approval, which is a fact that syncs. A rule that has no stored
    form is told by a reference of how it is written (`rule:…`). Where a later
    release stores such a rule, its entity changes and its approvals lapse: the
    warning is given again, with the approval to write. Nothing expands
    otherwise, and `check` accepts no such rule, so only approvals taken from
    a text checked with `check_written` can lapse. Not taken: keeping both names for such
    a rule, which every reader of approvals would have to look up.

## What the review will test, answered first

Asked by the review thread. The tests are in
`dialog-repository/src/repository/branch/syntax_rule_tests.rs`, its `sync.rs`, and
`dialog-notation/tests/syntax_rules_synced.rs`.

- **A peer's rule that does not read, or names a relation kept for the
  driver.** Set aside and listed under `dialog.rule/invalid`, with the reason.
  Forms compile without it. The commit refuses the same rule from an author.
- **Two replicas compile one text while holding different rules.** They may
  differ until they sync, as two replicas answer a query differently. What is
  held: at one revision both use the same rules or fail, since every rule is
  read from the tree at that revision and nothing is taken from what a replica
  happens to hold. What this does not give: a replica that never pulled a
  rule cannot know that it is missing.
- **A partial replica lacks a block.** Lacking a block is not lacking a rule.
  The read fetches it, and where it cannot, the compile fails with the read's
  error and expands nothing.
- **A peer wrote an index and no rule, or a rule and no index.** The first is
  set aside, on every replica at that revision alike. The second is found by no
  lookup. `dialog.rule/invalid` lists it, since that report reads every rule.
- **Round trips on a cold replica.** At most `2 × levels - 1`, for a tree of so
  many levels: down it to the operator index, then down it again to the rules
  the index lists, which are not known before. The two ways share the root, and
  may share more. Several rules of one operator cost what one does. Each further
  step through a relation of an author's costs `2 × (levels - 1)` at most.
  Measured: with 30, 300 and 1500 other rules the tree has two levels and one
  operator costs three round trips and three blocks. With 5000 it has three
  levels and costs five. An earlier version of this note said three, whatever
  the size. That was the two-level tree and no bound: it grows with the tree, as
  the logarithm of what the branch holds, its facts too and not its rules alone.
  The rule kept in the index beside its entity would save the second way: see
  the first load below. Held by
  `it_fetches_the_rules_of_an_operator_on_a_replica_that_holds_none`.
- **The first load, against 0.5.** Irakli's bar (2026-12-25): the first load
  is to be no worse than in 0.5, and nothing over-engineered for it. 0.5 has
  no document check, so it is the queries alone there, and in 0.6 a check that
  looks up a stored rule and then the same queries, on a cold replica of the
  same space. 1000 and 8000 cards, 135 and 1500 other rules, 30 and 300 rules
  about syntax, 100 Mbps with 30 ms of latency and 50 ms to authorize. A chain
  is a form whose expansion three more stored rules expand in turn. "Copy" is a
  trial that kept each rule in the index too, once for each operator and
  relation it is found by. It was taken out again.

  | Round trips | 0.5 | 0.6 | 0.6 with the copy |
  |---|---|---|---|
  | Every card, by its concept | 10 to 11 | 7 to 8 | 7 to 8 |
  | Open cards, which a rule concludes | 11 to 22 | 9 to 21 | 10 to 21 |
  | Every card, after a chain | 10 to 11 | 7 to 10 | 7 to 8 |
  | Open cards, after a chain | 11 to 22 | 9 to 23 | 10 to 21 |

  The check alone takes 4 trips, and 3 with the copy. It adds none or one to the
  queries, since they read most of the same blocks: the root, the nodes under it
  and the rules. A form that leads through a relation of its author's adds up to
  two. The trips beyond 0.5 are one, for open cards after a chain beside 1500
  rules, where it is 6% slower (8% at 20 Mbps with 80 ms of latency and 120 ms
  to authorize). With 135 rules, near the 284 concepts and 135 rules of the
  largest space known, none takes more trips than 0.5, and the slowest is 4%
  slower. What an embedder of 0.5 does around these queries was not measured.

  So the copy is not built. It would save nothing on a first load whose macros
  expand to Dialog's own forms, and one or two trips after a chain, for each
  rule stored again under each operator and relation, a check of each copy
  against its rule, since a peer can write either, and a withdrawal of each.
  Irakli picked it on a card before this was measured. Asked again with these
  numbers (2026-12-25): "if could do better without too much added complexity it
  is worth doing as it will ride breaking change with migration. But if that is
  a multiday effort with marginal improvement it's not worth it", tried
  separately, and "if they succeed we integrate otherwise we don't block on
  that". So nothing here waits for it. The programs and numbers are in
  `cold-start/`. Held by `it_loads_a_page_first_in_the_trips_of_0_5`
  (`dialog-soak`), where the load that takes one more is a number of its own.
  Tried since: `cold-start/ahead.md`, which saves these trips and stores nothing
  differently.
- **Round trips of checking a document.** Measured with 300 other rules stored.
  A document whose operators are all Dialog's own: none, held or cold
  (`table.clj` with its views). A form of one operator, held: none. The same on
  a cold replica: three, a block each, the root and a leaf for each of the two
  ways. Of 160 such trees written afresh two had a third level, since a tree's
  shape depends on who wrote it, and cost four. The test allowed three and
  failed on those, so it now allows what the tree's own levels give. Three
  operators at once cost what one does, since those of one step are looked up
  together. What a form expands to can name an operator not asked
  about yet, which is a further step. Two rules that disagree about a form cost
  a lookup of their approvals. Held by
  `it_looks_up_the_forms_of_a_document_together`.
- **A rule withdrawn here and asserted again there.** Its facts are the same
  facts each time, since the entity is made from the value. They are written
  and withdrawn together, in one commit, so they settle as any fact does. A
  replica that still holds the rule writes no new claim of it (call 12), so the
  withdrawal stands when the two sync.
- **Two rules under one entity, one rule under two.** The entity hashes the
  canonical value with each relation resolved, and the numbering does not
  depend on the order of a set's members. The fallback name of a rule told as
  written (origin branch, `3aa3670b`) is never stored and never indexed.
- **The order rules are asked in.** Not settled here. The driver orders by the
  names of relations, so an alias can order them wrongly; a stored rule holds
  resolved relations, which removes the alias from what the driver sees.

## What the grammar learned

Five things authors write that the driver reads and the stored form could not
say. Nothing of version 1 is released, so they are part of it. Once it is, each
such addition is a construct of a newer version: a reader that does not know it
sets that rule aside and warns, and every other rule goes on.

| Written | In the grammar | Size |
| --- | --- | --- |
| `{?key ?value}`, `... {?key ?value}` | a map under a quasiquote may have one entry whose key is a variable, and `...` may stand before such a map. The numbering gives the key a place of its own, so two rules that swap key and value are two | the largest: the shape, reading, writing and numbering |
| `(keyword ?x)`, `(list ?x)`, `(map ?x)` and the rest | a premise of a word and a variable, the word one of nine kinds of node | small |
| `(?f :app.do/part* (distinct ?p))` | `distinct` and `count` where a premise reads a relation, as they stood in a conclusion. Counted among the folds when a cycle is looked for | small |
| `` `(?t :todo/done true :todo/rank 1) `` | a set directly under a quasiquote, which is what a fact of several relations is. `` `#{... ?facts} `` with it | small |
| `(refusal ?part "why" :app/code)` | nothing: it is stored as the fact it is, `(?f :syntax-error* {:at ?part :reason "why" :code :app/code})`. The driver learned the code | small, none of it here |

A form that several rules refuse has a code only where all say the same one.

A test or a comparison of `_` alone, `(keyword _)`, `(_ < 1)` or `(_ = _)`, names no
part of the form and has no answer. A text that writes one is refused at the
rule. One a peer stored is set aside, and said at each form that leads to it.

A rule refused beside the stored ones may be refused for what a stored one says:
that one is then named and quoted, as it is stored. Rules newer than two that
are refused together, and with no part in it, take part as before.

## Not done

- **A written number's lens** (call 4), until the grammar has the term.
- **A claim of a type other than `any`**, and a key such as `:doc` beside the
  body. Each is refused by name when the rule is stored. A layer other than
  `:memory` is refused where the rule is read (`Error::FormLayer`): a form being
  compiled is in no other.
- **A comparison with a tree after `'`**, or with a whole map or set. Refused by
  name.
- **A value after `'` in a relation of the author's own**, `(?f :my/n* '[4 5])`,
  or in a part of it, `[?x '[4 5]]`; and a form after `'` in a value that names
  no variable, `['(a 4) 5]`. A stored constant is quoted as a whole, so the one
  would be read back as the value `[4 5]` and the other as `'[(a 4) 5]`, which
  they do not equal. Refused by name.
- **A name.** A macro's `:name` is held to what a name is and then left out, as an
  ordinary rule's is, which `check` warns of there. What names an ordinary rule is
  `@name`, a fact `dialog.meta/name` about it. A macro does not take `@name` yet,
  so a warning tells a stored one by the relation it concludes and its entity.
- **A cycle through `:syntax-expansion*`** is not looked for. The driver refuses a
  rule that reads that relation, so such a rule is set aside alone.
