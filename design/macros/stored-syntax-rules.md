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
3. **A version counts the newest construct a rule uses. [mine, provisional]**
   So only a rule that uses an addition gets the higher number. It stands in one
   function, `Definition::version`. Not taken: one number for the whole grammar,
   which renames every rule each time.
4. **A written number carries its lens, `(integer 4)`, in what a rule
   concludes.** Agreed by him on 2026-12-25 for writes: the stored rule keeps
   the relation and not the claim, so the number has to say how it is meant. An
   author still writes `4`. For a number in a premise the same form waits for a
   test on the lead's branch. **Not built here:** the grammar still refuses it.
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
7. **A name in an expansion is stored as written. [mine]** `:app/greeting` in
   the template is resolved where the form is used, as it is today for a rule
   in the same text. A relation the rule itself reads or concludes is resolved
   when the rule is stored. Not taken: resolving inside the template, which
   would need the template's meaning before it is compiled.
8. **The relations of syntax a rule reads are indexed, the ones it concludes are
   not. [mine]** A rule that reads `:syntax/expansion` and names no operator is
   found by that read alone, so it is looked up with every form.
9. **A rule is found by operator, then to a fixpoint: [mine]** for each relation
   a rule concludes, the rules that conclude it and the rules that read it; for
   each it reads, the rules that conclude it. The spike did not look up the
   readers, so it missed a rule with no pattern of its own that turns a relation
   into an expansion.
10. **A rule for an operator with no namespace is refused at the commit, and a
    peer's is set aside** (specification 001).
11. **What cannot be read is set aside, a newer version too. [mine, his to
    decide]** Every other rule keeps working, and the operator's rules that this
    release can read still apply. `SyntaxRules::unread` says which rules an
    operator leads to that were set aside, so a compile can warn. The cost: two
    releases can compile one form two ways. The alternative is to refuse the
    forms of that operator until the replica is upgraded, by which a peer that
    can write can stop an operator.
12. **Rules that are bad only together are set aside together. [mine]** A cycle
    of relations of authors' own through an `unless` or a fold takes out every
    rule on it, so replicas that hold the same rules agree. Separately, a rule
    that reads under an `unless`, by a pattern or into a fold what a rule with a
    fold concludes is set aside, since the driver cannot evaluate it yet. An
    author's commit that would cause either is refused.
13. **A peer's rule is bounded. [mine]** 64 KiB for the value, and the bound on
    work that #1696 sets for the numbering.

## What the review will test, answered first

Asked by the review thread. What is said here is the design; the tests that
hold it are named once they exist.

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
- **Round trips on a cold replica.** One lookup for all operators asked for,
  one for all the rules found, then one pair for each further step through a
  relation of an author's. Several rules of one operator cost what one does. A
  lookup goes as deep as the tree. To be measured, not only argued.
- **A rule withdrawn here and asserted again there.** Its facts are the same
  facts each time, since the entity is made from the value. They are written
  and withdrawn together, in one commit, so they settle as any fact does.
- **Two rules under one entity, one rule under two.** The entity hashes the
  canonical value with each relation resolved, and the numbering does not
  depend on the order of a set's members. The fallback name of a rule told as
  written (origin branch, `3aa3670b`) is never stored and never indexed.
- **The order rules are asked in.** Not settled here. The driver orders by the
  names of relations, so an alias can order them wrongly; a stored rule holds
  resolved relations, which removes the alias from what the driver sees.

## Not done

Filled in as the build goes.
