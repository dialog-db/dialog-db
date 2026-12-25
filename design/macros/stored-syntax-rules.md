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

## What this does not depend on

He is considering that a claim be a shortcut for a concept and an effect, so
that a premise refers to something open and not to one relation. Not decided.
Storing, the entity, syncing, `dialog.rule/operator` and setting aside do not
ask what a premise's relation resolves to. **Two things do:** the relations of
an author's own under `derives` and `reads`, and the conversion that puts a
relation in place of the name written. Each is worked out in one function
(`SyntaxRule::of` and the conversion's resolver), from the value alone. A change
there moves the entities of the rules that name a relation of their author's,
and no other rule.

## Calls

1. **The same attribute as every rule, `dialog.rule/source`. [mine]** A value
   that is a composite under a `deduce:` entity is a definition; bytes are a
   rule body as before. This is what the plan on #1613 stores after the switch.
   Not taken: a family of attributes for rules about syntax, which he ruled out
   ("I do not think we should make custom forms for the syntax rules").
2. **The version stands in the value, `:version "1"`, and in the entity.** Both
   are his; the key and its spelling were confirmed on 12-24.
3. **A version counts the newest construct a rule uses. [mine, provisional]**
   With him on a card. It stands in one function, `Definition::version`. Not
   taken: one number for the whole grammar, which renames every rule each time.
4. **A number is stored as written, `4`.** How a number seen through a claim's
   type is stored is open again: he rejected `(integer 4)` and the typed
   variable tied by `=` (2026-12-25, 09:57Z). Nothing here depends on it.
5. **The grammar gains a set and `... SHAPE`, under a quasiquote alone. [mine]**
   #1669 lets `...` stand only last and before a variable, and has no set. Most
   rules about syntax write `#{…}` in what they conclude. In a list `...` and
   what follows are two items, as #1669 has them; in a set, which has no order,
   they are one member, `(... SHAPE)`. A list in a set that says `...` and
   nothing else would be read as that, and is refused. Not taken: the one-node
   form everywhere, which would change values #1669 already writes.
6. **Variables inside a set are numbered by colour, not by place. [mine]** The
   place of a member among others rests on the names in it, so its step in a
   path is the reference of the member with each variable blanked. Members that
   differ in their variables alone share a place, and the search of #1696 tells
   them apart. No value without a set changes.
7. **A name in an expansion is stored as written. [mine]** `:app/greeting` in
   the template is resolved where the form is used, as it is today for a rule
   in the same text. A relation the rule itself reads or concludes is resolved
   when the rule is stored. Not taken: resolving inside the template, which
   would need the template's meaning before it is compiled.
8. **No index of the relations of syntax. [mine]** Every such rule concludes one
   of them, so `on:dialog.syntax/expansion` would find them all. The cost: a
   question "which rules conclude an expansion" is a scan of `operator`.
9. **A rule is found by operator, then to a fixpoint: [mine]** for each relation
   a rule concludes, the rules that conclude it and the rules that read it; for
   each it reads, the rules that conclude it. The spike did not look up the
   readers, so it missed a rule with no pattern of its own that turns a relation
   into an expansion.
10. **A rule for an operator with no namespace is refused at the commit, and a
    peer's is set aside** (specification 001).
11. **What cannot be read is set aside, but for a newer version. [mine]** What
    does not decode, is not canonical, or is not what its entity names is no
    rule on any replica, so leaving it out converges. One of a newer version is
    a rule a newer replica applies, so forms of its operator are refused here
    until this replica can read it, and every other form compiles. Not taken:
    setting it aside too, by which two releases compile one form two ways. The
    cost: a peer that can write can stop one operator, which it can also do with
    a rule that disagrees.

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
