# A rule means different things depending on which other rules a replica read first

- Phase: Design
- State: committed

## Reflective inquiry

- What we know: a rule that reads a member of a concept's value stored a type
  that was inferred from the other rules at hand (issue #1295).
- What we need to know: the four questions at the end of this page.
- Where we are: the approach is decided, and a prototype of the types part runs.
- Where we are going: specification 002 records the approach.

## Description

Three rules show it. K and Y define `:k/p`, and Q reads it:

```clj
; K, where :c/k is declared as a keyword
(concept (?x :k/p* {:m ?v}) (?x :c/k ?v))

; Y, where :c/any is declared as any value
(concept (?x :k/p* {:m ?v}) (?x :c/any ?v))

; Q
(concept (?x :k/q ?v) (?x :k/p* {:m ?v}))
```

When the replica read K, then Q, then Y, the stored Q held the type keyword for
`m`. Q then answered the values of K only. When it read K and Y first, Q held no
type and answered the values of both. The two forms of Q had two identities, so
evaluating Q again after Y stored a second rule, and retracting one left the
other. This was run on revisions 81696e504 and 7119f3b5e.

A separate finding concerns what a replica fetches. A commit of a rule read the
body of every stored rule (pull request #1229). A read could fetch the index
entries of every rule, and the first lookup of a rule asked for every rule body
ahead of need (issue #1305).

## Problem

An author writes one text and gets rules that differ, with other answers,
because the compiler takes types from rules that anyone can add later. A
replica that holds a part of the database fetches rules that its operation does
not concern.

## Approach

Decided by Irakli on 2026-12-23. The words in quotes are his.

1. The types of a rule come from the rule and from claims. "we basically can not
   infer types from anything outside a rule itself and how it uses it in the
   body. I think only exception may be claims".
2. A type is generic until the rule makes it concrete. "it's more like generic
   where from the concept we do actually know value is record with field :m and
   generic value unless something in body cases type to be concrete."
3. The order of reading changes no rule. Of one text that gave two identities:
   "This isn't acceptable". Of types stored from other relations: "we would let
   replicas diverge which is no good".
4. An ambiguous use is refused. "If at compile time relation used is ambiguous we
   can fail to compile stating ambiguity so author can tell which one they
   meant", and "user can disambiguate via e.g (text ?t)" (2026-12-22).
5. A reader of a relation of one value gets the elected value of its type. "I'd
   expect matching value to be returned as opposed to no value which would be
   unexpected behavior".
6. Types let a reader skip definitions. "these knowledge of types may help us
   refile which concepts defining :k/p* relation are worth evaluating vs
   skipping during application based on how values are used".
7. What skipping needs is stored now, and the skipping can follow. "it would be
   nice to do it now because I thin what we'll need to store will differ".
8. An operation does not fetch rules that it does not concern. "dbs replicate
   partially on demand and causing it to replicate all rules would imply moving
   lot of blocks".
9. Tests pin the election, the skipping, and that "unused rules don't get loaded
   or replicated".

A reader that names a value compares it after the election. Irakli agreed to this
on 2026-12-13, for a concept with a constant in its head: a read of
`{:kind :draft}` answers nothing where the published card is the elected one. The
test `an_unstarred_concept_discriminated_by_a_head_constant_elects_then_narrows`
holds it. A type takes part in the election, and a value does not.

## Approaches that were set aside

- Store the types inferred from the other relations at hand. Point 3 rules it
  out.
- Compute the types across rules from what a replica holds, never store them,
  and report a mistake as an error or a warning. The coordinator proposed it, and
  point 1 replaces it.
- Forbid two claims of one name with different types. Irakli raised it on
  2026-12-23: claims "probably should not be able to disagree on type either or we
  won't be able to use them as well". Two replicas that are apart can each declare
  one, so a check cannot prevent it. His decision of 2026-12-14 (R54) covers it:
  such claims are two relations, and an ambiguous use is refused. The coordinator
  said that it would keep R54 for this reason, and Irakli has not answered that
  point.
- Elect the value first and compare its type after. The coordinator proposed it,
  and point 5 decides against it. `main` already elects by type for plain values.

## Questions for Irakli

1. Does a check tell an author who reads the whole value of `:k/p` that it is a
   record with a member `m`? Point 2 suggests it. The stored rule would not hold it.
2. Is a rule that only copies a value between two relations of one name refused as
   ambiguous? Proposed: yes (issue #1271).
3. What are two concepts of one name whose records have different members (issue
   #1272)?
4. Is a rule refused at the commit when it says that it needs a relation and its
   body does not read it? Proposed: yes (issue #1212).

The layout of the stored type (issue #1308) waits for a measurement.

## Files

This page is the only file.

## History

- 2026-12-23: Irakli decided the nine points above, in the session that
  coordinates the 0.6 release.
