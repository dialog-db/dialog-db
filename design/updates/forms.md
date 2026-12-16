# General forms (after milestone 1)

Notes, not decisions. None of this is in milestone 1. The maintainer's words are in `journal.md`, 2026-12-16;
everything below that is not quoted there is the supervisor's reading, to confirm.

## Everything is a relation

The direction: "claims are relation from entity to value, concepts are relations from entity to derived records
and formulas are relations from inputs to outputs". Every read has one shape, subject, relation, value:

| Kind | Example | Subject | Value |
|---|---|---|---|
| Claim | `(?todo :todo/title ?t)` | entity | value |
| Concept | `(?todo :todo/model {:title ?t})` | entity | derived record |
| Formula | `({:of ?x :with ?y} math/sum ?z)` | inputs | output |

Open: whether a formula's inputs are a named record (`{:of ?x :with ?y}`, the record today) or a positional tuple
(`[?x ?y]`, as the maintainer recalled). A named record says which input is which (a difference's minuend, optional
inputs) and has a concept record's shape; a tuple is shorter only for small arithmetic.

## Constraints are not formulas

The maintainer: "constraints like = <= >= aren't the same for me, those are constraints not formulas". They stay as
written: `(?a = ?b)`, `(?a <= ?b)`.

## Sugar is prelude macros, not notation

The maintainer: aliases "ideally ... could actually be expressed and macros in prelude not something notation needs
to support as special case". An expression such as `((+ ?x ?y) = ?z)` expands into the relation form,
`([?x ?y] + ?xy) (?xy = ?z)`, with a fresh variable for the intermediate.

- Fresh variables by hashing ("everything is content addressed"): the name is derived from the subexpression and its
  scope, in a namespace no author can write. Two identical subexpressions then share a variable, which is right for
  a formula with exactly one result and wrong for one with several.
- `unless` over an expression, or over several premises: expand to a helper rule laid for that read, whose head
  carries the variables bound outside the `unless` and whose body is the expanded premises; `unless` negates its one
  premise. This is exact for every formula, including one that can give no result (division by a whole zero), where
  lifting the intermediate out of `unless` is not.
- `?x op ?y` as a whole premise reads as the relation shape (`+` relating `?x` to `?y`), so it can mean an operation
  only inside an expression place.

## Do we need `+`?

The maintainer: "I'm not even sure we need + in first place given math/sum which I assume is same with different
spelling". Checked in the code: it is. The compile turns `+` into `math/sum` (`compile.rs:3189` on the legacy
branch), and likewise the other operators. Correction (supervisor, 2026-12-16 22:15): an earlier version of this note said the check types `+` and `math/sum`
on two separate paths and that this is why the two spellings answered differently. The legacy worker found otherwise
in round 6: the check lowers infix to the by-name formula before typing it (`phase/view.rs`, `spelled_arithmetic`),
and across the sweeps 0 rows differ in outcome; 484 differ only in the message, which quotes each spelling as
written. The case for one spelling stands on the maintainer's decision, not on that claim.

## Not in milestone 1

Milestone 1 keeps today's spellings and refuses nested arithmetic under `unless` with a message naming the rewrite.
The legacy spellings (including `(+ ?x : ?y)`) are removed in milestone 1.2 (criteria 4a–4c). The forms above wait
for the realignment and for macros as data (decision 10).
