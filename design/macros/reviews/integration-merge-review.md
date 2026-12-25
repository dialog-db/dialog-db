# Review: the merge of integration into the driver (`e6a031b3f`)

Parents `fc67bbc68` (the driver) and `c4792f822` (integration), base
`a7bad9f54`. I compared the merge with what git makes of the two parents by
itself, hunk by hunk, in `dialog-query`, `dialog-notation/src` and
`session.rs`, and looked for what either side added and the merge lacks.

## Result

No fault of the merge found. No function, type or constant that either side
added is missing. The one file that is gone, `unlike_tests.rs`, was removed
by integration. No baseline that integration holds is changed.

Resolutions read and found to keep both sides:

- `relation()`: the driver's choice of rules by guard with integration's
  stored-number reading. The whole plan and the few admitted rules both
  read the stored scan as stored, and an admitted rule keeps its place, so
  `unbound(at)` asks about the right one.
- the memo of a fold: its key now says whether the numbers are read as
  held, so a held fold and a plain one are not given for each other.
- `all_rewritten`, `Layered::unbound`: kept beside the rewritten rules.
- `analyze.rs`: every rule pushed is numbered, the revoked one too.
- `syntax.rs`: what is said of a form is ordered by the same bytes as
  before, now drafted.
- `match_bound.rs`: the two sides differed only in spelling; no case lost.

The library tests of `dialog-repository`, 2,357, pass on `3f45bc79c`, which
holds this merge. Ran.

## `collect_depths`

Tried 11 recursions over a relation of many values and 9 over one of one
value (`probes/set-heads-and-recursion.rs`). None ran without end. Wrapping
stops at the depth a value may have; a list that grows in length is an
error after 2,001 rounds; over one value, every rule that wraps is set
aside and reported, and one that hands the value on is not.

**M1. It forgets all but the last run of a built set.** Reading only. For
`#{... ?a ... ?b}`, which a conclusion may say, the loop assigns
`rest = Some(term)` for each run, so `?a` is no leaf. A rule that wraps
`?a` could then count as handing it on. I could not get a wrong result:
the rules I wrote for it are set aside all the same, and I did not find
out by what. Push each run as its own leaf, and add a unit test of
`depths()` over a set of two runs. (The lead pushed a fix, `17303676e`; not
reviewed.)

It errs on the safe side elsewhere: `[... [1 ?a]]` read and written back
counts as one deeper, so such a rule is set aside though it makes nothing
new.

## In the merge, not of it

The rule that is accepted and cannot be stored (P0 of
`set-pattern-meaning-review.md`) is here too.

## Not looked at, or not run

- Integration has moved since: `35462e3ca` and `872e37307` ("a tuple and a
  list are two values", #1653) are not in this merge. The second touches
  what patterns and sets of lists mean, so a second merge needs its own
  look.
- `dialog-perf`, `dialog-soak`, `CHANGELOG.md`, wasm, a release build, cost.
- What becomes of `@name` on a form that a rule about syntax expands.
