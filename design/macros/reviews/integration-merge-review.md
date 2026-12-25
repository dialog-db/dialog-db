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

# The second merge, `037faa26f` to `00dfd40e6` (#1653, #1668, #1692)

Ran `probes/tests-of-a-part.rs` on `00dfd40e6` and on `50cff6612`, which
has neither #1653 nor `tested.rs`. Read the places that name a tuple or a
list in `pattern.rs`, `pattern/set.rs`, `constraint/partition.rs`,
`composite/encode.rs`, `composite/draft.rs` and `together`.

**T1. A test of a part that reaches the test through another premise never
holds, and under `unless` always does.** Ran, both evaluators. New: before,
such a rule was refused.

```clj
(claim (:my/part* any) :my.form/part)
(deduce (?f :my/part* ?x) (?f :syntax/form `(app/a ?x)))
(deduce (?f :syntax/expansion* `(app/o ?x))
  (?f :syntax/form `(app/a ?y)) (?f :my/part* ?x) (unless (keyword ?x)))
```

`(app/a :k)` comes to `(app/o :k)`. With `(keyword ?x)` and no `unless`
nothing says what `(app/a :k)` is. The same with `(?z = ?x)` and a test of
`?z`. `tested` leaves such a test as written, where it asks what the engine
asks of the value, and that is a tree. The rule is accepted and answers
wrongly. Either the test is read wherever the variable holds a part, or the
rule is refused where it is read, as a test of a run is.

**T2. A key of a map is no keyword to a test.** Ran, inverted (the other
evaluator refuses the pattern). New in the same way. `(app/a 0 {?k ?v})` with
`(keyword ?k)` does not take `(app/a 0 {:k 1})`, and with
`(unless (keyword ?k))` it does. `parts` says the key is the keyword; what
the pattern binds is the bare name, which a template writes as `k`.

**T3. A form with an `@` part inside it cannot be read back.** Ran.
`syntax_rules::engine::tree` has no arm for `said`, which `Syntax::value`
writes and `syntax.rs` reads. By the engine every rule that carries such a
part fails: `(app/a (foo 1 @name :add))` under `` `(app/a ?x) `` gives
"a node of no type this reads: said". Inverted, which is the default, it
fails where the part is tested itself, `(unless (keyword ?x))`. `Said` came
with integration, so this may be of the first merge, whose review above
missed it. I did not run it there.

**T4. The default evaluator reads no member of the rest of a call.** Ran.
Older than the merge: `50cff6612` does the same.

```clj
(deduce (?f :syntax/expansion* `(app/o ?x))
  (?f :syntax/form `(app/a ... ?xs)) (?xs collection/member ?x))
```

On `(app/a 1 :k)` the engine gives `(app/o 1)` and `(app/o :k)`, as it
should, and the inversion nothing. `[... ?xs]` and `#{... ?xs}` are right in
both. From reading: the rest of a call takes its named parts too, so it is
kept as a map of the two, and `collection/member` gives nothing of a map.
`engine-gaps.md` does not list the difference. It also means that the way
the refusal of a tested run advises, `(?xs collection/member ?one)`, does
not work for the rest of a call.

No fault found in which places say tuple and which list: `every`,
`repeated`, `parted`, the drafts, the names of a set's parts (a list has a
mark of its own) and the overlap of two patterns keep the kind. Members of
a list, a set and `#{... (foo ?xs)}` come out right by both evaluators, and
tests of numbers agree (`4`, `4.0`, `-4`, `4.5`, `natural8`). `together`
takes the relation from `TypedRecursion` rightly, from reading.

Set patterns (#1659, #1685) are not joined at this commit, so
`(option ?x)` is not looked at here.
