# Review: set patterns and required keys (#1659, #1685)

Read at `0b6332127` of `claude/project-thread-fkceaa`, against `495811365`.
Ran there: `syntax_set_meaning` (12) and `set_pattern` (9) pass, and 57
small programs, `probes/set-pattern-meaning.rs` and
`probes/set-pattern-controls.rs`; P0 is in
`probes/set-heads-and-recursion.rs` (copy one to `rust/dialog-notation/tests/`
and run it with `-- --nocapture`). "Inverted" and "engine" are the two
evaluators. Not run: whole suites, clippy, wasm, callgrind, the
dialog-repository tests of a peer's rule (read only).

## Has to change

**P1. `(option ?y)` inside a part with `...` makes the whole collection
fail, silently.** Ran.

```clj
(?f :syntax/form `(app/in #{... {:a ?x :b (option ?y)}}))
```

| form | inverted | engine |
|---|---|---|
| `#{{:a 1 :b 2}}` | taken | the rule is refused, "not yet supported" |
| `#{{:a 1 :b 2} {:a 3}}` | not taken | same |
| `#{{:a 1}}` | not taken | same |

A rule over data does the same: `o:1`, holding `#{{:a 1 :b 2} {:a 3}}`,
gives no row, though the rule concludes only `#{... ?x}`. A list's part
does it too. The mark says the key may be absent, and one member without
it removes every other member's answer. In the inversion the cause is
`gather` (`pattern.rs`): a member that leaves a variable of the pattern
unbound ends the match. I did not trace the engine's.

`(option _)` in the same place works in the inversion, so what is missing
is a value for a variable of one member. Its columns have to stay lined
up, so skipping the member's `?y` would pair the wrong values. Refusing a
named variable under `(option …)` inside `... PATTERN`, in every rule, is
enough for now.

**P2. Inverted, a variable under `(option …)` that took nothing is written
as a variable of the output.** Ran.

`{:a (option ?x) ... _}` to `(app/out ?x)`, given `{:b 1}`:

- inverted: `(app/out ?x-cd91d6aedd19)`
- engine: concludes nothing
- a rule over data: refused at the check ("only an optional premise binds")

And `{:a (option ?x) :b ?x}`, given `{:b 1}`: inverted takes it with
`?x` = 1; the engine and a rule over data conclude nothing. The criterion
asks that both evaluators agree. #1685 leaves this case "to settle and to
record": three answers exist and none is recorded. The refusal that rules
over data have is the one that tells the author.

**P3. The shortcut `matched_members` refuses rules that work without it.**
Ran, inverted.

```clj
(?f :syntax/form `(app/in #{... ?s}))
(?s collection/member ?m)
(?m = `(assert ... ?a))
```

is refused with "`...` inside a pattern that is itself written after
`...`", quoting `(assert ... ?s)`, which nobody wrote. Name `?m` once more
in the conclusion, so that the shortcut does not apply, and the same rule
gives `[1 2]`. The engine gives `[1 2]` either way. `[... ?a]` and
`#{... (x ?a)}` as the member's pattern are refused the same way. This is
the way the design tells authors to get a row for each member. The
shortcut has to pass over a pattern that has a `...` in it.

**P0. A rule that concludes a set of two variables is accepted by the
check and cannot be stored.** Ran, at `0b6332127` and in the merge
`e6a031b3f`. It is older than both: `SetPattern::of` came with `b0f06350a`.

```clj
(deduce {:when   #{(?o :m/x [?a]) (?o :m/y ?b)}
         :assert #{(?o :m/z #{?a ?b})}})
```

`check` says nothing. Installing it fails: "forged: the body does not hash
to the identity it is stored under". `#{[?a] [?b]}` fails the same way
whatever the variables are called. `#{... ?a ... ?b}` fails or works
depending on which variable has which name.

One rule under two namings is also two entities: with the names the other
way round, `(?o :m/x [?b]) (?o :m/y ?a)`, the entity is `rule:9Cye…` and not
`rule:73cc…`. The criterion says it is one.

Likely cause, from reading: `SetPattern::of` sorts the parts by a key that
holds the variables' names (`Names::Named`), and the identity lists the
parts in that order. Canonical naming renames the variables, so the order
the identity was taken in is not the order the decoded body has. The
existing test of `#{?t ?n}` passes by the luck of its names. A test has to
run each head under both namings, and store it.

## Smaller

**P4. No spelling matches a form that really holds `(option x)` in both
evaluators.** Ran. #1685 says to write it quoted. `{:a '(option x)}` and
`{:a ~(quote (option x))}` match nothing in either evaluator and are not
refused. `` {:a `(option x)} `` is refused inverted, and matches nothing on
the engine. `{:a (option (option x))}` matches inverted and is refused on
the engine.

**P5. A refusal says something untrue.** Ran. `` `(app/in ?r #{... ?r}) ``
is refused with "no form fits the pattern". `(app/in #{1 2} #{2 1})` fits
by the settled meaning, since `... ?r` holds one set, an ordinary value.
Refusing is fine; it is unsupported, not impossible.

**P6. A set spread into map entries is claimed and not supported alike.**
Ran. `#{... (kv ?k ?v)}` to `{... {?k ?v}}` works inverted, and is refused
on the engine and in a rule over data ("not supported yet"). The test
`the_variables_of_a_part_stay_paired` says "into a set and into a map" and
tests only a set. A key given twice is an error whichever way the set is
written, so its order does not show.

## The judgement you asked to have challenged

The engine lets what a list's part took be used anywhere; only the
notation refuses it. No replica can differ over it, and a peer's rule of
this kind runs with one meaning, so I found no fault in letting it run.
Two costs to weigh:

- #1659 says "list or tuple" and "refused where the rule is defined", and
  Rust is such a place. The code departs from the criterion, so it has to
  be shown to Irakli as a departure, not left in a module comment.
- Such a rule can be stored and synced and then cannot be written in the
  notation. If stored rules are ever shown as text, that text is refused
  when it is checked. Reasoning only.

`Analyzer::for_lowered` turns the check off for a whole document. An
ordinary rule its author put in the same text is still refused, by both
evaluators (ran), so I found no way through it.

## Older than this change

- `(app/in a: ?x ... _)` takes `(app/in a: 1 b: 2)` inverted and not on the
  engine. It does so with no `(option …)`, so this change is probably not
  the cause. I did not run the parent commit.
- `(?x = 1)` over a part of a form never holds, and `(unless (?x = 1))`
  always does, in both evaluators and with no warning; `` (?x = `1) `` is
  what works, and is refused under `unless`. An author will write the
  first. Also not run on the parent.

## Tried, no fault found

- A set's rest spread into a list: 16 members of 12 kinds, written in two
  orders, gives one order under both evaluators.
- `... ?r` twice in one form compares as sets.
- `matched_members` with a join, a variable written twice, a constant
  beside the rest, an empty set and a key left out: the same answers under
  both evaluators.
- A peer's forged rule that misuses a collected variable is set aside, by
  the builder's tests on both providers. Read, not run.

## The fixes, re-checked at `702554c0d`

P0 to P3 are fixed. Ran `syntax_set_meaning` (16) and `set_pattern` (10),
the two programs of this review again, and `probes/set-naming-fuzz.rs`,
which goes at the end of `rust/dialog-query/src/pattern/set_tests.rs`. Not
run: whole suites, clippy, cost, wasm.

- **P0.** 1,282 random heads that build a set, nested up to three deep, each
  under the 24 orders of its four names: one entity and one body each, and
  every body reads back. Parts that share a place lose which variables stand
  side by side, so `#{[?a ?b] [?c ?d]}` looks to the refinement like
  `#{[?a ?d] [?c ?b]}`. The search after it compares whole spellings, so this
  costs time and never gives a wrong answer.
- **"No other rule's entity moves."** Holds, by reading: with no built set
  `places` counts the leaves in the order `terms` gives, so the addresses are
  the same strings. I did not compare entities before and after by running.
- **P1, P2, P3.** Refused, refused, and accepted, alike under both
  evaluators.

Left to weigh, neither a must-fix:

- **P7. A set of nine linked pairs of alike variables is refused.** Ran.
  `#{[?1 ?2] [?2 ?3] … [?8 ?9]}`, every variable read by one relation, is
  refused with "too symmetric to name canonically"; so is a ring of eight,
  and sixteen separate variables in eight pairs. It is refused where it is
  written, under every naming, in 0.1 to 0.5 s, and not later. Nobody will
  write one by hand; a rule that writes rules might. Nine variables read by
  nine relations are fine. Record it as a limit.
- **P8. `unless` over a variable that is nothing.** Ran.
  `{:a (option ?x) ... _}` with `(unless (?x = 1))`, given `{:b 1}`,
  concludes nothing. Call 5 says a premise that reads `?x` "does not hold"
  there; then its `unless` should hold. Say which is meant, and test it.
