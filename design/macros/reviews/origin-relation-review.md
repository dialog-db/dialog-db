# Review: the origin relation, and the join

Reviewed: `feat/set-pattern-joined` at `49581136`. The three commits
`30bc2079..f0957ec5` (`feat/syntax-origin-relation`) and the merge with
`fix/set-pattern-review` `c7f86af3`. The meaning of set patterns is not
reviewed. Nothing of 0.5 is measured or asked about.

Measured against: the maintainer's "Separate relation" (2026-12-25); the
shape the coordinating session proposed and he has not confirmed; the
standing decisions (a rule is told by its canonical entity, every replica
computes the same, both evaluators give the same, no performance
regression is approved).

No source was changed. Each finding says **ran** (a command run here, with
its output) or **read** (the code read, nothing run).

## Summary

- `:by` is gone, wholly. The engine files it touched are byte for byte
  what they were before it existed.
- The rows are true for every rule the driver itself makes, in every case
  asked about, both ways. They are **not** safe from an author: a rule
  about syntax can write the relation the rows are read from, and name
  another rule as the one that concluded (F1).
- The cost is recovered on `f0957ec5` and **lost again at the join**: the
  whole port test is 36% above `509e9b20`, the slice 26%. The cause is in
  the fix branch, not in the origin work (F2).
- The relation exists as an API and in tests. No compile gives its rows to
  anything, and `:syntax/origin*` is not a name a document can read (F3).

## Findings, ranked

### F1. A rule about syntax can write the origin, and name another rule (ran) — must fix

The public relation `dialog.syntax/origin` is guarded
(`tests/syntax_origin.rs`, `an_app_cannot_write_or_conclude_the_origin`).
The rows do not come from it. They come from the driver's own relation
`syntax.rule/origin`, claimed as `:syntax-rule/origin*`
(`syntax_rules/lower.rs:105`), which any rule about syntax can name. The
driver reads every row of it and trusts the `rule` field, a text
(`syntax_rules/engine.rs:1385-1416`).

A probe test (not committed; kept at
`/tmp/claude-0/s/947614714332/scratchpad/zz_origin_probe.rs`), rule A the
ordinary `app/overdue` rule, and beside it:

    (deduce (?f :syntax-rule/origin*
               {:concluded "forged error" :kind "error" :rule "<name of A>"})
      :name :app/forger
      (?f :syntax/form `(app/other ?t)))

`<name of A>` is the base58 name A's copy carries; it is a hash of A's
lowered text (`engine.rs:827`), so anyone who can read A can compute it.
Output, `Eval::Engine`, forms `(app/other todo:1)` and
`(app/overdue todo:2)`:

    told: [rule:5ewXUf, rule:6vKL89]
      refused: (app/other todo:1): forged error
      row: ("(app/other todo:1)", "error", "\"forged error\"", "rule:5ewXUf")

`5ewXUf` is A. A concludes nothing about `app/other`. The forger, `6vKL89`,
is in no row. Three more results of the same probe:

- **An unknown name fails the whole compile.** With `:rule "nosuchname"`:
  `ROUND FAILED: cannot read: what the copy of a rule about syntax concluded
  has no rule`. Through `syntax_rules::check` over a document, the one path
  a compile takes, the call returns `Err` for the whole document, not a
  refusal of the rule. The rule was accepted when the rules were read. This
  breaks "what is accepted runs" (`design-principles.md`).
- **A premise that reads `:syntax-rule/origin*` is accepted, then fails the
  round**: `Fact store: syntax.rule/origin is derived on a cycle of rules …
  not supported there`. `engine-gaps.md` says "a premise that reads what the
  rules conclude is refused"; this one is not.
- **The two evaluators differ on these inputs.** A rule that concludes
  `:syntax-rule/expansion*` directly expands the form on the engine alone
  (`expanded: ["(evil/form todo:1)"]`) and is refused by the inversion
  (`what a rule concluded has no value`). The forged error reads
  `forged error` one way and `String("forged error")` the other.

That an author can name `syntax-rule/…` relations predates this work. What
is new: on `30bc2079` the engine said which rule a row came through, and no
rule could lie about it. Now the rule says it of itself, as a text constant.

Suggested: refuse, where the rules are read, any rule or claim of the text
that names a relation of `syntax-rule/`, `syntax.rule/`, `syntax-match/` or
`syntax.match/` (the driver already scans for the last two at
`engine.rs:861-864`), with a specific error; and add the three probes above as
tests, each asserting the variant.

### F2. The cost is not recovered at the join (ran) — must fix before the join is built on

`valgrind --tool=callgrind`, `tests/syntax_rules_engine.rs`,
`it_reports_what_the_port_costs` and `it_reports_what_the_slice_costs`,
`SLICE_COUNTS=200`, the test profile with debug info off, the inversion.
Instructions, millions, whole test:

| | `509e9b20` | `30bc2079` | `f0957ec5` | `49581136` |
|---|---|---|---|---|
| port | 4,601 | 5,446 | 4,582 | **6,244** |
| slice | 4,568 | 5,171 | 4,476 | **5,734** |

The first three columns reproduce the builder's figures to within 0.2%, so
his claim holds on his own head. At the join the port is 35.7% above
`509e9b20` and the slice 25.5%: worse than `30bc2079`, the figure that was
to be recovered.

Where it goes, by callgrind's inclusive counts at `49581136`:

- Building the sort keys of `held.sort_by_cached_key(|member| rank(member))`
  (`rust/dialog-notation/src/pattern.rs:541-544`, added by the fix branch for
  its F2, "a run's members in the set's own order"): 1,621 on the port,
  1,247 on the slice. It runs on every match of a set pattern with a run.
  The fix session reported "what F2 costs the inversion was not measured".
- The expander the driver is compared with (`phase::expand::Rules::walked`),
  which is what compiles a document today: 1,083 → 2,020 on the port,
  1,312 → 2,021 on the slice. This is where most of the sort is paid.
- The driver's own matching on the slice (`pattern::every::every` and what
  it calls): about 133 → 541.

What the origin work itself did, at the join, same counts
(`509e9b20` / `30bc2079` / `49581136`):

| | port | slice |
|---|---|---|
| the engine's query (`SelectQuery … perform`) | 1,127 / 1,695 / 1,137 | 1,192 / 1,690 / 1,208 |
| reading the rules (`Rules::of_by`) | 171 / 180 / 170 | 305 / 323 / 319 |
| reading back what was concluded (`Rules::made`) | 436 / 435 / 458 | 440 / 440 / 453 |

So "recovered" holds for the query. Not recovered, as the builder says:
reading the rules of the slice, 4.6% above `509e9b20`. Not named by him:
`Rules::made` is 5% (port) and 3% (slice) above both earlier commits.

Two things about the measure itself:

- The whole-test figure is not a figure of the inversion. It includes the
  expander of today, run beside the driver for comparison. At `509e9b20`
  that is about a quarter of the port's count. The tables in
  `engine-gaps.md` should say so, or count the driver alone.
- One line, as asked: the cost tests time "today's expander"
  (`tests/syntax_rules_engine.rs:131`, `2504-2510`); if that is the 0.5
  expander it should not be measured here.

Not rerun: the engine-alone counts (`SYNTAX_EVAL=engine`), the wall clock.

### F3. No compile gives the relation to anything (read, ran)

- `Rules::origin`, `Rules::expand_with_origin` and `Origin::held` have no
  caller outside `tests/` (searched the tree). The one path a compile takes,
  `syntax_rules::check`, calls `rules.expand` (`checked.rs:143`) and the rows
  are dropped. Inside the driver the rows do decide the ambiguity error.
- `:syntax/origin*` is not a name. A rule that reads it is refused (ran):
  `:syntax/origin* is a relation no claim declares`. The test that "a query
  reads the origin" builds the store by hand from `Origin::held` and reads
  `dialog.syntax/origin` by attribute.
- So "given by the compiler for that compile alone, read with no `:in`" is
  true of an API a host could call, and of nothing a document or a rule can
  write today. `CHANGELOG.md` ("When the compiler evaluates rules about
  syntax, it gives beside each conclusion a row") says more than is built.

On "can anything outside a compile read rows of another compile": nothing
holds rows between calls; `Origin::held` makes a new store in memory each
time and commits nothing (read). A row carries no mark of its compile and
is keyed by the form's content, so a host that puts the rows of two
compiles in one store cannot tell them apart. The driver's query reads its
own memory store and not the branch (`session.rs:673-684`), so no stored or
synced fact can become a row (read).

### F4. For a rule the engine alone cannot say, `:rule` changes with the names of its variables (ran)

`Rules::told` falls back to what the inversion compiled
(`engine.rs:989-999`), and that is now the copy, whose text holds pattern
names made from the variables. Probe, the inversion, one rule in two
namings (`accepted/call-of-named-parts-beside-a-run` of
`syntax_differential.rs`):

    ?f ?t ?x   told: [rule:9gHp5f]   row: (… "(app/parted 1 [2])", "rule:9gHp5f")
    ?g ?u ?y   told: [rule:2MPuMC]   row: (… "(app/parted 1 [2])", "rule:2MPuMC")

The same for `accepted/run-under-a-key` (`C2xY18` / `G1VimR`). The engine
alone refuses both rules, so there is nothing to compare with. This is the
standing gap (the review's F9, 25 entries in `GAPS`), not new, but the rows
now publish an entity that is not canonical. The differential test compares
origins over 176 of 243 cases, 463 rows (ran: `176 cases compared, 463 rows
of origin`); the rest have no form, are listed as a gap, or are refused one
way.

### F5. `Rules::compiled()` now returns copies, and nothing uses it (read)

- For a caller: each rule that concludes something about a form is returned
  as the copy. Its entity is not the rule's: it holds a name that differs
  with the evaluator (the probe read `CbzmN4…` under the inversion and
  `3SuVMy…` under the engine for one rule) and with the order of premises.
  Anything that took `compiled().this()` for a rule's identity would be
  wrong. Nothing does: the method has no caller left in the tree.
- For a rule's entity: unchanged. `told()` compiles the undecorated rules
  (`engine.rs:1015`). Ran: `--test syntax_rule_told`, 8 passed, both ways.
- For what could be stored: nothing is stored today. If a definition is
  stored (#1613), it must be the rule and never the copy.
- The changed assertion in
  `the_smallest_rule_is_one_entity_however_it_is_written` is sound: it
  compiles the lowered rule with the ordinary analyzer and compares that
  entity with `told()`, which is what the doc comment claims. It is
  narrower than before: it no longer says anything about the rule the
  driver runs. Nothing now pins that a copy has the premises of its rule;
  only the differential test covers it, by behaviour.
- `lower::origin` returns `None` for a lowered rule it cannot read the head
  of (`lower.rs:132-141`). Such a rule would be compiled undecorated and
  conclude a relation nothing asks any more: its conclusions would vanish
  with no error. I found no lowered rule of that shape; no assertion says
  there is none.

Suggested: remove `compiled()` or name it for what it returns; assert that
every lowered rule with a conclusion about a form has a copy.

### F6. The rows are true in the cases asked (ran)

Probe, both evaluators, same output each way:

- Two rules, two expansions of one form: two rows, the form refused, both
  rules named by entity. Rules written A,B and B,A: the same rows and the
  same refusal.
- One rule concluding by two relations, and two rules concluding one claim:
  a row each.
- One rule under two names with its premises in the other order
  (`NARROWED` and its respelling): one entity `Gu9mBx`, one row. With a
  third, conflicting rule, in either order: two rows, the refusal names
  `app/p1#Gu9mBx` once.
- One form written twice in a compile: one row.

`--test syntax_origin` 8 passed, and again with `SYNTAX_EVAL=engine`;
`--test syntax_differential` 5 passed, 1 ignored (`580 parts compared, 38
differ, 25 listed`).

Read, not run: a row whose conclusion cannot be read back as a form is left
out (`engine.rs:1541`), so a refused form can have fewer rows than rules
that fired. In the held record `:concluded` of an error or a warning is a
constant form, not a text, and `:kind` is a keyword there but a text inside
the driver.

### F7. `:by` is wholly gone (read, by diff)

- `git diff bf3fc955^ f0957ec5` over the eighteen files of `dialog-query`
  and `dialog-repository` the `by` commits touched shows nothing but the
  later set pattern lines. `deduced_by_tests.rs` and `read_by_tests.rs` are
  deleted.
- No `by` field, `BY` constant, `with_by`, `where.by` or `source` of a rule
  remains in `dialog-query`, `dialog-repository` or `dialog-notation/src`.
  The `:by` that remains is the pattern of `collection/partition` and the
  divisor of `math/quotient`, which are other things.
- No stored key was added that is left behind: `where.by` was the only one.
- One remnant, a comment: `syntax_rules/lower/whole.rs:28-29`, "Which rule a
  conclusion came through is the engine's to say."

### F8. The merge (ran, read)

- `git merge-tree --write-tree c7f86af3 f0957ec5` gives the tree of
  `49581136` exactly: nothing was resolved by hand.
- Six files were changed by both sides. In `rule/reference.rs`, `compile.rs`
  and the two tests the hunks are apart and both stand. `rule/canonical.rs`
  was changed by one side only.
- What the merge resolved silently the wrong way is not text but cost: F2.
- The earlier review's F11 (`rule/reference.rs`), left for the origin build,
  was not taken up by it.

### F9. The intermittent test is a wrong answer that depends on the data (ran)

`deduced_writes_tests::it_answers_a_fold_asked_again_as_it_did`, run alone
40 times on `49581136`: 6 failed, all at `deduced_writes_tests.rs:461`.

- It is the first asking that is wrong, not a later one. One of the two
  managers has no count where it has one report; in all six it is the one
  whose entity sorts first of the two.
- The entities are made at random each run (`Entity::new()`), and nothing
  else varies: this is an answer that depends on the order of entities, not
  on timing.
- Not in this work: the builder saw it on `30bc2079`, which is before all
  three commits and before the fix branch; the test came with `c3ca4a18`
  (2026-12-23). The origin commits leave the files it runs through as they
  were before `by`.
- On `feat/notation-integration` (`2b11bd8b`) the file exists and the test
  does not, so it could not be run there.

Not done: finding the cause.

## What was run, and what was only read

Run, each alone, `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0
CARGO_PROFILE_TEST_DEBUG=0`:

- `cargo test -p dialog-query --lib --no-run`, then the one test 40 times.
- `cargo test -p dialog-notation --test syntax_origin --test
  syntax_differential --test syntax_rule_told --test syntax_rules_engine`
  and a probe test of mine, on `49581136`.
- `--test syntax_rules_engine` built at `509e9b20`, `30bc2079` and
  `f0957ec5`, and callgrind on the port and the slice at all four.

Read only: the diff of the three commits; `design-clauses.md` and
`001-brief.md` on `claude/spec-001-inner-forms`; `engine-gaps.md`.

Not verified: the whole suites of the three crates; `dialog-repository`;
wasm; clippy and fmt; the engine-alone instruction counts and the wall
clock; the cause of F9; whether the member-by-member keeping of a run
(`Pattern::members`) is right in every case (read once, and covered only by
the differential test).

## Questions for the maintainer

1. **May a rule's own copy say which rule concluded?** Today the row
   `(?form :syntax/origin* {… :rule ?rule})` is true because the driver's
   copy of the rule carries a name. A rule an author writes can carry the
   same name and be believed (F1). Closing the door means no rule may name
   a `syntax-rule/…` relation. Is that the rule you want, or should the
   engine say which rule, as `by` did, without a slot on a fact?
2. **Who reads `:syntax/origin*`?** Example: a document writes
   `(select (?f :syntax/origin* ?o))`. Today that is refused as an
   undeclared relation, and no compile hands the rows to anything. Is the
   relation for a rule or a document to read, or only for the compiler's
   own errors and a host's tooling?
3. **Is `:kind` part of the record?** Example row:
   `{:concluded (todo:1 :todo/overdue true) :kind :expansion :rule rule:5ewX…}`.
   The shape put to you had no `:kind`. Without it, a claim and a deduction
   that are the same form are one row.
4. **What is `:concluded` for an error?** Example: a rule concludes
   `:syntax/error* "app/no is refused"`. The row holds that text as a
   constant form, not as a text. Which do you want a reader to get?
5. **A rule only one evaluator can run gets a new `:rule` when a variable
   is renamed** (F4). Example: `?t` renamed `?u` in a rule with
   `#{(assert {:the ?t}) ... (assert ?x)}`. Until those gaps close, should
   such a rule give rows at all?
6. **Is a set's own order on every match worth a third more cost?** The fix
   branch sorts what a run took, each time a set pattern matches, so that
   `#{(p 2) (p 1)}` and `#{(p 1) (p 2)}` fill a template alike. It costs
   36% on the port (F2). What a run binds is still open (the review's C2).
   Pay it now, or order only where a run is read as a list?
