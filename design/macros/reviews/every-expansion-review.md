# Review: the origin fixes, and every expansion kept (#1692)

Reviewed: `claude/project-thread-dp8gkx` at `3aa3670b`: `fc67bbc6` (the fixes
of `origin-relation-review.md`), `8bd4cd1e` (#1692) and a refactor. Against
the maintainer's words of 2026-12-25 ("Warning first", "I'm not sure I like
:kind", "Approve by pair") and the criterion of #1692.

No source was changed. **Ran** means reproduced by
`probes/every-expansion.rs`, copied to `rust/dialog-notation/tests/zz_probe.rs`
and run with `cargo test -p dialog-notation --test zz_probe -- --nocapture`.
The probe prints; it asserts nothing. The outcomes below were the same under
both evaluators unless one is named.

Verdict at `3aa3670b`: **not ready**. F1 to F3 first. F4 needs a decision.

**Second look, at `9b8c871c`: F1, F2, F3, F5, F6 and F7 are fixed**, by the same
probe under both evaluators. The new spelling of a rule adds no cost to reading
a rule of 6 to 96 alike premises beyond the noise. Open:

- F4, with the maintainer. The changelog now says what still stops a text.
- F3 in part: one rule with no `:name` still makes every compile tell the rules
  apart, the second compile F3 is about: with 60 unnamed rules, 344 to 358 ms
  to read and expand one form, against 70 to 100 ms with 60 named ones.
- F8, not looked into by either side.
- Its full suites and instruction counts, which were still running.

What follows is the first look.

## Must fix

### F1. A second name for a relation makes a rule read nothing, silently (ran)

Which rules are asked after the others is decided by the relation's name as
written (`lower::reads_concluded`, and the closure over `concludes` in
`Rules::of`). A claim can give the same attribute another name:

    (claim (:app/e* any) :dialog.syntax/expansion)
    (deduce (?f :syntax/warning* "W")
      (?f :syntax/form `(app/overdue ?t))
      (unless (?f :app/e* _)))

On a form that is expanded this warns "W". The same rule written with
`:syntax/expansion*` does not. Without `unless`, a rule reading `:app/o*`
claimed at `dialog.syntax/origin` concludes nothing.

It needs no reserved attribute: with `:app/a*` and `:app/b*` both claimed at
`demo.app/x`, a rule that reads the origin concluding `:app/a*`, and another
reading `:app/b*`, the second sees nothing (and under `unless` fires wrongly).

The rule is accepted and answers wrongly, with nothing said. Compare by
attribute, as the claims resolve it, not by label. Refusing a claim at one of
the notation's attributes would close only the first half.

### F2. `:rule` can name two different rules with one entity (ran)

For a rule the engine alone cannot say, the entity is of the text as written
(`told_as_written`), and the text holds relation names, not what they are
claimed at. One rule reading `:app/m*`, beside
`(claim (:app/m* any) :demo.app/one)` and beside
`(claim (:app/m* any) :demo.app/two)`: `rule:F32LCDQ…` both times. A rule the
engine can say gets two entities, `FyahbtS…` and `14oZ9xT…`.

An approval (#1691) names rules by entity, so approving one would silence the
warning for the other.

The other way round, one rule still gets two entities:

- the members of its set pattern in the other order: `Dn5t7Hr…` and
  `wDo1pFB…` (a rule the engine can say gets one);
- seven premises that read alike, in another order: `BE4tT8n…` and
  `BYyXJMw…` (six give one). Past 720 orders `Read::canonical` keeps the
  order written.

`CHANGELOG.md` says "the same whatever its variables are called and whatever
order its premises are in", with no limit.

### F3. Every check now pays for telling the rules apart (ran, by the clock)

`syntax_rules::check` calls `expand_with_origin` where it called `expand`, and
the rows need `Rules::told`, which lowers and compiles every rule a second
time for the engine. 60 named rules, one form, the inversion, read and expand,
five runs each:

| | |
|---|---|
| `expand` | 67 to 68 ms |
| `expand_with_origin` | 337 to 355 ms |

Five times, on a text where nothing reads the rows. The port and slice counts
call `expand`, so callgrind on those two will not show it. Give the rows the
rule's place and work the entity out when a row is read, or measure `check`
itself.

## Needs a decision

### F4. A second author's rule still stops the first author's text (ran)

`CHANGELOG.md` gives as the reason for the change that "a rule added by one
author should not stop the text of another from compiling". Rule A expands
`(app/overdue ?t)` and compiles alone. It is refused once another author adds:

- a rule whose expansion no rule takes further:
  `nothing says what (app/part todo:1 1) is`;
- a rule whose expansion comes back to the form: `expands to itself again`;
- any second expansion, where the form is written inside another, such as a
  premise: `Error::Several`. The builder says this one, and the criterion of
  #1692 says "the error for two rules that disagree goes for every starred
  relation", with no exception for a form inside another.

The third is probably the common one, since a premise is where sugar is
mostly written. Two premises, two rules or a refusal are all defensible, and
which is meant is the maintainer's to say. The first two could drop the chain
that failed, with a warning naming its rule, but that hides an author's own
mistake when only one rule is there.

## Smaller

- **F5, the bound counts together only at a step that splits (ran).** The sum
  is checked `if several`. Six steps that give two each, then six that double
  one form: 64 forms, 116,032 characters, accepted under a limit of 1,072
  nodes for them together. Without the six splits, one form of 277. Check it
  at every step.
- **F6, one warning said twice (ran).** Two chains that come to one form give
  that form's warning once a chain.
- **F7, a text is taken for a relation (ran).** A rule whose error says
  `"syntax-rule/ is mine"` is refused as reserved. The scan takes any text
  that begins with a reserved namespace, and in `check` it refuses the whole
  document.
- **F8, a fold with no form premise gives nothing (ran, cause not found).**
  `(deduce (?f :app/m* ?n) (?f :app/k* (count ?n)))` is accepted and never
  answers. With a `:syntax/form` premise beside it, it does. It is so for an
  author's own relation too, so it is not of the origin. Whether it is older
  than this branch was not checked.

## What held

- Every forgery of the earlier F1 is refused, a variable in the place of a
  relation too.
- The pairs: a rule asked later that expands a form is paired with one asked
  earlier. `:kind` is out of the record.
- A rule's entity does not depend on the rules beside it, tried with a rule
  that concludes what it reads, folding and not.
- `syntax_origin`, `syntax_rule_told`, `syntax_rules_engine` and
  `syntax_differential` at `3aa3670b`: 88 passed, 1 ignored, under
  `SYNTAX_EVAL=inverted` and again under `engine`.

Not run: the full suites, clippy, wasm, callgrind.

## Later: `1255f45f8` and `9c6e35e4a`

Ran `probes/together-and-concepts.rs` at `9c6e35e4a`, both evaluators. Not
run: the branch's own tests.

**L1. A `deduce` over data with a backtick in it disappears.** Ran, through
`syntax_rules::check`:

```
(claim (:todo/form* any) :demo.todo/form)
(claim (:todo/done boolean) :demo.todo/done)
(deduce (?t :todo/form* `(a ?d)) (?t :todo/done ?d))
```

No diagnostic, and no step: the rule is taken for one about syntax because
it holds a backtick, and nothing reads what it concludes. Written as a
`concept` it is refused, "`(a ?d) is not a term". `9c6e35e4a` made that
exception for `concept` only. The author of the `deduce` is told nothing.

**L2. `Error::Together` names rules that are no part of the cause.** Ran.
Its comment says "Without any one of them the others can be". With
`a unless b`, `b unless a` and a third rule `a` from `a`, all three are
named, and without the third the first two still cannot be. The same holds
for a third rule `a` from `b`, plainly read. A caller that sets aside what
is named, as the stored rules will, may turn off a rule that is fine. Two
separate cycles are reported one at a time, so a caller has to ask again.
Either name a smallest set or say in the comment what is named.

Smaller: rules with no name that conclude one relation are named alike,
"`app/a*` and `app/a*`"; and a `concept` given `:name` is refused with the
text of the prelude's own rule, "says the key name twice".

No fault found: a `concept` and its `deduce` are one rule and expand once
when both are written; a loop with no `unless` and no fold is taken; a rule
that denies its own conclusion and a loop through a fold are refused.

L1 and L2 are fixed at `50cff6612`: the program above run again, and
`syntax_origin` (27) and `syntax_rule_told` (13) pass. `may_part`, which
decides when the engine is asked at all, names the two reasons the engine
has for leaving a rule out; read, against `session/dependencies.rs`.
