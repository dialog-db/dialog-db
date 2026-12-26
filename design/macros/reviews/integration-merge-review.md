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

## The third merge, at `0fa6d1772`

`claude/project-thread-b95erw`: set patterns to `f8b9c894d`, the approval of two
rules (#1691) at `0d90746dd`, and the fixes to T1 to T4. The probe is
`probes/parts-against-constants.rs`. "Ran" is a test on both evaluators unless
it says otherwise.

T1, T3 and T4 hold (ran). T2 holds for the test itself, see U2. `unless` over a
variable a form leaves out holds as settled (ran by the default evaluator, 17
rules over 11 forms; the engine refuses a key a form may leave out, as listed).
The merge of tuples with set patterns: 5 rules over 13 forms, no `[ ]` taken for
a `( )` or the other way (ran). V1 to V3 of the approval are as they were, since
the merge takes the commit they were found in.

### U1. A part compared with a constant never matches (ran, both evaluators)

    (deduce (?f :syntax/expansion* `(app/yes))
      (?f :syntax/form `(app/a ?x))
      (?x = 1))

is accepted and concludes nothing of `(app/a 1)`. The same for `:k`, `"s"`,
`true`, `1.0` and `[1]`, for `(1 = ?x)`, for `(?z = 1) (?x = ?z)`, for
`(?x > 1)`, also beside `(integer ?x)`, and for `(?xs collection/member 1)`.
Under `unless` each always holds, so `(unless (?x = 1))` lets 1 through. By the
engine `({:of ?x :with 1} math/sum ?y)` never holds either; the default
evaluator refuses it.

A part is kept as the value of a form and a constant in a premise is a plain
value, so the two are never equal. ``(?x = `1)`` works, by both. Its `unless`
and ``(?xs collection/member `1)`` are refused as not supported yet, so a rule
that means "any part but 1" has no spelling that works, and the one an author
tries first is accepted and does the opposite.

It is the fault T1 was: a test that can never hold is accepted. `(integer ?x)`
now reads a part by its value, and `(?x = 1)` beside it does not. Reading a
constant compared with a part as that constant's form would settle equality and
`collection/member`; a comparison or a formula over a part has to be read by its
value or refused. Probably older than this merge: I did not run it on an older
head.

### U2. A map's key passes `keyword` and is written as a bare name (ran, default evaluator)

``(app/a 0 {?k ?v})`` over `(app/a 0 {:k 1})`, with `(keyword ?k)`, fits.
Written out by ``(app/o ?k ?v)`` it gives `(app/o k 1)` and not `(app/o :k 1)`.
And ``(app/a {?k ?v} ?k)`` fits `(app/a {:k 1} k)` and not `(app/a {:k 1} :k)`.
Put back as a key it is right. If a key is a keyword to a test it should be one
where it is written and compared.

Not run: the branch's own suites, wasm, and the cost.

## The fixes to U1 and U2, at `8e5d525e1`

1,975 rules, each a pattern and one or two premises, alone and under `unless`,
over up to 25 forms, by both evaluators, on `0fa6d1772` and on this head
(ran; `probes/refused-before-and-after.rs`). U2 is fixed. U1 is fixed for what
it named but one spelling: maps, sets, forms, numbers in either type and keys
compare as they are written, and the evaluators agree on every comparison of
one part. Of 524 results that turned into a refusal, 330 never held before and
most of the rest are an `unless` that always held. What is left:

- **X1 (ran).** `(?z = 1) (unless (?x = ?z))` still lets 1 through, for a part
  and for a run. `(?z = 1) (?x = ?z)` is read right. A variable tied to a part
  is found among the premises that must hold and not among those under
  `unless`, so ?z is a plain value there.
- **X2 (ran), a false refusal.** `(app/a [... ?xs])` with `(?xs = [])`, or
  `(unless (?xs = []))`, told an empty list from one with members, by both
  evaluators. It is refused now, "takes several parts". The refusal's advice,
  `(?xs collection/member ?one)`, cannot say that a run is empty.
- **X3 (ran), a false refusal.** A part another rule passed on, compared after a
  backtick, worked: ``(?f :my/part* ?p) (?p = `(foo 1))``, and `` `[1] ``,
  `` `#{1} ``, `` `name ``, and `'(foo 1)`, that one under `unless` too. All are
  refused now. Without the backtick they never held, so only those had to go.
  ``(?p = `(foo ?x))``, with a variable in it, still works, so the refusal
  depends on whether the pattern has one.
- Small: `(?x = _)` held of every part and is refused, with advice about a
  backtick.

Not run: the branch's own suites and wasm.

## The fixes to X1–X3, at `d11b68aca`

Ran the same 1,975 rules again by both evaluators and compared them with
`0fa6d1772`. X1, X2, X3 and `(?x = _)` are fixed. No rule that told one form
from another there is refused now. What is newly refused never held, or was an
`unless` that always held.

`probes/refused-constants-named.rs` names the constant by a variable, directly
and through another: 30 premises by four patterns and five passed parts. No
wrong answer, but for a computed constant:

- **Y1** (ran, both evaluators, in `probes/refused-computed.rs`): a value a
  formula computes from constants never equals a part under `unless`.
  `(?f :syntax/form `(app/a ?x)) ({:of 1 :with 1} math/sum ?z) (unless (?x = ?z))`
  holds of `(app/a 2)`. So does `("ab" text/length ?z)`, and a sum over a
  `(?z = 1)`. The same premises in `when` are refused, as they are under
  `unless` with `>` or `<`. A count of members, a sum over one, and a count or
  part another rule passed on are refused both ways.
- Small: `` (app/a [... ?x]) (?z = 1) (?x = ?z) `` is refused with
  `(?z collection/member ?one)`, which names the constant and not the run `?x`.

Not run: the branch's own suites and wasm.

## Layers named, at `6f31140ac`

The 1,975 rules answer as at `d11b68aca` in both evaluators, the ways to forge
an approval in `probes/approvals.rs` still fail, and the branch's 162 `syntax_`
tests pass here, natively. Y1 is fixed where the test names the computed
variable. Left:

- **Z1** (ran, on `5mnftx` at `deb5b71fd`): a run told empty, `(?xs = [])` over
  `[... ?xs]`, `#{... ?xs}` or `... ?xs`, works when written and is refused when
  stored. The stored rule writes `` `[] ``, and `empty` in `lower/tested.rs`
  looks for a bare `[]`.
- Small (ran): `computed` does not follow an equality, so
  `({:of 1 :with 1} math/sum ?w) (?z = ?w) (unless (?x = ?z))` holds of
  `(app/a 2)`.

The handover's note that a rule's entity must not depend on how it is lowered is
right, and it has to be settled before an approval is stored: this change moved
every entity, and an approval made before it is lost with nothing said.

## Storing joined, at `458ca0106`

Z1 and the leftover beside it are fixed, and the 1,975 rules answer as before in
both evaluators.

`probes/written-and-stored.rs` takes the 1,975 rules twice, alone and beside
two more that conclude another form and a warning. Of these 3,950 texts, 872
can be both used as written and stored. Each is defined on a branch by
`check_on` and `apply`, and then 25 forms are expanded by the text and by the
branch, and a document of them is checked by `check`, by `check_on` with the
rules in the branch, and by `check_on` with them in both. The expansions,
warnings, errors, origins and entities are the same in all of them, but for:

- **S1** (ran): a rule's `:name` is lost when it is stored. A warning that says
  `` `my/named#At9w6Y` `` where the rule is in the text says
  `` `syntax/expansion*#At9w6Y` `` once it is stored. The design says a name is
  the caller's to write as a fact, but `apply` writes none and a warning reads
  none. The approval in the warning is the same.
- Small (ran): a rule refused for what a stored rule passes on is told by
  names its author did not write, `(?1 = 1): ?1 is no part …` for `(?x = 1)`.
  It is refused at the right place, whichever of the two comes first.
- Small (ran): `stored()` by itself accepts rules that a text refuses, such as
  `(unless (?x = ?y))` with `?y` nowhere else, since its variables are renumbered
  before the driver reads it. `check_on` reads the text first and refuses them,
  so only a caller of `stored()` can meet it.

`probes/approvals-synced.rs` writes an approval of two rules in 14 ways, syncs,
and checks the form on the writer's branch, on a cold replica and as one text.
All three agree in each: turned round, before the rules, before each rule in a
text of its own, in one text with them, by an alias, with a rule respelled and
named afterwards, retracted, retracted and given again, for two or all pairs of
three rules, of a rule with itself, and in the session, which does not count.

`it_looks_up_the_forms_of_a_document_together` failed once in 100 runs: one
form, four rounds of one block each, where it allows three. That looks like a
tree one level higher and not a further lookup (from reading). The bound should
not become four: compare with the rounds of one plain lookup on the same tree.

Not run: the rest of the branch's suites, wasm, the filesystem store, an
approval written on the second replica and pushed back.

## Either expansion, at `7adbde327`

`probes/either.rs` writes 581 rules with a premise that two or three rules about
syntax expand: concepts, `deduce` in both spellings, effects with and without a
name, `induce` and views, with the premise held, denied, twice, nested in
another, beside others, and with variables that meet the outer rule's. Each is
answered on a branch beside the same rule reading a relation that two ordinary
rules conclude, which is what "like a concept defined twice" says. Where both
answer, they answer the same, but for E2, E3 and the recursion below. No variable
was caught, no effect fired twice, no premise was found in the wrong place. The
446 rules of the matrix whose expansions can be stored (E4) end the same when the rules about
syntax are read from the store by another session.

- **E1** (ran): a view with such a premise is always refused, as "kept as a shape by
  two rules of one document", of which its author wrote one. The parts are two
  rules for one `:html`, which a view cannot have. The refusal is safe and says
  the wrong thing: it belongs with the one for folds, with the way around it, a
  concept that holds the premise and a view that reads the concept. Under
  `unless` a view works. This limit is not among the recorded ones.
- **E2** (ran): splitting gets past the check that a relation of one value is given
  one. `(deduce (?t :todo/rank ?v) (app/val ?t ?v))`, with `?v` from one relation
  in one expansion and from another in the other, is accepted, and a task with
  both gets one of the two, with nothing said. As one rule over a relation
  defined twice it is refused, "?v can take several for one subject". The same
  holds of a concept's field. Two rules written out by hand are accepted too, so
  this is a choice, but here the author wrote one rule. A head whose values come
  from outside the premise is fine and should stay accepted.
- **E3** (ran): with the expansion `(?t :todo/done true :todo/rank 1)`, a task that is
  done with rank 3 passes neither `(app/one ?t)` nor `(unless (app/one ?t))`. The
  cause is older and recorded (#1516, a draft fix in #1615, and question 9 of the
  handover: each relation is denied apart), but the decision of 15:58Z says `(unless …)` means neither
  expansion holds, and here neither holds and the task does not pass. An
  expansion that names a variable twice, `(?t :todo/tag* ?x :todo/note* ?x)`, is
  refused under `unless` by a name its author did not write, `?x-fcc57c7815f5`.
- **E4** (ran, not of this change): a rule whose expansion is one fact of several
  relations is taken by `check` and refused by `check_on`, "a pattern of a set,
  which a newer release writes and this one does not read". This release wrote
  it, and only the storing is not built.

Outside this work, found by the comparison and run on integration at `040416ba0`
with no rule about syntax (`probes/recursion-one-value.rs`):

    (deduce (?t :t/over* true) (?t :t/done true))
    (deduce (?t :t/over* true) (?t :t/drop true))
    (deduce (?t :t/done true) (?t :t/over* true))

With `(t:1 :t/done true)` and `(t:2 :t/drop true)` stored, `:t/over*` holds of both
and `:t/done` of `t:1` only. With `:t/done*`, many values, it holds of both. This
is #1638 and no silent loss, as first written here: `:t/done` read at a constant on
its own cycle counts as an absence test, so the rule that concludes it is set
aside and reported in `dialog.rule/quarantined` and `dialog.rule/error` (ran). What
is left is what the issue asks: the document that writes it is accepted.

Not run: wasm, the filesystem store, subscriptions, origins, approved pairs, and
the branch's own suites.

## Rules held, and forms in a select, at `1bbe349e9`

**E1 and E2 are fixed.** The 581 rules of `probes/either.rs` end as before but for
the views, whose refusal now names the premise and the way around it, and the
concept given two values, now refused as the one rule over a relation defined
twice is. Nothing else came to be refused.

**What a check holds.** `probes/rules-held.rs` writes 19 rules to two branches of
one repository, through one session and through a second on the same storage: it
adds, retracts, approves and takes approvals back at random, with rules refused
alone and only together, denials, folds and rules that lead to others. After each
change it checks a text on both branches in the first session and on the first
branch in the second, as it is and with nothing held, and compares the
diagnostics, the steps and the origins. In 94,800 checks, 81,200 answered from
what was held, none differed. With the last rule left out of what tells a set,
144 of 5,400 differ, so the comparison notices a stale set. With the order left
out, none do in 5,500: the runs do not show that order matters, and the code
keeps it. A set is told by entities read from the branch at each check, and an
entity is the hash of its rule, which reading verifies, so a forged rule cannot
stand in for another either (from reading).

- Not of this change (ran): a branch handle opened before another session
  committed checks by the rules it knew, held or not, in 7 of 100 of these
  steps. That is what `check_on` says it does. A commit from such a handle fails
  with a version mismatch.

**Forms in a select.** 377 selects, 13 patterns with 29 lists of premises, asked
with the forms and with a relation two rules conclude. 290 answer the same, 39
are refused in both. Those 290 kept live over 6 changes answer after each what
they do asked anew, and what the other spelling does.

- **G1** (ran): the other 48 are refused, all for one reason. An expansion that is
  one fact of several relations, `(?t :todo/done true :todo/rank 1)`, is refused in
  a select, held or under `unless`, with one expansion or two: "nothing says what
  #{(?t :todo/done true) (?t :todo/rank 1)} is". Written in the select by hand it
  answers, and as a premise of a concept the form does too.

Not run: a pull that brings rules in, wasm, the filesystem store, the branch's own
suites, the cost.

## Storing again, at `f17b707b3`

On `claude/project-thread-5mnftx`. Two faults, one of them a must-fix. All ran,
native, in memory.

- **S3, must fix** (ran, `probes/keyword-blank.rs`): a rule with `(keyword _)`,
  bare or under `unless`, is accepted and stored, and then every check of a
  text that uses its form returns an `Err`, `the engine, asked what the rules
  conclude: Unbound variable "of"`. It is no refusal: no diagnostic points at the
  rule, and the other forms of the text are lost with it. The same with the rule
  in the text, with `:syntax/warning*`, and with both values of `SYNTAX_EVAL`.
  Texts that do not use the form check as before. `(variable _)`, `(list _)`,
  `(fact _)`, `(application _)` and `(relation _)` are refused where the rule is
  defined, so `keyword` is the one kind that gets through. This breaks "what is
  accepted runs", and since the rule is stored, a branch that holds one has the
  fault too. Whether `1bbe349e9` has it was not run.
- **S2, half fixed** (ran, `probes/refused-as-stored.rs`): where the rule that
  tests a passed value is the new one, the refusal quotes it and its `?0` can be
  found. Where that rule is stored and the new one passes the value, the refusal
  quotes the new one: `stored, this rule is (deduce assert: #{(?0
  :demo.my/part* ?1)} when: #{(?0 :syntax/form `(app/q ?1))}), and of that: (?0
  = 1): ?0 is no part …`. That rule has no `(?0 = 1)`, and its `?0` is the
  form. It should quote the stored rule, and name it.
- **E4, fixed** (ran): an expansion that is one fact of two relations is stored
  and answers as it does in one text, as a premise, with a constant, and under
  `unless` (where #1516 still decides the answer).
- **Retracting a rule a macro made** (ran, `probes/retract-made.rs`): two rules
  by two macro rules and two by one over given relations, with the macro in the
  text, stored, and form by form. In the document of the form, retracting one is
  refused and retracting all is done. Retracted before the form, or in a later
  document, one goes and the other stays. The three ways of checking agree.
- **`StoredRules::None`** (ran, four texts): `check` and `check_forms` refuse
  the same forms.
- **Written and stored** (ran, `probes/written-and-stored-again.rs`): 3,165
  rules with the new patterns, kind tests and gathering premises, 4,280 texts.
  3,029 are refused by both, 255 are not stored (quoted trees and
  names in a comparison, said to be not done, and bare `[1]` or `{"k" 1}` under
  a quasiquote), 24 are the known small case where `stored()` alone accepts what
  a text refuses, and 38 are S3. In the other 934, expansions, warnings, origins
  and diagnostics are the same by text and by branch, renaming the variables
  keeps the entity, and no entity gives two answers.

Not run: a pull that brings rules in, wasm, the filesystem store, the branch's own
suites, the cost.

## The fix of S3 and S2, at `097e85191`

S3 and S2 are fixed. Looking at how the refused rule is chosen turned up a
fault, S5, that the fix did not bring (the choice is the same in `f17b707b3`,
from reading).

- **S5, must fix** (ran, `probes/clash-takes-newer-rules.rs`): two stored rules
  that clash also set aside every rule of the form stored after them. `W` passes
  a part, `T` compares it (`(?x = 1)`), so the driver refuses them together. Then
  come five rules that each only warn and one that expands, none of which reads
  what `W` and `T` do. A check of `(app/ask 5)` sets aside 7 rules: the 6 and
  `T`. The form comes to nothing. With the same 6 stored before `W` and `T`,
  only `T` goes and the form expands.
  - A new rule is hit too: with `W` and `T` stored, a text that writes the
    expanding rule and uses the form has its own good rule refused, `beside
    deduce:1:HFbe…`. So does one that writes a rule of another operator whose
    expansion leads to the form. The author can do nothing in that text to get
    past it.
  - Written without a use, the same rule is accepted, and it is then set aside
    when used.
  - `W` and `T` need no bad author: each is accepted alone, so two replicas
    that sync are enough.
  - Cause: `together` in `stored.rs`. Where the refusal is not
    `Error::Together` nothing names the rules, "the newest of all goes", and the
    loop drops from the newest down until the clash itself is cut, taking none
    of them back. Decision 12 says the newest *of the rules that are bad
    together* goes, so this is a fault against the design and no new question.
  - One way out: the rules are kept oldest first, so the one to set aside is the
    last of the shortest run from the oldest that the driver refuses. That is
    found by halving, and the rules after it are kept.
- **S3, fixed** (ran, `probes/premise-pairs.rs`): 55 premises, bare and under
  `unless`, alone, in pairs, and two in one `unless`: 7,590 rules, each defined
  and then used in two texts. 1,048 are accepted. None gives an `Err`, and none
  is accepted by the check and refused by the rules. The two evaluators warn of
  the same of six forms wherever the engine has no known gap (286 rules).
  Stored by a peer with a `_` in place of either side or both, for six tests:
  no `Err`, and each that cannot be answered is set aside and said.
- **S2, fixed** (ran): the refusal names and quotes the stored rule that has the
  test, whichever of the two was stored first.

Not run: wasm, the filesystem store, the branch's own suites, the cost.

## The fix of S5, at `721d354c1`

S5 is fixed, and nothing new was found.

- (ran) The cases of `probes/clash-takes-newer-rules.rs`: with the six rules
  stored after `W` and `T`, only `T` is set aside and the form expands. A new
  expanding rule written and used beside them is taken.
- (ran, `probes/clash-one-at-a-time.rs`) 400 random sets of 3 to 9 rules out of
  20, stored in random order: rules that pass a part, that compare or count what
  is passed, two whose types clash, a cycle, one bad by itself, and unrelated
  ones. What is set aside is, in all 400, what is left out by taking the rules
  one at a time from the oldest. In 140 something is set aside. What is kept is
  always accepted, and no rule set aside could have stayed. A refusal that says
  `beside` another rule names one that is there. The same with both values of
  `SYNTAX_EVAL`.
- (from reading) The halving finds a place where one more rule turns an accepted
  run into a refused one, whether or not that is the first, so it does not
  depend on a longer run being refused whenever a shorter one is. In the sets
  tried that held anyway.

Not covered: a cycle through an `unless` or a fold is refused at the commit (124
rules here), so two replicas that each store a half of one were not tried.
Not run: wasm, the filesystem store, the branch's own suites, what the extra
reads cost.

## Marked keys, and a member in both groups, at `75ddb1375`

Reviewed against Irakli's answers of 2026-12-25 ("in both groups", 21:07Z; the
mark `(option ?nick)` written where it is asserted, 22:10Z). Programs:
`probes/set-members-in-both.rs` (a test for `pattern/set_tests.rs`),
`probes/set-parts-by-order.rs`, `probes/marked-keys.rs`,
`probes/marked-keys-on-a-branch.rs`.

`(option ?n)` in a rule that a macro writes comes through as written, in
`deduce`, `induce` and `concept`. The rule has the entity of the same rule
written by hand, and the same answers. A plain `?nick` is refused and the key is
named; the mark into a claim that is not optional is refused, inside a record
too. Both evaluators agree outside the engine's known gaps.

- **O1, must fix** (ran, `probes/set-parts-by-order.rs`): an answer depends on
  the order the parts of a set are written in. `{:from ?x :to ?x ...}` and
  `{:by ?y :from 1 :to ?y ...}` both hold `{:by 1 :from 1 :to 1}`. Written in
  this order the member is in both groups (`#{1}` and `#{1}`); with the parts
  swapped it is in the second alone (`#{}` and `#{1}`). `SetPattern::new` says
  that the pattern is the same in either order, so the rule has two identities
  as well.
  - Cause: `maps` in `pattern/set.rs` notes a variable as met while it walks the
    keys of `this`, and the keys only `other` has come after. Whether a variable
    of `other` is met `again` then depends on which pattern is `this`.
  - Before `1bddf02ff` the same comparison accepted one order and refused the
    other. `SetPattern::order` is built on it too, so a rule about syntax may
    still be accepted in one order only (from reading).
  - In 6,000 random patterns: 7, each with a variable written twice in a part.
- **O2, must fix** (ran): "optional into non-optional" is not refused where the
  pattern always binds the variable. `(assert (?p :app/name (option ?name)))`
  into `(claim (:app/name text) …)` is accepted and writes. As a member of a
  record, `{:nick (option ?name)}`, the rule is accepted and then every use of
  it is refused as not supported yet.
- **O3** (ran): the mark into a many-valued claim, `:app/tags* (option ?nick)`,
  is refused with the reason that the claim says it always has a value. A `*`
  relation with no value is ordinary, so the reason is false, and the refusal
  may be wrong too.
- **O4, small** (ran): `` `#{(assert (?p :app/name ?name)) (assert (?p :app/nick (option ?nick)))} ``
  is refused as asserting only what may be left out, though the name is asserted
  beside it.
- **O5, a question** (ran): an optional cannot be handed to another macro:
  `(app/other {:who ?p :nick (option ?nick)})` is refused. A macro over one with
  k optional keys needs 2^k rules.
- **O6, a question** (ran): `induce` with `(?t :app/x (option ?n))` into a claim
  that is not optional is accepted, and writes where there is a value. His
  answer was about a macro; whether it holds for every rule is not said.
- **O7, a question of meaning** (ran): a key where one part has a constant and
  the other a variable met before counts as said more by the constant. So
  `{:a ?x :c ?x ...}` beside `{:a ?y :b 1 :c 1 ...}` gives a member with
  `a = b = c = 1` to the second alone, though neither part holds all that the
  other does. The comment on `specificity` says so for lists. By "in both
  groups" a reader may expect both. 198 of 1,495 random patterns with a variable
  written twice part a member otherwise than what their parts hold.

Where no part writes a variable twice, the build is right: 102,141 members of
random patterns of 2 to 4 parts (keys that are free, optional, constant or
absent, with a rest or without) are each in every part that holds them and that
no narrower part does. 10,604 of them are in two or more. 715 patterns are
refused, and in each two parts do hold the same.

## The old expander removed (#1788), at `21e8231d2`

`compiler::check` and the full check, each with what is applied and answered,
over 9,008 documents, at the base `18a3d2b1f` and at the head: the documents of
the Rust tests, the guide, the design notes and the CHANGELOG, and generated
`concept`, `effect` and short `deduce` forms. Programs in
`probes/expander-removed/`.

- **Nothing accepted changed, but for two documents.** 698 documents that the
  full check accepts at the base give the same steps, the same entities, the
  same warnings and the same answers. No panic.
- The two are refused now: a template that writes a name of the notation's own
  (`:dialog.n/x`). The CHANGELOG says so.
- **Refusals that read otherwise**: 291 with other words, 3 at another place, 2
  of another variant. 286 are a key said twice, which quoted the macro's
  template (`{:when #{... ?premise} …} says the key description twice`) and now
  quotes the author's form. None of the rest is worse to read.
- `compiler::check` alone, without the driver, refuses a rule about syntax as
  unsupported. It is behind the feature `inspect`, and the CHANGELOG says so.

No finding. What this does not show: only 109 of the 5,067 generated forms are
accepted, so the evidence for accepted forms is mostly the repository's own
documents. A concept with several definitions, or `max` and `min` over bound
lists, is covered as far as those have it.

Not run for either: wasm, the filesystem store, the branches' own suites, cost.

## Rule bodies read by attribute (#1792), at `8dcb4dbcf`

Reviewed against `6b2fd864e`. Programs: `probes/bodies-by-attribute.rs` (a module
of `syntax_rule_tests`), its `.patch` (an environment variable that reads bodies
as before) and its `.py` (compares the two). In every trial the two ways were run
on the same data.

No wrong answer was found. What is open is a cost, and how it is told.

- **A1, the maintainer's to decide** (ran): a commit can wait once more than
  before. A replica of 135 rules checks a document and reads, takes a peer's
  commit, and then commits a rule. Of 60 replicas, 47 take the same trips, 12 one
  more, 1 two more, and none fewer: 2.63 to 2.93 on average where the peer wrote
  a rule, 2.37 to 2.53 where it wrote a fact. At 500 rules, 3 of 8 take one more.
  `round-trips.md` asks for his word for that, and the description names one
  other case only, the first read after a commit.
  - Before the commit the same replicas save two trips, one in the check and one
    in the read. So the trade looks good; it is not this review's to take.
  - The flag is not the cause. With the commit's check and its dispatch always by
    entity, 14 of 60 still take one more. The likely cause, from reading: a read
    by entity used to bring blocks of the index by entity that the commit then
    writes beside, and nothing brings them now.
- **A2, the description** (ran, over the branch's own files): the table of a
  chain of five rules is the first 16 names of `chains.txt`. The 44 names after
  it say otherwise at 60 rules: the read goes from 2.34 to 2.48 trips, more for
  15 names and fewer for 9. Over all 60 names it is 2.37 before and 2.42 after,
  where the table says 2.4 and 2.3. At 300 rules both runs agree (4.8 to 3.3). In
  a small space the change buys a chain nothing.
- **A3, small** (ran): after a peer's rule, checking a macro again takes one more
  trip on 3 of 30 replicas.

What was asked:

- *Can the flag make a reader miss or misjudge a body?* None found.
  - Both selectors name the same facts of the rule, since what begins as its name
    is dropped by every reader.
  - Demand is recorded as the range of the selector that was used, and a change
    is matched against ranges of every index. A rule set served from the cache
    brings the ranges it was assembled under, so a flag that turns in between
    changes nothing.
  - (ran) A subscription over a rule whose index arrives first, then a body under
    a longer name, then the body, and then each goes: it holds what a fresh query
    answers at every step.
  - (from reading) One way stays open and was not reached in a trial. Offline, a
    replica may hold the body's block in one index and not in the other. A commit
    whose check meets that is judged without the rule (`RecursionUnchecked`),
    which is also what happens today to a body that is not held at all.
- *Can a peer exploit the prefix?* No more than before (ran). 2,000 bodies under
  names that begin as a rule's cost a cold read 34 blocks in 4 trips. Before, the
  same facts cost it 36 in 6, and 2,000 bodies under the rule's own name 48 in 6
  (now 34 in 4).
- *Do the numbers hold?* The 128 loads do: 94 take fewer trips, 34 the same, none
  more, and the bytes are 699,022 and 699,643 KiB as written. By the simulated
  clock 59 of the 64 loads on a network are faster and 2 slower, by 26 and 9 ms.
  For the chains see A2.
- (ran) A check of a form that no rule reads takes the same trips as before, cold
  and after a peer's commit.

Not run: wasm, the filesystem store, the branch's own suites, a real network.

## The engine as the default, and optional claims, at `46fdc6f06` (2026-12-26)

Read: `2066d98a7`, `f65590811`, `9f597056e`. Not read closely: the origin and
storing parts of the same branch, reviewed above.

How: random macros through `Eval::Inverted` and `Eval::Engine`
(`probes/zz_diff.rs`, cases by `probes/zz_diff_cases.py SEED N maps|sets`; 21,000
rule texts, most with 8 forms), hand-written cases after what they showed, and
9,008 texts of the repository's tests through `check` and `apply` with
`SYNTAX_EVAL` each way. Every finding below was run; the causes are from reading.

In each table "inversion" and "engine" are what one form becomes; `-` is
"nothing says what … is".

### E1. A map with `...` in it, written after `...`, is accepted and fits nothing

``(?f :syntax/form `(app/p ?x ... {:a ?a ... _}))``, template `(app/out [... ?a])`:

| Form | Inversion | Engine |
|---|---|---|
| `(app/p 0)` | `(app/out [])` | - |
| `(app/p 0 {:a 1 :b 2})` | `(app/out [1])` | - |
| `(app/p 0 {:a 1 :b 2} {:a 3 :b 4})` | `(app/out [1 3])` | - |

The same in a list (`[... {:a ?a ... _}]`), with more keys, and for a call with
named parts inside, `... (app/in ?a {:b ?b ... _})`. Without `... _` both ways
agree. The check says nothing, which breaks "what is accepted runs"
(`design-principles.md`); under `unless`, by the same reading, nothing would say so at
all. Section 15 of `engine-gaps.md` says the engine is right about `...`
inside a pattern after `...`: that is so of a list, not of a map.

Cause: the arm of `pattern` for a map with `...` and named keys
(`whole.rs:2116`) makes `?entries` and says each key of it by a premise beside
the pattern. After `...` that variable takes the entries of every part, a list
of maps, so `collection/member` asks a list of maps for a key. `parted` refuses
when `depth > 0`; this arm does not.

### E2. A set pattern takes a map, and a map pattern takes a set

| Pattern, template | Form | Inversion | Engine |
|---|---|---|---|
| `(app/p {:c #{... ?a}})`, `#{... ?a}` | `{:c {:b 1}}` | - | `#{1}` |
| the same | `{:c {:b 1 :c 1}}` | - | `#{1}` |
| `(app/p {:a (option #{... ?a}) :b ?b})`, `#{... ?a}` | `{:b 1 :a {:c 1}}` | - | `#{1}` |
| `(app/p #{1 ... _} ?a)`, `?a` | `{:b 1} 2` | - | `2` |
| `(app/p {... _} ?a)`, `?a` | `#{1} 2` | - | `2` |

The keys are dropped with no word. An author who passes a map where the macro
takes a set gets an expansion made of the values.

Cause: a set is kept as a `map` whose entries have a blank key, and the pattern
of a set reads the key as `_`. A variable-key entry already tells the two apart
(`{?key ?value}` refuses `#{1}`); these do not.

### E3. A run read under two optional keys loses what it took

``(app/p {:b (option [... ?a]) :d (option [... ?a]) :x ?x})``, template `[... ?a]`:

| Form | Inversion | Engine |
|---|---|---|
| `{:x 1 :b [2]}` | - | `[]` |
| `{:x 1 :d [2]}` | - | `[]` |
| `{:x 1 :b [2] :d []}` | - | - |

`(app/p {:b (option #{true ... ?a}) :a #{... ?a}})` on `{:a #{2}}` writes `#{}`
too, and there the second key is not optional. With one variable in place of a
run both ways refuse, and are right.

Cause: the choice in which a key is absent empties the run in the templates
(`emptied`) and looks at the other premises, `index != *at` (`whole.rs:853`), but
not at the rest of the premise it took the key from.

### E4. The empty set is not the empty rest of a set

``(app/p #{... ?a} #{9 ... ?a})`` on `(app/p #{} #{9})`: the inversion gives
`#{}`, the engine nothing. `#{1} #{9 1}` agrees both ways, and so does
`#{8 ... ?a} #{9 ... ?a}` on `#{8} #{9}`. The empty set is kept as one blank
member, which a pattern of `... ?a` alone takes with it, and the partition does
not leave it. The same under an optional key.

### E5. A call with one map is no call of any parts: his to say

`engine-gaps.md` lists as the engine being right that a form with a named part
fits no pattern of positional parts. A call of one map is a call of its named
parts, so:

| Pattern | Form | Inversion | Engine |
|---|---|---|---|
| `(app/p ... ?x)` | `(app/p 1 {:a 1})` | fits | fits |
| `(app/p ... ?x)` | `(app/p {:a 1})` | fits, `?x` empty | - |
| `(app/p ... _)` | `(app/p {:a 1})` | fits | - |

The inversion dropping the part is wrong. But "any form of this word",
`(app/p ... _)`, is what an author writes for a rule about every use, and under
`unless` it now answers the other way for a call with named parts. I found no
word of the maintainer on it, so it is a choice to put to him and not a fault of
the inversion alone.

### E6. Two optional claims that name each other pass the check

``(deduce {:when #{(?p :a/pal (option ?q)) (?q :a/pal (option ?p))} …})`` is
accepted, and `(?p :a/pal (option ?q)) (?q :a/pal (option ?r))` is refused, as is
`(?p :a/pal (option ?p))`. The maintainer, 2026-12-25: "optional claims MUST be
used in conjunction with non-optional". `alone` takes the value of another
optional premise as saying the subject, and does not ask what says that one's
subject. What it answers is sound: the pairs that name each other. So it is the
check that is uneven, not the answer.

### E7. The table of what is refused is narrower than what is

Refused by the engine, taken by the inversion, and not in the first section of
`engine-gaps.md`, or only for a part "beside" or "inside" something:

- a map with `... _`, or with an optional key, as the only part of a set:
  `#{... {:a ?a ... _}}`, `#{... {:the ?t :b (option _)} ... (assert ?x)}`
  (four of the notation suite's own texts are now refused for it);
- `{... ?a}` read in two places and written as `{... ?a}`.

The most common refusal in the random cases, `?r` of `... ?r` written where one form
stands, is right: the inversion accepts the rule and writes `?r` as a new
variable.

Not listed as faults of the inversion: `[... {:v ?a}]` in a template, which it
writes `[v 1]`, and `?x ... {:a ?a}`, a map of one key after `...`, which it never
matches. The engine is right about both.

### What held

- The faults reported before, O1 to O3 and O6: tried again, fixed. O4: the rule is
  accepted now, but a set of asserts is still no statement, which is older.
- Optional claims in 50 hand-written texts: read under `unless`, by two
  premises, through a chain of subjects, in a record, with a constant, in
  `deduce` and `induce`. E6 is all that was wrong.
- The new order of entries in `pattern/set.rs`: 102,141 members of random sets
  against the rule for which part takes a member. None wrong
  (`probes/set_members_fuzz.rs`).
- 9,008 texts: 8,936 the same either way; no answer differs; six refused by the
  engine alone, one by the inversion alone; the rest differ in the words of a
  refusal.

### The fixes, at `49131af79` (2026-12-26)

**E1 to E4 and E6 are fixed; E7's list is now right.** Every case above was run
again, with 40 new rules about sets and maps
(`probes/zz_diff_sets_and_maps.py`: `...`, one key, no key, optional keys, under
`unless`, inside parts after `...`), and 15,000 new random rule texts (seeds 31
and 32).

- The random texts: 270 forms differ between the two ways. Each is one of: E5
  (also for a call inside the form, and turned round under `unless`), one map of
  one key after `...`, `1` and `1.0` as one member, `(app/p {})`, or the words of a
  refusal. In none that I looked at is the engine wrong.
- The first random texts, before and after: four answers changed, all of E3, all
  to the right one. Nothing newly refused.
- The 9,008 texts: no answer differs from `46fdc6f06`, and none is newly
  refused.

E1 is fixed by refusing it. That is sound, but `... {:name ?n ... _}`, "each of
these records, whatever else it holds", is a pattern an author will write, and
the inversion took it. It belongs near the top of #1809.

**E8, small. `(quote)` written by an author is now accepted.** It was refused
("a quote holds one form"). Now `(assert (person:q :a/any (quote)))` lands and
stores a name that is empty. `whole.rs` says that no text writes that name;
this one does. No macro I tried was confused by it, since the key of a form's
map is kept as a quote and not as the name. Keep the refusal for what an author
writes, and let the lowering alone make it.

Not reviewed: `#1729`, which came in with the merge from integration.

### The two merges of integration, at `f84e45d97` (2026-12-26)

**E8 is fixed.** A `(quote)` in an assert, in a list and in a macro's template
is refused, with `(quote ... ?r)` too.

Of the five places: `value_passed` has a gap (F4), `tied` in `stored.rs` follows
what `tie.rs` gives it, `tie.rs` has a fault (F3). In the drafts of
`dialog-corpus` I found nothing, from reading only. The select change is right.

All faults are in what happens to a macro when it is stored. Each was run:
`probes/zz_stored.rs` answers each form by the rules as written, and by the same
rules stored and read back. "Before" is `49131af79`.

**F3, serious, new with #1751. A number tied to a key that may be left out
changes what the stored macro matches.**

    (deduce (?f :syntax/expansion* `(app/out ?b))
      (?f :syntax/form `(app/p {:b ?b :a (option ?a)})) (?a = 1))

`(app/p {:b 1})` does not expand as written, nor stored before. Stored now, it
expands to `(app/out 1)`. In a map inside the pattern, `{:c {:a (option ?a)}}`,
it is worse: `{:c {:a 1}}` no longer matches and `{:c {:a (option 1)}}`, a form
that writes the word `option`, does. Cause: `tie.rs` keeps the name of a variable
under `Shape::Optional`, but under a backtick `definition/read.rs` (`quoted`)
reads `(option ?a)` as a `Shape::List`, so the number goes in. The variables of
a quoted list that opens with `option` have to stay.

**F1, serious, older than the merges. A constant list or record that a rule
concludes by an author's own relation is a value as written and a form once
stored.**

    (deduce (?f :my/n* [4 5]) (?f :syntax/form `(app/p ?x)))
    (deduce (?f :syntax/expansion* `(app/out))
      (?f :syntax/form `(app/p ?x)) (?f :my/n* [?y ... _]))

As written this expands. Stored, it never does, and nothing is said. The same
for `{:a 4}` read by `{:a ?y}`. The two rules `:my/n* [4 5]` and
`` :my/n* `[4 5] `` are stored under one name, though they answer differently, so
the difference is lost in the stored form and not in the reading: a constant
list is always written under a backtick. `[?x 4]`, with a variable, is right.
Through `value_passed` it also refuses: with the first rule stored, a rule that
reads `(?f :my/n* 4)` is accepted alone and as written, and the stored set is
refused. 160 of 965 cases, and it takes the whole set down, not one rule.

**F2, medium, older, and wider since #1751. A constant list or record read of an
own relation cannot be stored.** `(?f :my/n* ["x" 4])` and `{:a "x"}` expand as
written; storing refuses them for "a backtick in a premise", which the author
did not write. Since #1751 `(?f :my/n* ["x" ?q]) (?q = 4)` is refused so too.
It has the cause of F1, and one repair may do for both: keep in the stored form
whether a constant was quoted.

**F4, small. `value_passed` refuses a value and not a pattern of values.** Where
a rule passes a part of a form on by `:my/part*`, `1`, `:k` and `(integer ?z)` are
refused. `[?y ?z]`, `[1 ?z]`, `{:a ?z}`, `{:a ?z ... _}`, `[... ?z]`,
`[(integer ?z) ?q]` and `#{1 ... _}` are accepted and never match, for the same
reason.

What was run:

- 15,000 random rule texts (seeds 31 and 32) by the engine, before and after the
  merges: no answer changed.
- The same kind of texts stored and read back: 218 differ in text. 215 are the
  order in which a map is printed, with the same form. The other three are F3.
- 9,008 texts: none newly refused or accepted. Three have a rule stored under a
  new name, since a tied number is written in its place. One is refused in other
  words.
- 25 selects, among them those that begin with an optional fact, with a subject
  bound by a later premise, by `=`, by nothing, or by each other: rows or a
  refusal as decided on 2026-12-25.

Not judged: 71 random texts, mostly with a name read only under `unless`, are
refused as written and accepted once stored.

### The fixes, and the merge of #1731 and #1817, at `82089d40e` (2026-12-26)

**F2 to F4 are fixed. F1 is fixed for a constant that is the whole value, and
still there for one inside a pattern.**

**F1, serious, what is left.** Silent, as before:

    (deduce (?f :my/n* [?x [4 5]]) (?f :syntax/form `(app/p ?x)))
    (deduce (?f :syntax/expansion* `(app/is))
      (?f :syntax/form `(app/p ?x)) (?f :my/n* [_ [?y ?z]]))

This expands as written and never once stored. So do `{:a [4 5] :b ?x}` read by
`{:a [?q ?r] ... _}`, and, on the reading side, `[[4 5] 6]` read by `[[4 5] ?r]`.
Read back, the inner constant is `'[4 5]`: `operand` takes off the quote of the
whole value, and `text`, which writes what is inside, does not. Two things go
with it:

- `[?x [4 5]]` and `[?x '[4 5]]` are stored under one name, though they answer
  differently. The refusal of a value after `'` looks at the whole value only, so
  it has to look inside too once the quote is taken off there.
- A record inside, `[?x {:a 4}]`, cannot be stored at all: "(quote a: 4) quotes
  more than one form", of a text the author did not write.

**F5, small. A rule that passes a tree written after `'` is not seen as passing a
tree until it is stored.** With `(?f :my/n* '(quote 4))` or `'[sym 4]` in one rule,
`(?f :my/n* 4)` in another is accepted as written and refused in the stored set
(180 of 4,418 cases). It never matches, so the refusal is right and belongs at
the check. From the answers, not from the cause.

What the lead suggested trying:

- `(quote (quote 4))` in a rule: stored and read back, it answers the same.
- A constant that holds only `_`, or `?x`, after `'`: refused when stored, with "deduce:1:…
  has no written form". That is safe, but it names a rule by its hash to an
  author who has just written it. `'(app/o _)` as an expansion is refused so too.

What was run:

- 4,418 rules of constants in an own relation, 47 heads, each read in 94
  ways, with `=` and `unless`; 206 of `option` and types; the 965 of before; 94 of blanks
  and quotes. Written and stored differ silently in 8, all F1.
- 15,000 random rule texts: no answer changed since `f84e45d97`. Stored and read
  back, every one that is accepted both ways answers the same; three did not
  before.
- 9,008 texts: three newly refused, all for `float32` or `float64`; none newly
  accepted.

The merge: the tree is that of a clean merge, but for `float32_class.rs`, one line
of `float_class.rs` and four documents. A macro that writes `float32`, or passes
one on to a claim, is refused by its new message. A form that holds the word as
data is still read.

### The last fixes, at `d6adbaebc` (2026-12-26)

**F1 is fixed for constants of values, at any depth, and so is F5.** Records
inside a pattern can be stored.

**F6, small, the last corner of F1.** A constant list or record that holds a
quoted form is still stored as a tree:

    (?f :my/n* {:a '(a 4) :b 5})    (?f :my/n* ['(a 4) 5])

Each is stored under the name of `'{:a (a 4) :b 5}` and `'[(a 4) 5]`, which answer
differently. Read by `(?f :my/n* ?z)` into `(app/is ?z)`, the record expands
nothing as written and `(app/is {:a (a 4) :b 5})` once stored. Read by
`{:b ?z ... _}` it expands as written and the stored set is refused. The
repair of the last commit fits: refuse at storing a quoted form inside a value
with no variable. With a variable, `[?x '(a 4)]`, it is right.

**The group the lead left: `(?f :my/n* (integer ?z))` beside a rule that passes a
tree.** Cause: a variable named once is `_` once stored, and `value_passed` does not
refuse `(integer _)`, as written either. It cannot answer wrongly: such a premise
matches no tree, under `unless` too, and every case gives the same as written with
`_`. Refusing `(integer _)` as `(integer ?z)` is would make the two agree.

What was run: 1,271 new cases of constants several levels deep, in heads, reads,
`=` and `unless` (none differs silently); the 4,418 of before (none); 42 of quoted
forms inside constants (F6). 15,000 random rule texts, as written and as stored,
and the 9,008 texts: identical to `82089d40e`.
