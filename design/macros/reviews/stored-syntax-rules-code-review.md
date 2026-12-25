# Review: rules about syntax stored on a branch, the code

Read at `f73b62eb5` of `claude/project-thread-5mnftx` (first at `2ea7c5f4c`).
Ran `probes/stored-rules.rs` there; it needs a `[[test]]` entry in
`rust/dialog-notation/Cargo.toml`. I wrote its rules with
`:syntax/expansion`, since the driver joined at that commit refuses the
starred one. Its builder was still changing this code, so this is a first
look and not a verdict. Not run: its own tests, whole suites, wasm.

## Has to change

**C1. A rule over a call with named parts is stored, and never matches.**
Ran.

| rule | as written | stored and loaded |
|---|---|---|
| `(app/in {:a ?x})` to `(app/out {:b ?x})`, given `(app/in {:a 1})` | `(app/out {:b 1})` | nothing says what the form is |
| `(app/in a: ?x)` to `(app/out b: ?x)`, given `(app/in a: 1)` | `(app/out b: 1)` | same |

The rule passes `stored` and its check by the driver, and then does
nothing, with no message. `told` gives the driver `(app/out {"b" ?0})`: the
key is text, so the map is one part of the call and not its named parts.
The sync test passes because its pattern has `... ?keys` in the map, and
its forms have no named part in a template. "It reads back the rule it
stored" compares entities, and both spellings store as one value, so it
cannot see this. `stored` has to compare what `told` gives with the rule
that was written, and the test has to expand forms, for a call with named
parts in the pattern and in the template.

## Sent earlier, at `2ea7c5f4c`

- The commit in the repository crate accepts rules the driver refuses.
  `expand_stored` now sets such a rule aside one at a time, which answers
  the peer's half. Its builder is testing it.
- Every rule of a cycle was set aside, so a peer could turn off a rule that
  worked. Its builder says only the newest now is; not pushed when I read.
- A cycle through `:syntax/expansion*` is not seen. It cannot matter until
  the driver can read that relation.
- A step costs two trips, not the one the module comment says.

## Smaller

- `#{}` in a pattern or a template cannot be stored: "a blank member of a
  set". The same rule works where it is not stored. Ran. It is refused at
  the store, so nothing breaks later, but the message does not name the
  cause.
- The name of a rule, `:name`, is dropped by `stored` without a word.
  Reading only.

## Tried, no fault found

- A relation whose name holds a space, a parenthesis or a semicolon cannot
  be an entity, so a peer cannot write text into the rule through it. Names
  such as `app.x/a*`, `app.x/...` and `syntax/warning` pass the value check
  and are refused by the driver, so the rule is set aside.
- Text with quotes, numbers, a quote inside a template, a variable written
  twice, blanks, a list with a rest and runs expand alike before and after.

## The whole, at `16c765ec7`

Ran `probes/stored-hostile-rules.rs`: 21 awkward rules, each stored beside a
good one. C1, `#{}` and the message for it are fixed. Not run: its own
tests, whole suites, wasm. The trip counts are read from its tests, not
measured by me.

**C2. Two rules that clash make every compile of their word slow.** Ran, one
form, `n` other rules for its operator, debug assertions off:

| n | no clash | two rules that clash |
|---|---|---|
| 20 | 0.17 s | 0.59 s |
| 40 | 0.33 s | 1.6 s |
| 80 | 0.66 s | 5.1 s |

`expand_stored` reads the rules again for every one it adds, and does so
again each time an expansion brings a new word. One rule from a peer that
clashes with one already there is enough to set it off, and it stays until
someone withdraws it. Only rules on the relation they clash over need to be
taken one at a time. `Error::Together` names its rules since `b5674bb5b`,
so the newest of those can be set aside and the rest read once more.

**C3. The reason given names no rule.** Ran: "the rules  cannot be evaluated
together", with nothing between. The later commits of the origin branch
may fix it; they are not in this one.

Without any clash, reading costs about 8 ms a rule on each compile, each
rule read alone and then all together. A rule read alone once gives the same
answer every time, so it could be kept by its entity.

Tried, no fault found: a rule that expands to itself doubled refuses its own
form and leaves the budget of the others; a word met only in an expansion is
looked up; rules concluding text, a number or a map; rules with no operator,
an operator with no domain, an unknown relation of syntax or a subject that
is no form are refused where they are stored. Two replicas at one revision
order rules by what the revision holds, so they set aside the same ones. By
reading.

## Documents on a branch, at `8d02e5d1f`

C2 and C3 are fixed. Ran again: 80 other rules take 0.16 s without a clash
and 0.32 s with one, where it was 0.66 s and 5.1 s, and the reason names the
other rule.

Ran `probes/documents-on-a-branch.rs` for `check_on` and `apply`. Not run:
the branch's own tests, whole suites, wasm, and the trips of `check_on`.

**D1. One stored rule can remove or refuse every view of a space.** Ran.
`stored` takes a rule for the operator `view/html`, which is the notation's
own word. A peer stores

```clj
(deduce {:when   #{(?f :syntax/form `(view/html ?head ... ?x))}
         :assert #{(?f :syntax/expansion* `(claim (:n/x any) :demo.n/x))}})
```

and `table.clj` with `table-views.clj` compiles to 72 steps and not 78: all
six views are gone, with no diagnostic. A rule that concludes
`:syntax/error*` for the same operator refuses the document whole. This is
data from a peer changing a document that has nothing to do with it. An
operator with no domain is refused as "Dialog-DB's own"; `view/` has to be
too, where a rule is stored and where one is read from a branch. A document
with a view would then look nothing up for it either.

**D2. A document that defines a rule already in force is refused.** Ran.
`main` stores A, another branch stores B, which closes a cycle with A, and
the two are merged. A form is expanded by A, and warned that B takes no
part. Checking A's own document again refuses A for the cycle. `lay` puts a
rule of the text among the read ones without when it was installed, so it
counts as the newest though the branch holds it as the older. Documents are
applied again as a matter of course, and one rule from a peer is enough to
stop this one. A rule the branch holds has to keep its place. From reading,
the commit does the same, since `refuse_joint` uses `lay`.

Smaller: an ordinary document that names one of the driver's own relations,
`:syntax-form/value`, is refused by both checks and with different words.
Harmless.

No fault found: 37 documents, the fixtures and small ones with mistakes and
comments, compiled by `check` and by `check_on`, on an empty branch and on
one with rules for other words. The two `core-form` fixtures hold rules the
driver does not read and fail `check_on` with an error, where `check` takes them. Of the rest, all
but the one above come to the same steps, diagnostics and places. A word
inside a quoted value starts no expansion. A document's rule beside a peer's
for one form gives both results and the warning that names both.

### Again at `9b970f09e`

D1 and D2 are fixed. Ran the same program: no rule for `view/html` is stored,
the 78 steps are 78, and document A checked again beside the newer rule gives
its 2 steps while B is still refused. The `core-form` fixtures get a refusal
at the form. The other documents are as before.

The claim a commit leaves out: ran `probes/written-again.rs`, on the
volatile store. The rule ends stored once and in force when it is staged and
amended with itself, staged and written again in a second link, retracted
and asserted in one link, retracted and then asserted in an amend or in a
second link, and canonicalized. Asserted and then retracted, it is gone. A
listing a peer took away comes back when the rule is written, and beside a
value that is no rule the rule is written. A rule in a session layer is
refused, so none is left out of the branch for one held there. No fault
found.

## Approval joined, at `bd527a33a`

The merge of the approval of two rules (#1691, `0d90746dd`) with stored rules.
The probe is `probes/stored-approvals.rs`, on the volatile store; it ran. No new
fault.

- Two stored rules are warned of until approved, by a text before or beside the
  form, either way round, and with one of the two rules in the text. An
  approval retracted by an earlier text warns again, and one an earlier text
  wrote into `:session` approves nothing.
- A rule whose template names the relation is refused by `stored`. One that
  writes it by an alias of the reader's own claims is stored, and `check_on`
  refuses what it makes, with no step left.
- `expand_stored` does not refuse that form: it hands it back, for whoever
  calls it to check. Nothing in the crates calls it. Its doc comment should say
  so, or it should refuse as `check_on` does.

The head still has V1 to V3 of `rules-approved-together-review.md`, fixed since
at `6d159697b`. That fix changes the check in `checked.rs` that this branch
moved into `compiled`, so the merge has to carry `unwritten` there: kept as it
is, the old test by mention would let V1 stand for stored rules, and a merge
that compiles would not show it.

Not run: a replica that holds part of the space, the filesystem store, wasm.

## Tests of a part, at `7d47a533d`

No rule answers differently for being stored. `tested` in
`probes/stored-approvals.rs` reads each rule from a text and from a branch and
runs both over 22 forms: six patterns by 35 tests, each in `when` and most
under `unless`. Of 402 rules, 95 are kept by both and answer the same, 207 are
refused by both, and 100 are refused only where they are stored. None is stored
and refused by the reader of a text.

`compiled` has `unwritten`, so a rule cannot approve two others through a
whole document (read, and the earlier `joined` cases still pass).

Small: `` (?x = `name) `` can be written and not stored, and the refusal says to
write it "with no quasiquote". `(?x = name)` is then refused by both. The
advice should say that a comparison with a name is not stored yet.

Not run: the branch's own suites, wasm, and the filesystem store.

## At `deb5b71fd`

The same 402 rules: 95 kept by both and answering the same, 106 refused only
where they are stored. The six new ones are Z1 in
`integration-merge-review.md`. The message for `` (?x = `name) `` is right.

## A rule told by the entity it is stored under, at `45fe9e6e4`

No fault found. The entity no longer depends on how a rule is lowered.

- `probes/entities.rs`: the 1,975 rules answer as before in both evaluators, and
  each has the same entity in both. 81 entities are shared by several texts, and
  each time the texts say one rule (`(1 < ?x)` and `(?x > 1)`, `(?x = ?y)` turned
  round, another name for a variable).
- `probes/entities-by-type.rs`: one rule under claims of `any`, `integer`,
  `natural`, `float` and `text` has five entities. All but `any` are refused by
  `stored`, and a relation kept under `syntax/…` is refused where it is claimed,
  so it cannot be taken for one of syntax once stored.
- The 402 rules read from a text and from a branch still answer the same. Z1 is
  still open here.

A rule with no stored form is told by how it is written, so its approvals lapse
when a later release stores it. The design says so, and the warning comes back.

Not run: the branch's own suites, wasm, and the filesystem store.
