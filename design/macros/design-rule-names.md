# How a rule is named and stored

For #1630, part 6 of the plan of #1613. A plan on paper: nothing of it is
built or run, but where it says so. Read against `feat/notation-integration`
at 12968081a, #1751 at d4a392fc2, #1703 at d7c4ffc80, #1413 at a918bf44d, and
`definition/named.rs` on `claude/project-thread-5mnftx` at 8bbc69da2.

It lands after #1751, #1753 and #1703, and with #1666 or directly before it.

## Problem

A rule's entity is a hash of what the engine makes of it (`rule/reference.rs`).
So the engine's analysis is frozen in the name, a second implementation would
need our inference to name a rule, and a rule says nowhere which release can
read it.

## What a rule gets

| | Today | Then |
|---|---|---|
| Entity | `rule:<reference>` | `deduce:1:<reference>`, `induce:1:<reference>` |
| `dialog.rule/source` | bytes, dag-cbor, format 6 | the canonical value, `(deduce {:version "1" :when … :assert …})` |
| The reference is of | the engine's analysis | that value |

The version is the newest among the constructs a rule uses (decided
2026-12-26), and everything there is now is version 1. So what version 1
writes stays as it is for good.

**What must be in version 1.** Each of these changes what some rule is written
as, and would be a version 2 a day later:

- a number with its type, `(integer 4)` (#1751);
- `(max ?1)` and `(min ?1)` in a write (#1413, below);
- several premises under one `unless`, `(unless #{premise …})` (#1615, below);
- a rational number, where #1211 changes how a number is written;
- whether `=` holds of two missing values (#1584). If it does, #1526 may write
  two variables that are equal as one. If that comes later, those rules change
  their version.

## What is written beside a rule

| Attribute | Kept | Why |
|---|---|---|
| `derives`, `induces` | yes | a query and a commit find rules by them |
| `reads`, `on` | yes | a commit finds what a write can wake |
| `trigger` | yes | an effect is found by what it fires on, in one look-up. The value is in the rule too |
| `dialog.source/names` | yes | the author's variables. It maps the numbers of the canonical form, `?0`, and no longer `~0` |
| `conclusion` | **no** | nothing finds a rule by it |
| `name` | read only | nothing writes it today |

**`conclusion` is read in three places,** and none needs another look-up for
it:

- `Staged::holds_rules` asks whether a store in memory holds a rule: `source`
  says so.
- `session.rs` fetches its range ahead, beside those of `derives` and
  `source`: one range less.
- `withdraw.rs` looks for the same rule under an entity an earlier release gave
  it. A rule in the new form stands under one entity, so for it there is
  nothing to look for: one look-up less. What a rule of 0.5 needs is below.

Trips are counted cold before and after: one rule and one fact, a rule that
reads another, and a retraction.

## What `named.rs` keeps

| | |
|---|---|
| Kept | `spelled`, `version`, `version_of`, `names_definition`, `NamedDefinition`, `Definition::named`, and of `NamedError`: `Newer`, `Forged`, `Unversioned`, `Read` |
| Changed | `Definition::version` answers from the constructs once there is a second version. `named` numbers once, where it now does so twice |
| Goes, unless measured to be needed | `SIZE`, 65,536 bytes. No reason for that number is written down. If reading a large rule turns out to be the cost, it is a limit for the maintainer to set, as the one on numbering is |
| Depends on the question below | `Uncanonical` and `Unnumbered` |

## Is a peer's rule numbered?

Answered on #1630: no, a second spelling is another rule.

Hashing the value shows that it is what its entity names. Numbering it shows
only that it is no second spelling of a rule.

| | A second spelling is refused | It is another rule |
|---|---|---|
| Each rule read costs | a numbering: up to 0.3 s, and far less for every real rule | nothing |
| A thousand costly rules from a peer | about 5 minutes at each open, unless the verdict is kept on this replica: today refusals are held in memory only, 64 of them (`FAILURES`) | nothing |
| Answers | the same | the same: a row concluded twice is one row, and an effect that fires twice writes one fact |
| Retracting the rule by its text | leaves nothing | leaves the second spelling, which is retracted by its entity |
| What a peer gains | | nothing it does not have: a rule with one premise more that always holds is another rule too |

**Proposed: it is another rule.** Then `Alike`, which must not come back at each
open, never comes up when a rule is read. It is raised where a rule is written.
The effect that fires twice is to be tested before this is relied on, also
where it sends a command.

A rule about syntax (#1189) is another matter, since two that match one form
are in each other's way. `NamedDefinition::read` can take the strict way for it.

## The check

**The check lowers the canonical form,** and not the form as written: a rule is
then run in the form it was checked in.

- In the trial for #1751, 4,593 variants of one rule were lowered both ways.
  4,263 are accepted both ways, 299 in the canonical form alone, and 31 as
  written alone. All 31 compare a number with a text through a variable,
  `(?n <= ?t) (?n = 4)`. With the number in its place the engine sees it.
- So those 31 are refused at the check, with the reason, and never after it.
  They could match nothing.
- The premises then stand in one order for every spelling. Where an answer
  still follows their order, one rule at least has one answer.
- **What it costs:** the error is about `?0`. `canonical` has to give back which
  of the author's variables each number is, for the message and for
  `dialog.source/names`. For a constant put in the place of a variable it has to
  say which, or the author reads of a `4` that stands nowhere in that premise.

`definition_lowered.rs` of #1703 is the place for a test that every part put in
the place of every other gives one verdict at the check and once stored.

## `max` and `min` in a write

`:is {:at (max ?1)}`, or `:is (max ?1)`.

- **The grammar has room.** A bare list with a word in front is no data, and
  `max` is no word for a type.
- **Numbering:** nothing speaks against it. The place under `max` is a place of
  its own, so a rule that ranks by one member and a rule that ranks by another
  are told apart before any search.
- **A number tied to the ranked variable stays tied:** `(max ?1)` with
  `(?1 = 4)` is not `(max 4)`. `tie.rs` leaves a fold's variable alone for the
  same reason.
- **In the type:** a write holds which member is ranked and how, beside its
  value, and not as one more kind of term. Then no premise can say it, and two
  in one write cannot be built.
- **Refused by `read`:** two in one write; one in a retraction, in an `induce`,
  or under `claim/many` (#1413 refuses all four); one beside a fold.
- **Lowering:** to `elect` of the write, which #1413 adds. Read, not tried.

## Several premises under `unless`

#1615 makes `(unless (_ :r/path ?p :r/concept _))` one fact that must not hold.
The form has no word for it (`Unsayable::Together`), so such a document would
pass the check and have no `Definition`. What was run is
[on #1613](https://github.com/dialog-db/dialog-db/issues/1613#issuecomment-8081342057).

Taken by the coordinator, and on #1351 for the maintainer to confirm:
`(unless #{premise …})`, not all of these together. It is a pull request of its
own on `definition/`, after #1751 and #1615 and before #1664.

- A set of one is written without the braces, and a premise said twice in a set
  is said once. So `(unless #{P P})` is `(unless P)`.
- The order of the members changes no name.
- A blank subject is said once for the set: a variable that stands in the set
  alone, as the subject of its facts. It is not `_`, which would lose that the
  facts are of one subject. In a set that comes down to one member it is `_`
  again.
- Any other variable named in the set alone is refused at the check, as it is
  now.
- `Unsayable::Together` goes.

A 0.5 rule loses an optional field under `unless`, which 0.5.0 never looked at.
`upgrade_rules` warns where it had a value (#1666).

## Who reads what

- **`source_bodies`** (`rules.rs`) keeps bytes and drops the rest without a
  word. It has to take values: a list that opens with `deduce` or `induce` is
  judged as a rule, and bytes are a rule of an earlier release.
- **A build of 0.6 from before** drops the new value in the same way. It opens
  and answers without the rule, and does **not** report it. That cannot be
  changed in what is out already.
- **0.5.0** has no value that holds others (`Value` in `dialog-corpus`), so it
  may fail to read the row, and with it the relation the rule derives. To be run:
  a 0.5.0 replica that pulls one such rule. If it fails, it goes in the
  changelog as it is.
- **A rule stored by a build of 0.6 from before** is set aside as `Older` and
  reported, and is not migrated (taken on #1351).
- **A rule of 0.5** is moved by #1666. Retracting one by its text finds nothing
  before that, since its new entity was never stored, and the migration then
  installs it. So the migration has to run first, or a retraction has to look
  under `derives` for bytes while there are any. That is for #1666 to settle.

## What goes

`rule/canonical.rs`, `rule/reference.rs` and the writer of `body.rs`. The reader
of `body.rs` stays for #1666. `(retract rule:…)` in the notation takes the new
entities, and the old ones for as long as they can be stored.

26 files hold a `rule:` entity written out. Those that pin what an earlier
release stored stay as they are.

## Cost

**Measured, and it does not hold as the code is.** The probe is
`wip/1630-install-cost` at 870efd39f, on integration at 242bcf518: each
deductive rule that is installed also gets its definition, its canonical value
and that value's reference, beside all that is done today. Release build, under
callgrind.

Instructions outside the allocator, which the Perf gate holds within 1%:

| scenario | today | with the new form beside it | |
|---|--:|--:|--:|
| `rule-install`, 100 rules in one commit | 107.3 M | 142.1 M | +32.5% |
| `rule-commit`, 10 commits of one rule | 88.9 M | 92.4 M | +3.9% |
| `rule-commit-chain` | 95.6 M | 99.1 M | +3.7% |

What today's form costs goes away in return. All instructions, the allocator's
too, in millions:

| | `rule-install` | `rule-commit` |
|---|--:|--:|
| New: definition of the rule | 1.3 | 0.4 |
| New: `canonical` | 46.4 | 4.5 |
| New: reference, as it is written | 5.3 | 0.5 |
| New: read and reference, as it is read back (the same rules, estimated from one read) | 10.3 | 1.0 |
| **New, together** | **63.3** | **6.4** |
| Goes: `canonicalize_writes` | 21.2 | 1.0 |
| Goes: `writes_rule`, the reference of today | 11.4 | 1.1 |
| Goes: encode and decode of the body | 5.8 | 0.6 |
| **Goes, together** | **38.4** | **2.7** |
| **More** | **24.9** | **3.7** |
| of the whole scenario | **+18%** | **+3%** |

"Goes" is the most that can go: if the engine still needs its own canonical
order to plan, less does. Not measured: making a rule for the engine out of a
definition that is read. A stored body grows from 156 bytes to 191 in
`rule-commit`.

**Where it is.** `canonical` is three quarters of the new cost, and two thirds
of that is `numbered`. Its code goes over the composite value, and each step
into a composite copies the part it steps into, so a leaf is copied once for
each level above it. Going over the parts of the definition instead, and
encoding once at the end, takes most of that away. How much is to be measured.
It is a change inside `definition/canonical.rs` and changes no name.

## Tests

- Moved in from `spike/core-form-names-a-rule`: `version.rs` and `scan.rs`, the
  order of versions across `y`, `z0`, `zy`, `zz0`, and one version as one range
  of the tree.
- One rule with `5.0` and one with `5`, on two replicas that sync: one entity,
  one body, and a retraction on either takes it from both.
- Written as a peer writes, on the volatile and the filesystem provider: a rule
  of a newer version, one under an entity it does not hash to, one with no
  version, one that is no rule, one that is past the bound, and a second
  spelling. Each time the replica opens, the rest answers as before, and
  `dialog.rule/error` says which kind it is.
- A rule refused at the check writes nothing, with the error of its own.
- A store of a build from before opens, and its rules are reported.

## Order

1. Measure: an install that builds the value and its reference. Done, see Cost.
   Then `canonical` made cheaper, and measured again.
2. `named.rs` lifted, with `(max …)` and what is taken for `unless`.
3. The check lowers the canonical form, with the author's names in the errors.
4. The switch: the entity, `source`, the readers, `conclusion` out.
5. #1666, in the same pull request or directly after.

## Open

| | Who |
|---|---|
| Several premises under `unless` as a set: taken, to confirm | the maintainer |
| `=` of two missing values: taken as "it holds" (#1821), to confirm | the maintainer |
| The limit on numbering, 262,144 steps (#1351) | the maintainer |
| `SIZE` | goes, unless a measurement speaks for it |
| What an install may cost more, if `canonical` made cheaper still does not hold | the maintainer |
