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

**Measured by a prototype, with today's form taken out.** `wip/1630-switch` at
da200ec35, on #1703 at a98e5fa81: with `PROBE_1630_SWITCH=1` a deductive
rule is stored as its canonical value and read back through `Definition::read`
and `lower`, and today's canonical spelling is not taken. Release build, under
callgrind. Instructions outside the allocator, which the Perf gate holds within
1%:

| scenario | today | the new form | |
|---|--:|--:|--:|
| `rule-install`, 100 rules in one commit | 106.9 M | 115.4 M | +7.9% |
| `rule-commit`, 10 commits of one rule | 88.9 M | 90.6 M | +1.9% |
| `rule-commit-chain` | 95.6 M | 94.0 M | -1.7% |

Allocations: +9.8%, +3.8%, +1.5%. The rows answered are the same. So
`rule-install` and `rule-commit` are over the gate.

This has `canonical` numbering the parts of a definition in place, before its
value is made: 27.1 M in `rule-install`, from 46.4 M. The names do not move.

An earlier estimate here said +18%. It was wrong: a compile today analyses and
plans each rule a second time because it was respelled, and that goes as well.

**Where the rest is.** `canonical` is 27.0 M of 152 M, and is taken once for
each rule installed. Reading a rule back is 28.2 M where it is 30.5 M today, so
opening a replica takes a little less. What is left to try is the reference of
a part without its bytes made first: three of the values `canonical` makes are
made to be hashed alone.

**Is it needed on each install?** Once for each rule that is written, and never
for one that is read: a stored rule is its canonical value, so its reference
says its name. A document submitted again at each start needs the names of its
rules, as it does today, about 0.27 M instructions a rule. To know a document
by a hash of its text would save that and needs a stored map from text to rules
that must not go stale. Not proposed.

**Not settled: some lowered rules read more rows.** The repository's tests run
with the switch on give, for a window of facts over 512 rows:

| `paging_tests` | today | lowered |
|---|--:|--:|
| over a field | 2,517 | 4,776 |
| over a keyed collection | 919 | 1,331 |
| over a derived list | 6,664 | 2,778 |

The cause is not looked into. It is to be found before a stored rule is read
this way. The other failures of that run are of tests that pin today's bytes and
names, of rules a definition does not say yet, and of effects, which the
prototype does not switch; not each was read. The rules that read derived facts
answer as before.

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
