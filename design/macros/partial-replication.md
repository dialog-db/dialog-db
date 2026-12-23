# Rules about syntax on a partial replica

Status: a spike's report, 2026-12-23, rewritten after the spike ran. What
the maintainer decided on that day is marked **Decided**. Everything else is
open. Each section says what the code does today (with file and line, read
on the branch `spike/syntax-rules-partial-replica`, which stands on
`feat/syntax-rules-one-matcher` at `5895d75`), what was run, what is not
known, and a proposal. Proposals are marked **Proposal**. Calls taken
without the maintainer are marked **Taken, to confirm**, with the
alternative.

Paths are under `rust/` unless they start with `guide/`, `notes/` or
`design/`. I did not read `origin/main` or `origin/feat/notation-integration`:
everything cited is on this branch, at its head.

## The question

The maintainer, of the inverted design (a driver matches each form against
every pattern of the form's operator word, keeps what matched as facts in
memory and asks the engine what the rules conclude): "What worries me the
most is whether inversion snuck in assumption that we work with full replica
? Because we don't we work with partial on demand query driven replication
and that means syntax rules that are not used should not be replicated".

## The answer in short

**Does the inverted design assume a full replica? No. It holds on a partial
replica with an index by word and by relation, and nothing in the driver,
the engine or the store had to change to show it** but four names added to
the list of what the engine writes under `dialog.`
(`dialog-corpus/src/tree.rs`, `ENGINE_WRITTEN`). The spike below is that,
built and run, with one condition and three costs.

What was asked, answered plainly:

1. **A cold replica compiles a form with the rules of its words alone**,
   through the driver unchanged, and gets what the driver gives from the
   same rules as text. Shown for the fifteen rules of the port, for a word
   whose expansion is another word's form, for two rules that disagree, and
   for a word with no rule.
2. **The compile's own query does not read the engine's rule index.** The
   driver asks about forms held in memory on no branch
   (`dialog-notation/src/syntax_rules/engine.rs:477-496`). Asked through the
   replica's own env it fetched nothing (asserted). So the whole
   `dialog.rule/derives` read of a first derived read
   (`dialog-repository/src/repository/branch/session.rs:3128-3182`) is not
   triggered by a compile, though the lowered rules conclude derived
   relations.
3. **Speculative fetches change nothing.** With the default budget and with
   a zero budget a compile made the same 15 requests. Its reads are plain
   selects, which ask for no hint. The finding of section 2, a hint that
   fetches every ordinary rule's body, cannot reach this family while it is
   outside `dialog.rule/*`.

The condition:

- **Rules with no pattern are kept in the same family, as text.** Three of
  the port's fifteen are such rules (`app.do/writes-assert`,
  `app.do/writes-retract`, `app.do/derives`). They are found by the
  relation they conclude and the driver runs them. The maintainer's
  decision is that they are ordinary rules. *That* design is not what
  holds here: the driver cannot reach a rule stored under `dialog.rule/*`
  (section 3), and reaching it through the engine would bring the whole
  `derives` read into every first compile. This is decision 7, and it is
  the one place where what was decided and what was shown differ.

The costs:

- **"Not replicated" is true by the block, not by the rule.** A rule's
  entity is a hash, so a word's rules are scattered. With 4,020 bodies
  stored, compiling one form of `app/do` (16 texts) made 15 requests;
  reading every rule by entity takes 34, and after the compile it still
  takes 22. So one word's sixteen rules brought about a third of all the
  blocks of rules. With 428 stored the compile made 8 requests.
- **A form's rules are not known before it is expanded.** `(app/tag …)`
  expands to `(app/do …)`, so the compile reads the index again for the new
  word and expands again from the start. Handled, by rounds.
- **Every word of a form is a read**, the notation's own among them: for a
  form of `app/do`, `assert`, `retract` and `induce` were three of nine
  index reads and found nothing.

And found the obvious way, the assumption would have been real:

- `Rules::of` builds its tables from *all* the rules it is given
  (`engine.rs:236-321`, `lower.rs:394-412`). Given every stored rule it
  needs a full replica of them, and it is slow before it is large: 53
  rules took 0.14 s to build, 103 took 0.35 s, 203 took 1.1 s, 403 took
  3.9 s (measured once, in the spike file as it was at commit `a0b24de`,
  not profiled).
- Found by the relation concluded, as ordinary rules are, every rule about
  syntax is one key's range, since they all conclude the same few
  relations (section 2: 1,024 rules, every body fetched by one read).

Inversion is what makes the word a key: a compile knows the form's word
before it reads anything.

## The spike

### What was built

`dialog-notation/src/syntax_rules/store.rs` (new, behind the `repository`
feature), and four names in `dialog-corpus/src/tree.rs`.

1. **A stored form.** A rule about syntax, or a claim, is kept as written.
   On the entity `rule:<reference of the body>`:

   | Attribute | Value | One for each |
   |---|---|---|
   | `dialog.syntax.rule/source` | bytes: `{format, language, rule}` | entity |
   | `dialog.syntax.rule/takes` | `word:<operator>` | word a pattern applies |
   | `dialog.syntax.rule/concludes` | `on:<relation>` | author's relation concluded or claimed |
   | `dialog.syntax.rule/reads` | `on:<relation>` | author's relation a premise reads |

   `install(text)` works all four out of the text: the words from
   `Lowered::words`, the relations concluded from the rule as the lowering
   read it, the relations read by walking its premises outside any
   template. It is a statement a transaction asserts, so a library and its
   index land in one commit.
2. **The write scope.** The four names are under `dialog.`, so an
   application's write is refused at the commit with `ReservedRelation`
   and writes nothing (`tree.rs:1921-1927`; test
   `an_application_may_not_write_the_index`). `install` records them as
   the engine's own (`Update::record`), which a commit writes under
   `WriteScope::Machinery`; for that the names are on `ENGINE_WRITTEN`.
   **Taken, to confirm.** The alternative is a machinery stream as
   attribute declarations use (`tree.rs:1699-1709`), which no statement
   can reach. Recording is what any Rust linked into the replica can also
   do: the test's `Forged` statement writes the same names.
3. **Words as entities.** `word:` and the word, every byte that is not a
   letter, a digit or one of `. - _ /` written `%xx`. `+` is `word:%2b`,
   `<=` is `word:%3c%3d`, `app/do!` is `word:app/do%21`. Each parses, and
   fourteen different words gave fourteen entities
   (`every_word_is_an_entity`).
4. **Claims.** Kept in the same family as their text, indexed by the
   relation claimed, found by the same walk. See "What in it is a
   substitute".
5. **`Rules` from a store.** `Library::expand(forms)`: for each word
   applied anywhere in the forms, `takes is = word:W`; each entity found,
   read by entity; for each relation it concludes or reads,
   `concludes is = on:R`; until nothing new is named; then `Rules::of` and
   the driver's `expand`, with the replica's env. If a result holds a word
   not looked up, its rules are read and the forms are expanded again from
   the start.
6. **A rule that cannot be used.** An entity the index led to is checked
   on the facts read with its body, at no further fetch: the body is
   there, it is what the entity names, it is in a format and a language
   this build reads, and its index entries are exactly what its text says.
   What happens otherwise is one function, `store::verdict`. As built it
   refuses (decision 5); `Library::deciding` swaps it, and both are tested.

### What it shows

`dialog-notation/tests/spike_partial_replica.rs`, seven tests, on a local
S3 server through the crate's two-peer fixture. A writer installs and
pushes. A reader pulls with `Download::MinimalRanges` and holds no block.
Fetches are `hydrate::Hydrate` effects counted by `Counting`.

| | Test | Result |
|---|---|---|
| (a) | `it_compiles_a_form_with_the_rules_of_its_words_alone` | The branch holds the port (5 claims, 15 rules), `app/tag` (1 rule), `app/greet` (2 rules) and 400 rules of 400 other words. Compiling a form of `app/do` reads 16 texts: the 8 rules whose pattern applies `app/do`, the 3 with no pattern, the 5 claims. Not the 4 rules of the words over `app/do`, and nothing of another library. Asserted on the entities read. 8 fetch requests, 9 index reads. |
| (b) | the same test | The result equals what `Rules::read` of the port's text gives (`Expanded: PartialEq`). The port's 14 forms compiled together read all 20 of the port and nothing else, and equal the text's results. |
| (c) | `it_reads_both_rules_of_a_word_that_disagree` | Both rules of `app/greet` are read; the form is refused with `Error::Several` naming `greet/hello` and `greet/hi`, equal to the refusal from text. 1 index read, 3 fetch requests. |
| (d) | `a_word_no_rule_takes_costs_one_read_of_the_index` | 1 index read, nothing found, no text read, 2 fetch requests (asserted at most 3: the path to one leaf). See below for what is reported. |
| (e) | the first test | A second compile of the same form, by a `Library` that remembers nothing, fetches nothing. |
| (f) | `it_leaves_the_other_rules_on_the_remote_with_hints_on_and_off` | 4,000 rules of other words beside the port. 15 fetch requests with the default budget and 15 with a zero budget. Reading every rule by entity takes 34 cold and 22 more after the compile. |
| | the first test | A form of `app/tag` reads the port's 16 and the rule of `app/tag`: the second word is found a round later. 7 fetch requests. |
| | the first test | The driver's `expand`, given the replica's env, fetches nothing. |
| | `a_rule_that_cannot_be_used_refuses_the_form_or_is_set_aside` | Three writes made below the commit's check: an index entry with no body; a body in language 2; a rule indexed under a word its text does not apply. Each is read and named with its reason. Refusing: the form is refused naming the entity. Setting aside: the form compiles to what the text gives. |

Counts are from two runs and were the same in both. They are printed, not
asserted, but for (d)'s bound, (e), and (f)'s equality and inequalities.

### (d) does not report `Unknown`, with or without a store

The briefs expected "today's `Unknown`". `Error::Unknown` is raised for a
form whose word *has* rules that conclude nothing about it
(`engine.rs:701`). A form of a word no rule takes "stands for itself"
(`engine.rs:614-626`) and the driver returns it unchanged, from a store and
from text alike. The refusal an author sees comes after, from `check`:
"nothing says what (app/nobody 1) is" (printed by the test).

### What the earlier version of this document guessed wrong

- **"The test cannot be written yet: four pieces are missing."** The four
  pieces are about 450 lines in one new module, and the driver took them
  without a change.
- **That the driver would need an async constructor of its own.** It does
  not. The reads happen before `Rules::of`, which stays synchronous.
- **That compiling by word fetches little.** One word's rules are a third
  of the rule blocks at 4,020 bodies. The first version said "the path to
  one leaf, then up to one leaf a rule" and did not say that this is most
  of what there is until the store is large.
- **That a rule with no pattern might be found by the engine's own walk.**
  Not shown and not needed here: the family's own index by relation finds
  it. Whether it *should* be an ordinary rule is the open decision.
- **That the version should be a fact of its own.** It is in the body's
  envelope, outside the text, and is read before the text is parsed. That
  is enough; see section 5.

### What in it is a substitute, and what is coarse

1. **Claims.** A claim is kept as its text in the rules' family. The real
   answer should be the declaration the engine already keeps for an
   attribute (`dialog.attribute/*`, `tree.rs:1699-1716`), read by the
   relation's name. I did not find how a relation's notation name maps to
   that declaration, or any read of it in `dialog-notation/src`, so I did
   not build on it.
2. **Rules with no pattern** are in the family, not ordinary rules (the
   condition above).
3. **The refusal is of the whole compile.** One unusable rule refuses every
   form given to `expand`, not only the forms of its word. **Taken, to
   confirm.** Narrowing it needs each rule traced to the words that led to
   it.
4. **The walk follows relations concluded as well as read**, to find their
   claims, so it also reads every rule that concludes a relation a found
   rule concludes. That is more than the lowering needs.
5. **Nothing is remembered between compiles** but the blocks. Each compile
   reads the index and builds the driver's rules again, each round.
6. **`rule:` is also the prefix of an ordinary rule's entity**
   (`dialog-query/src/rule/deductive.rs:877-886`). Nothing I read finds
   rules by that prefix, but I did not search for it.
7. **Retracting a library** (`Installed` retracts what it asserts) is
   written and not run.

## 1. How partial, on-demand replication works today

### What the code does

- **A replica holds blocks of a tree, and only those its reads reached.** A
  pull that adopts a head "by reference" reads no nodes
  (`guide/src/sync.md`, "Pull": "He reads no nodes to do it. The nodes
  arrive later, on demand, as his queries walk through them"). When a read
  reaches a node the local archive lacks and the branch has a remote, that
  one block is fetched and kept (`guide/src/storage.md:67-69`, `:95`).
- **The grain is a tree node, reached by a key range.** Facts are stored
  three times, in the orders EAV, AEV and VAE (`guide/src/keys.md:40-42`).
  A selector becomes one inclusive key range in one order
  (`dialog-corpus/src/tree.rs:1572-1647`): by entity where the entity is
  exact, otherwise by value where the value is constrained, otherwise by
  attribute. A read fetches the nodes on the path to that range and the
  leaves under it. It is not by attribute, by entity or by rule as such: it
  is by whichever blocks hold the range, so a neighbour in the same leaf
  comes along and a fact in another order does not.
- **What triggers a fetch is a read**, plus hints. A query may hint ranges
  "worth fetching ahead of demand", executed by whichever evaluation is
  polling (`dialog-repository/src/repository/fetch.rs:1-29`). A hint
  unfinished when its query ends goes back to the queue for the next query
  (`fetch.rs:25-29`). A zero budget turns hints off
  (`fetch.rs`, test `it_refuses_hints_and_flows_demand_with_a_zero_budget`).
- **How much a pull brings is chosen at the pull**
  (`dialog-repository/src/repository/branch/download.rs:55-108`):
  `MinimalRanges` (nothing), `QueriedRanges` (the leaves this replica
  already holds, as the new revision has them), `Operational`, `Ranges`,
  `Everything`.
- **A range read at one root is the same on every replica.** Blocks are
  named by hash and the tree reader checks each one
  (`guide/src/storage.md:95`). Two replicas at one root that read one range
  get the same facts or an error; neither gets a subset.
- **A block that cannot be had is an error, not an empty range.** A local
  miss with a route whose remote could not be loaded "fails the miss naming
  it", and with no route the `None` "would surface downstream as a bare
  \"Block not found\""
  (`dialog-repository/src/repository/archive/hydrate.rs:102-113`).

### Not known

- I read that comment and not the path from a `None` to the error a query
  returns. Section 4 depends on a read never answering as if the range
  were empty.

## 2. How rules are stored, found and assembled today

### What the code does

- **Stored as facts on a content-addressed entity.** Installing a deductive
  rule writes, on `rule:<hash of its canonical spelling>`
  (`dialog-query/src/rule/deductive.rs:877-886`):
  `dialog.rule/source` (the body, bytes), `dialog.rule/conclusion`, one
  `dialog.rule/derives` for each attribute it concludes and one
  `dialog.rule/reads` for each attribute its body names, each valued
  `on:<relation>` (`dialog-query/src/rule/statement.rs:432-463`, the
  attributes at `:36-95`).
- **Found by the relation concluded, by a point read.** "Rules are found by
  attribute" (`dialog-repository/src/rules.rs:7-15`). The lookup is
  `dialog.rule/derives is = on:<relation>` (`rules.rs:140-144`), a VAE
  range, then `dialog.rule/source of = <rule>` for each rule entity found
  (`rules.rs:157-159`), an EAV range each, issued together
  (`session.rs:2688-2722`). Every rule under the key has its body read.
- **Assembly follows the closure, not the branch.** The rule set of a
  concept is its own rules and those of every relation its rules' premises
  read, transitively (`session.rs:4224-4233`, "every concept referenced
  (transitively) by a resolved rule's concept premises contributes its own
  resolved rules"). Rules of unrelated relations are not read by this walk.
- **But two reads are of every rule.**
  - `gather_derivations` reads the whole `dialog.rule/derives` attribute
    range of every line, once per rule key, to learn which relations are
    derived at all (`session.rs:3128-3182`; kept per key at `:3101-3118`).
    Any plain read of any relation asks it
    (`dialog-query/src/attribute/query/dynamic.rs:431`). The existing test
    `it_pays_one_read_of_the_rule_index_on_a_cold_replica` (`fetch.rs`)
    pins this as "the base and one read of the `derives` index".
  - A cold lookup hints the whole `conclusion`, `derives` and `source`
    attribute ranges, with the stated reason "The region is small — rules,
    not facts" (`session.rs:2649-2670`; test
    `it_hints_the_rule_region_when_resolving_cold`, `session.rs:4929`).
- **Also of every rule, on other paths:** a commit scans all of
  `dialog.rule/on` and `dialog.rule/reads` once per head
  (`dialog-repository/src/repository/branch/transaction/induce.rs:1038-1072`),
  and a query of `dialog.rule/quarantined` reads every stored body
  (`session.rs:3673-3698`, `:3735-3767`).
- **Any change to any `dialog.rule/*` fact renames every rule set.** A line
  is keyed by its "rules root", the newest tree whose commit changed a rule
  fact (`rules.rs:521-541`, `:102-105`), so one install anywhere makes
  every replica gather and assemble again after its next pull.
- **What is stored is not what the author wrote.** The body is the rule's
  canonical spelling in an envelope naming its format, now 6: "What the
  author wrote is not stored" (`dialog-query/src/rule/body.rs:1-14`, `:70`).
  A body in a newer format than a release reads is inert there and reported
  (`statement.rs:104-113`, `dialog.rule/invalid`).

### Run: which rules a cold replica fetches for one derived read

Three tests added to `dialog-repository/src/repository/fetch.rs`, on the
existing fixture (an origin pushes to a filesystem remote; a replica adopts
the head with `Download::MinimalRanges` and holds none of the tree). Each
origin installs 1,024 rules in one commit. Fetches are `hydrate::Hydrate`
effects counted by the `Counting` env.

A count is of fetch requests. Reads made one after another count blocks
exactly. Requests issued together for one block each count, so the count of
a derived read, which reads rule bodies together, is an upper bound on its
blocks.

| Test | Origin's 1,024 rules | The replica | What was counted |
|---|---|---|---|
| `it_fetches_the_rule_of_the_relation_read_and_leaves_the_others` | each derives a relation of its own | takes no hints | The derived read made 9 fetch requests. After it, the whole `derives` index reads with 0 fetches, and the read's own rule body with 0. Reading every rule's body by entity then fetches 17 blocks; on a replica that holds nothing it fetches 20. |
| `it_fetches_every_rule_of_a_relation_they_all_derive` | all derive one relation | takes no hints | The derived read made 2,008 fetch requests. After it, reading every rule's body by entity fetches 0. |
| `it_fetches_every_rule_body_by_hint_when_one_rule_is_read` | each derives a relation of its own | default hints, walked to the end | The derived read made 31 fetch requests in one run and 23 in the other. After the hints, the whole `dialog.rule/source` range by attribute reads with 0 fetches (9 cold). Reading every rule's body by entity still fetches 17 blocks. |

What they show:

- A derived read fetches the body of the rule it needs and leaves the
  others: on demand, by the block. 17 of the 20 blocks holding rule bodies
  by entity stayed on the remote.
- The same read fetches the `derives` entry of every rule.
- Rules that all conclude one relation are all fetched by one read of it.
- With hints, every rule's body is fetched, in the attribute order. The
  entity order, which is the one a rule lookup reads a body by
  (`rules.rs:157-159`, `tree.rs:1603-1610`), is left as it was: 17 blocks
  still to fetch. So the hint replicates every rule body and, in this run,
  saved a later lookup nothing. The comment at `session.rs:2650-2657`
  expects it to make deeper lookups local. This is a finding about the
  engine's rule lookup as it is on this branch, measured once here, and not
  looked into further.

### Not known

- Whether the hint helps the index lookup by value (VAE). The third test
  measured bodies by entity only.
- How many distinct blocks the derived reads fetched: the counts above are
  of requests.

## 3. What that means for rules about syntax

### What the code does today

- The rules in force for a text are the notation's own and the text's own:
  "[`Rules`] holds the rules of one text"
  (`dialog-notation/src/syntax_rules.rs:16`); `Rules::of` refuses a form
  that is neither a `deduce` nor a `claim` (`engine.rs:181-196`); the forms
  are held in `Ephemeral::new()` and asked through
  `QueryLayer::from(memory)`, a read with no branch line
  (`engine.rs:477-496`). The design record says the same: "The
  implementation does not yet read rules about syntax from a replica's
  state" (`design/macros/design-clauses.md` on
  `claude/spec-001-inner-forms`, line 592).
- Every pattern applies a word, or the rule is refused
  (`lower.rs:908-913`). The driver already indexes patterns by word and
  matches a form against its word's patterns alone (`engine.rs:236-262`,
  `:402`). So the key of a word index exists in every rule.
- A lowered rule reads relations only the compiler makes
  (`syntax-match.<id>/…`, `lower.rs:608-625`), so it means nothing in a
  store. The engine refuses a rule that holds a formula supplied from
  outside it, for that reason
  (`dialog-query/src/error.rs:393-401`, `SuppliedInRule`).
- How a rule is lowered depends on the other rules: a premise reading a
  relation lowers differently when a rule that gathers concludes it
  (`lower.rs:394-412`, used at `:1023` and `:1174`).
- The claims of an author's own relations come from the text too
  (`engine.rs:186`). `check` reads definitions from an `Analyzer` the host
  holds in memory (`dialog-notation/src/analyze.rs:343-368`, `:393`), and
  the notation's `syntax/analyze` ignores the facts it is offered
  (`dialog-notation/src/supplied.rs:136`).

### (a) Found as ordinary rules, by the relation they conclude

To compile `(app/do …)` the driver asks `:syntax/expansion`,
`:syntax/induction*`, `:syntax/deduction*`, `:syntax/claim*`,
`:syntax/error*` and `:syntax/warning*`. Each is one `derives` key. By
`session.rs:2688-2722` every rule under a key has its body read. So:

- **Fetched:** the body of every rule about syntax in the database that
  concludes any of the six, whatever its word; then the closure of every
  relation any of them reads.
- **Not fetched:** nothing that is a rule about syntax.
- **A word never seen:** costs the same as a word with fifteen rules.
- **Closure:** found, by the existing walk, and it is the closure of
  everything.

The second test above is this case on ordinary rules. (a) is a full replica
of the macros, reached by a point read.

### (b) Found by the word, then by relation

**Proposal.** A rule that reads a form is found by an index from the word
its pattern applies to the rule. To compile `(app/do …)`:

1. Read the index at `app/do`: one VAE range. It gives the entities of the
   rules whose pattern applies `app/do`.
2. Read the body of each: one EAV range a rule, together.
3. For each relation those rules read that is not `:syntax/form`
   (`:app.do/assert*`, `:app.do/writes*`): read the rules that conclude it,
   by the relation. Among them are rules with a form pattern (already held
   if their word is `app/do`; dropped, once read, if their word is not in
   the text, since no form of the text can fit them) and rules with none
   (`:app.do/writes*` from `:app.do/assert*`). Repeat to a fixpoint.
4. Read the claims of the relations in that closure.
5. Hand that set to what `Rules::of` does today.

- **Fetched:** the index leaf for `app/do`; the bodies of its rules; the
  bodies of the rules concluding the relations they read; their claims.
- **Not fetched:** any rule whose pattern applies another word and that
  concludes no relation in the closure. With today's fixture
  (the head commit's message) a text of `app/do` forms fetches eleven of
  the fifteen rules and none of `app/assert-each`, `app/retract-each`,
  `app/derive-each`, `app/derive`.
- **A word never seen:** the same read answers "no rule takes this word".
  It is still a read: an empty range is fetched to be known empty. Every
  distinct operator word of a text is one index read, core words and
  misspellings included, so the reads go out together and the index must
  be clustered (section 5).
- **An expansion to another word:** known only after the round. The next
  round reads the index for the new word. The loop of rounds is already
  the driver's (`syntax_rules.rs:31-40`), so each round may fetch.

The spike runs these steps and they
give the full result in each case it tries.

**Step 3 is needed for more than the rules that fire.** A rule of another
word that concludes a relation this word's rules read contributes no fact
(no form fits it), but it changes how they are lowered: an `unless` of a
relation "that a rule which gathers concludes" is refused
(`lower.rs:1168-1181`), by a survey of every rule given
(`lower.rs:394-412`). Without step 3 the same form would be accepted in a
text of one word and refused in a text that also has a form of the other.
So the index by word alone is not enough: the rules about syntax that
conclude an author's relation must be findable by that relation too.

**A rule with no form pattern that concludes a `:syntax/…` relation**,

```clj
(deduce (?f :syntax/error* "an app/do that writes nothing")
  (?f :app.do/empty true))
```

is found by no word, and backward only from `:syntax/error*`, which is (a).

- **(b1)** It is refused where it is written: every rule that concludes a
  `:syntax/…` relation reads the form by a pattern. The fifteen rules of
  the fixture already do.
- **(b2)** Walk forward as well, from each relation a found rule concludes
  to the rules that read it.

**Taken, to confirm: (b1).** It follows from the maintainer's definition
below: a rule with no `:syntax/form` premise is an ordinary rule, and an
ordinary rule may not conclude a relation only the notation lays
(`dialog-repository/src/rules.rs:1259-1273`).

### Decided, 2026-12-23, and what was checked against it

**Decided.** A rule is about syntax when its own text has a
`(?f :syntax/form …)` premise. That is recorded as a `dialog.`-prefixed
fact dialog writes when the rule is installed, and the fact is the index by
word: one a word a pattern of the rule applies. A rule with no pattern that
concludes an author's intermediate relation is an ordinary rule, found as
the rules of any derived relation are.

Checked:

- **A partial replica does find an ordinary rule by the relation it
  derives, on demand.** Run: section 2's first test. The read of a derived
  relation fetched its rule's body and left the bodies of the other 1,023.
  It also read the `derives` entry of all 1,024.
- **The compile cannot lay a stored ordinary rule over its query today.**
  The driver asks through `QueryLayer::from(memory)`, the forms' own
  memory and the rules it lowered, on no branch (`engine.rs:477-496`). A
  rule stored in a branch is outside that read. Two ways to finish it,
  neither built or run:
  1. Ask on the branch's line with the forms' facts laid over it, so the
     engine's own lookup finds the stored rule. Then the first compile on a
     replica pays the engine's whole-`derives` read (section 2).
  2. Read the stored rule by `dialog.rule/derives` and add it to the
     driver's layer, as it adds its own (`engine.rs:314-318`).
  Either way three things are open. The survey needs to know whether a
  stored rule gathers (`lower.rs:387-388`), which nothing stored says. What a
  rule that gathers concludes "answers in a layer that depends on the
  rule" (`lower.rs:1175-1176`, `engine.rs:288-292`); whether a stored one
  does the same over the forms' memory is interim call 17. And the stored rule and the lowered ones must name the relation
  by one attribute, which holds only if both were compiled under the same
  claim.
- **What the spike did instead:** kept the rules with no pattern in the
  rules' own family as text, found by the relation they conclude, and gave
  them to the driver, which lowers a rule with no pattern as it does any
  other. Three of the port's fifteen rules are such. That shows the walk
  finds them and the driver runs them. It does not show the decided
  design.

### Not known

- How a compile learns the claims of a peer's relations. I found no read of
  `dialog.attribute/*` in `dialog-notation/src`, and in
  `dialog-notation/tests/retract_rule.rs:698-699` the peer that pulled
  submits the claims itself before it reads.
- Whether a stored rule may take a word the notation defines (`assert`,
  `induce`). If not, a compile need not look those up. In the spike they
  were three of the nine index reads for a form of `app/do`.

## 4. Convergence

The requirement (the maintainer, 2026-12-23, recorded in
`design-clauses.md`): "if two replicas evaluated same forms from same state
they should converge and not diverge".

### What the store guarantees today

At one root, one key range reads the same on every replica, or fails
(section 1). So a set defined as *a range of an index at a root* is the
same for both. That holds for (a) and (b) alike: under neither can one
replica see rule A and another A and B *at the same root*, as long as "the
rules of a word" means "the index range", and never "the rules this replica
happens to hold".

### Where two replicas at one root could still differ

1. **Compiling from what is held.** If a compile used the rules already
   local when the remote is unreachable, one replica compiles with A and
   the other reports A and B in conflict. **Proposal:** a compile whose
   index read or body read cannot complete fails with the read's error and
   compiles nothing. Offline compiling of a word is possible exactly when
   its index range and bodies were fetched before.
2. **A rule one release cannot read.** Today such a rule is inert and
   reported, and the rest answers (`statement.rs:104-113`). For data that
   is the design principle. For a rule about syntax it is divergence: the
   older release compiles with A, the newer with A and B. **Proposal:** a
   rule filed under a word of the text that this release cannot read
   refuses the *form*, naming the rule and why. Refusing is not diverging:
   nothing is compiled, and nothing accepted fails later.
3. **An index entry and a rule that disagree.** They are separate facts of
   one entity. *Partial replication cannot part them:* at one root, the
   read of an entity is one range and gives both or an error. *A writer
   can:* see "Where the reservation is enforced" below. **Built:** a rule
   is used when its body is there, is what the entity names, reads in this
   build, and its index entries are exactly what its text says. Each test
   is a function of the root and the build, made on the range the body is
   read from, at no further fetch. What happens to one that fails is
   decision 5; either way every replica that reads it does the same.
   - *An index entry and no body:* read and seen. Run.
   - *An entry under a word the text does not apply:* read by a compile of
     that word and seen. Run.
   - *A rule with an entry missing for a word it applies:* no compile of
     that word finds it. A compile that reaches it another way (another of
     its words, a relation it concludes) sees the mismatch. Not run.
   The alternative, using the rule under the words its entries do name, is
   the one that diverges: a form of the unmarked word would be expanded by
   it in a text that also holds a form of a marked word, and not otherwise.
4. **Rules laid over one session.** A session overlay's rules are local by
   design (`rules.rs:47-52`). A compile that reads them differs from a
   peer's. This is the text's own rules, and it is intended; it must be
   visible in what section 6 records.
5. **The matcher's bounds.** A form matched in more than 1,024 ways or past
   `FORM_WORK` is refused (head commit message, "The bound on every
   match"). They are constants of a release, so two releases can differ on
   one form. They belong in the version of section 5.
6. **Rules the engine set aside while running.** A rule set aside because a
   read went round a cycle the analysis missed is remembered in the
   replica's rule cache by epoch (`session.rs:3605-3626`). The driver
   refuses an answer that left a rule out (`engine.rs:500-506`), so this
   fails rather than diverges. Not tested by me.

### Where the reservation of `dialog.` is enforced

At the local commit, and nowhere else.

- **A local application's write is refused.** The tree's write path refuses
  a fact whose attribute `is_reserved` under `WriteScope::Application`
  (`dialog-corpus/src/tree.rs:1921-1927`, the test at `:1767-1769`), and a
  commit asks the batch the same before it writes
  (`dialog-corpus/src/model/update.rs:744-750`). The notation is not what
  enforces it: this is below the notation.
- **A local embedder writing Rust can write the names the engine writes
  through a statement.** `Statement` and `Update::record` are public, and a
  cell recorded under a name in `is_engine_written` is written as the
  engine's (`tree.rs:1724-1734`, `update.rs:299-312`).
  `reserved_names_tests.rs:200-285` pins the other half: an embedder's
  statement recording a name *not* on that list is refused. So if the
  marker is written by a statement, as a rule's storage is, any code linked
  into the replica can write one.
- **A peer's write is not checked at all.** Nothing on the pull or merge
  path calls `is_reserved` (it is called at the two places above only). A
  pull by reference reads no block, so it could not check. The repository's
  own test says so: a peer's fact under a reserved name "arrives already
  written" and "the peer's facts are held"
  (`dialog-repository/src/repository/branch/reserved_names_tests.rs:17-21`,
  `:363-397`).

So a peer with write access can forge a marker, by committing below the
check and syncing. The marker cannot be what makes a rule a rule. It is an
index a reader verifies against the text (point 3 above), and the text is
the authority. A forged marker then costs one read and a report, and no
more than the same peer could do by retracting the rule.

### What the index must guarantee

- A marker is written in the commit that writes the rule, by dialog. This
  is a guarantee about honest local writers only.
- A retraction removes both.
- The entity is the content address of what is stored, so the entities
  under a word *are* the identity of the word's rule set (section 6).

**Can the store give this today?** The range guarantee, yes. The index, no:
nothing writes it, and no stored form of a rule about syntax exists.

## 5. What must be stored for a rule about syntax

| Needed | Carried by rule storage today? |
|---|---|
| The rule as its author wrote it | No. Bodies are canonical spellings of engine rules (`body.rs:70`), and an authored rule about syntax is not one the engine can hold: its premise is a pattern the engine does not match. |
| The words its patterns apply | No. |
| The relations it concludes | Yes for an engine rule: `dialog.rule/derives` (`statement.rs:92-94`). |
| The relations it reads | Yes for an engine rule: `dialog.rule/reads` (`statement.rs:83-85`). |
| A version of the body's format | Yes: the envelope's `format` (`body.rs:1-14`), with "newer" reported (`statement.rs:104-113`). |
| A version of the pattern language and of the matcher's bounds | No. |
| A name | No for a deductive rule: `dialog.rule/name` is an effect's (`statement.rs:61-66`). The driver's names are the author's `:name` or the relation and six characters of the entity (interim call 13). |
| Who installed it | Yes, as for any fact: each fact carries the versions that asserted it (`guide/src/keys.md:470`), and a revision names its issuer and authority (`dialog-repository/src/schema.rs:438-452`). |

**The design as built** is in "The spike", "What was built": four
attributes on `rule:<reference of the body>`, written by `install` in one
commit, read by `Library::expand`.

- **The marker alone is not enough**, for the reason in section 3: the
  rules about syntax concluding an author's relation must be found by that
  relation. `concludes` is that. `reads` saves parsing the text to learn
  what to look up next, and is verified against the text like the rest.
- **Not under `dialog.rule/*`.** Otherwise every macro's entry is in the
  `derives` range every replica reads whole (`session.rs:3128`), its body
  in the range hinted whole (`:2659`), and each macro installed renames
  every data rule set (`rules.rs:102-105`).
- **`word:<operator>` as an entity, not text.** VAE is ordered by value
  across all attributes (`guide/src/keys.md:42`, `:460`), so the text
  `"app/do"` sorts among every string in the database. An entity under one
  prefix puts the whole word index in one run, as `on:` does for the rule
  indexes.
- **Rules with no pattern are ordinary rules (Decided)**, and in the spike
  they are not: decision 7.

**Where the version of the pattern language is stored.** The maintainer:
the pattern language will be versioned, and `...` with the form after it
becomes one node. So one text reads as two different trees under two
versions, and the version must be known *before* the text is parsed. It
cannot be only inside the text.

- **Built: in the body's envelope.** The body is `{format, language,
  rule}`; the reader takes `language` from the envelope and only then
  parses `rule`. A body in language 2 is seen as `Why::Language(2)`
  without its text being parsed (tested).
- The alternative the maintainer named, a field of the marker (the value
  `word:<operator>` carrying the version), lets a compile see that a word
  has a rule in a version it cannot read *without fetching the rule*. It
  costs a marker value that is no longer the word alone: the lookup becomes
  a range over the versions of a word, and one rule in two versions is two
  markers. Not built.
- **A rule in a version this release does not read:** the two choices are
  decision 5. Whichever is taken, it must be *seen*: the compile reads the
  version of every rule under the form's words, so it always knows. What it
  must never do is parse the text under the version it does know.
- The matcher's bounds (`FORM_WORK`, the 1,024 ways) are constants of a
  release that change what a form compiles to. **Taken, to confirm:** they
  are part of the same number. The alternative is a second number.

What it costs to compile one form cold, as run: the path to one VAE leaf a
word; one EAV leaf a rule, each holding many other rules' facts; the same
for each relation named. 15 requests for `app/do` among 4,020 bodies,
where reading every rule by entity takes 34.

## 6. No owner: what can be detected

The maintainer: "there is no owner of the relation anyone with write access
to db can write things and I don't see how we could prevent others from
authoring".

### What the code does today

- Nothing prevents it, and nothing should be expected to: a commit refuses
  a local application's write of a reserved name (`tree.rs:1767-1769`), and
  a peer's data arrives already written
  (`.claude/rules/design-principles.md`, "A peer cannot be refused").
- The driver knows, for each written form, the names of the rules whose
  expansions it went through (`Expanded::through`, `engine.rs:157-161`),
  and each conclusion carries its rule's name (interim call 13). Two rules
  that disagree are refused naming both (`syntax_rules.rs:86-88`).
- A name is not an identity. Two authors can give two rules one `:name`.
- Nothing is recorded with a compiled form. What a form compiled to is
  stored; the form, and the rules it went through, are not (`body.rs:70`;
  the analyzer's record of them is in memory, `analyze.rs:351-360`).

### Proposal: record the rule set, by identity

- With each rule a form compiled to, record the digest of the rule set it
  was compiled under: the hash of the sorted entities of every rule in
  force for the form's words and their closure, with `language`, and a
  mark when a session's own rules took part. One fact on the compiled
  rule's entity.
- Because an entity is a content address, the digest of today's set for a
  word is computed from the index ranges alone, no body read. "Compiled
  under a different rule set" is then a comparison of two hashes, and can
  be a query: every compiled rule whose recorded digest is not the current
  one.
- Not only the rules that fired. A rule that did not fire still decided the
  result: it did not conflict, its `unless` did not hold. The set is what
  the result is a function of.
- Who added the rule that changed a set is answerable from the entry's
  version and its revision's issuer (section 5, last row).

What this detects: a compiled rule that would compile differently, or be
refused, today. What it does not do: say which is right, or stop the write.

### Not known

- Where the form a rule was compiled from is kept, if anywhere, so that
  "compile again" is possible on a replica that did not write it. The
  maintainer's words are that he does not expect others to evaluate the
  same source, so this may be nothing to build.

## Questions the findings raise, before the decisions

- **Who ever needs a rule about syntax?** By the maintainer's own model,
  what a form compiled to is what replicates, and a peer does not evaluate
  the source again. Then only a replica that *writes* a word needs that
  word's rules, and a replica that only reads should pay nothing for any
  macro: not a body, not an index entry. That is a stronger requirement
  than "unused rules are not replicated", and it is the one that rules out
  storing them under `dialog.rule/*` as the engine is today (section 2).
- **"Rules not used are not replicated" is not true of ordinary rules
  today.** Their index entries all are, and their bodies are where hints
  are on. If the principle is fundamental, the engine breaks it before any
  macro does (decision 10). If "the region is small" is the accepted
  exception, it should be said for which rules and up to what size.
- **Two principles meet at decision 5.** "Data never breaks a working
  system" says a rule this release cannot read is set aside and the rest
  works. "Replicas converge" says a compile must not go on without a rule
  another replica would apply. For a rule about syntax they cannot both
  hold. The recommendation keeps convergence and gives any writer a way to
  stop a word for older releases. Which principle yields is the
  maintainer's, and it is the real content of "no owner".
- **Is "the same state" the root, or the root and the release?** Every
  guarantee in section 4 is for two replicas at one root *running one
  release of the matcher*. If convergence must hold across releases, the
  pattern language can never change what an existing pattern matches, and
  `language` is a promise and not a version.

- **Is the grain acceptable?** A compile of one word fetches the facts of
  many unrelated rules for each rule it reads, because a rule's entity
  is a hash. If "rules not used are not replicated" means the rule and not
  the block, the entity would have to sort by word, and a rule of two words
  has no one place. I have no proposal; it is the store's grain everywhere.
- **Is the rule set a property of the form or of the text?** The driver
  compiles the forms of a text together under one set of rules. Section 3's
  step 3 makes the result of a form independent of what else is in the
  text. If that is not required, the index by relation can go.

## Decisions for the maintainer

Decided on 2026-12-23: a rule is about syntax when its text has a
`:syntax/form` premise; that is recorded as a `dialog.`-prefixed fact
written at install, which is the index by word; rules with no pattern are
ordinary rules; the pattern language is versioned. "Built" below means in
the spike, as described in "The spike".

| # | Decision | Alternatives | Recommended | Its weak point |
|---|---|---|---|---|
| 1 | How a compile finds stored rules about syntax | (a) by the relation concluded, as rules are; (b) by the word, then by relation | (b). Built and run. | Every word of every form is a read, the notation's own included, and an expansion to a new word reads again and starts over. One word's rules are scattered over a large share of the rule blocks. |
| 2 | A rule that concludes `:syntax/…` with no form pattern | (b1) refused; (b2) allowed, found by a forward walk | (b1) | An author who concludes an error from a relation of their own must also write a pattern that says only the word. Not enforced by the spike's `install`. |
| 3 | What the index holds | the word alone; the word and the author's relations | both. Built. | More to write and verify. Without the relation a form's result depends on which other words the text holds (section 3). |
| 4 | What is stored of a rule about syntax | the rule as written, read by the notation; an engine body in a new format that holds a pattern premise | as written. Built. | The engine cannot check it. Its meaning is the notation crate's, at a language number: the objection `SuppliedInRule` states, moved from a formula to a whole rule. |
| 5 | A rule the index leads to that this build cannot use (no body, another language, misfiled) | refuse the form; set it aside and report | refuse. Built as `store::verdict`, with the other tested. | One peer writing one fact stops every replica compiling that word: shown by the test's forged index entry. Set aside instead, and two builds compile one form differently. The maintainer may want different answers for different reasons; the function takes the reason. |
| 6 | A compile that cannot reach the remote | compile from what is held; fail | fail. Built: a failed read is the compile's error. | A replica that has not fetched a word's rules cannot compile it offline, where today's expander, which reads no store, always can. Not run with the remote away. |
| 7 | Rules with no pattern | ordinary rules under `dialog.rule/*` (Decided); in the rules' family, as text (built) | the maintainer's to settle again, knowing this | As ordinary rules the driver cannot reach them, nothing stored says whether one gathers, and reaching them through the engine reads the whole `derives` index on a first compile. In the family they are not rules the engine can run for any other read. |
| 8 | How the four names are written | a statement that records (built); a machinery stream no statement can reach | the stream, when this is real | Recording lets any Rust linked into the replica write them. The stream needs a write path in `dialog-repository` the notation calls. Neither stops a peer. |
| 9 | Where the version is stored | the body's envelope (built); a field of the marker's value | the envelope | A compile must fetch a rule to learn it cannot read it. |
| 10 | What is recorded with a compiled form | nothing; the names it went through; the digest of the whole set by identity | the digest. Not built. | It flags a compiled rule as stale when any rule of its words changed, including ones that would not change the result. |
| 11 | The engine's whole-index read and whole-region hint for ordinary rules (section 2) | leave; make the index read by key and the hint by closure | not this topic's; raise it apart | A compile does not trigger it (shown). Ordinary rules still do, and decision 7 decides whether macros' helper rules join them. |
| 12 | Claims of an author's relations | in the rules' family as text (built); the engine's attribute declarations | the declarations | Not built: I did not find how a relation's name reaches its declaration. |

## What was run, and what was not

Run, with `CARGO_INCREMENTAL=0`, one cargo command at a time:

- `cargo test -p dialog-notation --features integration-tests --test
  spike_partial_replica -- --nocapture --test-threads=1`: 7 passed, none
  failed, twice.
- `cargo test -p dialog-notation --lib`: 181 passed.
- `cargo test -p dialog-notation --test syntax_rules_engine`: 50 passed
  (its fixture now comes from `tests/support/port.rs`).
- `cargo test -p dialog-corpus --lib`: 364 passed, 1 ignored.
- `cargo test -p dialog-repository --lib -- reserved_names
  repository::fetch::tests`: 17 passed (section 2's three among them).
- `cargo test -p dialog-repository --lib`: 1,865 passed, none failed.
- `cargo fmt --all`: changed nothing outside this branch's files.
- `cargo clippy -p dialog-notation -p dialog-corpus --all-targets
  --all-features -- -D warnings`: clean. `dialog-repository` the same,
  before the last change, which did not touch it.

Not run, not verified:

- Any other crate, the workspace's clippy, wasm targets, the perf and soak
  gates. The spike's tests are
  native only (`integration-tests`); they follow
  `tests/retract_rule.rs`, whose S3 tests are native only too. The new
  module itself is not gated by target and was not built for wasm.
- Rules with no pattern as ordinary rules, a digest recorded with a
  compiled form, claims as attribute declarations: not built.
- A compile with the remote unreachable; a retraction of a library; a body
  that is not what its entity names (`Why::Renamed`); a rule with an index
  entry missing. The code paths exist and no test runs them.
- The driver given more than 403 rules. Why building its rules grows as it
  does. Not profiled.
- That the counts hold on every run. Two runs agreed.
- Whether adding four names to `ENGINE_WRITTEN` needs a changelog entry and
  a compatibility note. On a branch meant to merge it would (it is what a
  replica stores). This branch is a spike and has neither.
- Every statement under "What the code does" not named in the list of runs
  is from reading the file and lines cited, not from running it.
- Sections 3 to 6 beyond those citations and runs are proposals.
