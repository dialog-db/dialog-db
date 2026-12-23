# Rules about syntax on a partial replica

Status: a spike's report, 2026-12-23. Nothing here is decided. Each section
says what the code does today (with file and line, read on the branch
`spike/syntax-rules-partial-replica`, which stands on
`feat/syntax-rules-one-matcher` at `5895d75`), what is not known, and a
proposal. Proposals are marked **Proposal**. Calls taken without the
maintainer are marked **Taken, to confirm**, with the alternative.

Paths are under `rust/` unless they start with `guide/`, `notes/` or
`design/`. I did not read `origin/main` or `origin/feat/notation-integration`:
everything cited is on this branch.

## The question

The maintainer, of the inverted design (a driver matches each form against
every pattern of the form's operator word, keeps what matched as facts in
memory and asks the engine what the rules conclude): "What worries me the
most is whether inversion snuck in assumption that we work with full replica
? Because we don't we work with partial on demand query driven replication
and that means syntax rules that are not used should not be replicated".

## The answer in short

**Does the inverted design assume a full replica? As built, no, because it
reads no replica at all. As it would most naturally be finished, yes, in two
places, and a third is already in the engine.**

1. The driver takes its rules from the text it is given and never from a
   store (`dialog-notation/src/syntax_rules/engine.rs:176-196`, `:477-496`).
   There is no assumption about a replica because there is no read of one.
   What is unbuilt is exactly the part where the assumption would enter.
2. `Rules::of` builds, from *all* the rules it is given, the table from
   word to patterns (`engine.rs:236-262`), the survey of which relations a
   gathering rule concludes (`lower.rs:394-412`), and one query a
   `:syntax/…` relation over every lowered rule (`engine.rs:290-321`). Fed
   "the stored rules", it needs every rule about syntax in the database
   before it compiles one form. That is the full-replica assumption, and it
   is in the shape of the entry point, not in the matching.
3. If stored rules about syntax were found the way ordinary rules are, by
   the relation they conclude, a compile would fetch every macro in the
   database, since they all conclude the same few relations. Measured on
   ordinary rules below: 1,024 rules deriving one relation, every body
   fetched by one read of it.
4. Already in the engine, for ordinary rules: a replica reads the *whole*
   `dialog.rule/derives` index on its first derived read
   (`dialog-repository/src/repository/branch/session.rs:3128-3182`), and a
   cold rule lookup hints the whole of `dialog.rule/conclusion`,
   `dialog.rule/derives` and `dialog.rule/source` for speculative fetch
   (`session.rs:2649-2670`). So today every rule's index entry is
   replicated to every replica that reads anything derived, and every
   rule's body is replicated by hint where hints are on (both measured
   below). Rules about syntax stored under `dialog.rule/*` would inherit
   both.

Inversion itself (match by the form's word, before the engine) is what makes
a partial replica workable: the word is a key a compile knows before it
reads anything, so the rules can be fetched by it. The design that matched
inside the engine, a form as one value taken apart by every rule, had no
such key.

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

**The hole in (b), and it decides a rule of the language.** Step 3 walks
backward, from what a found rule reads to what concludes it. A rule with no
form pattern that concludes a `:syntax/…` relation,

```clj
(deduce (?f :syntax/error* "an app/do that writes nothing")
  (?f :app.do/empty true))
```

is found by no word, and backward only from `:syntax/error*`, which is (a).
Two ways to close it:

- **(b1) Every rule that concludes a `:syntax/…` relation reads the form
  by a pattern**, so it is filed under a word; one without is refused where
  it is written. The fifteen rules of the fixture already satisfy it.
- **(b2) Walk forward as well**: from each relation a found rule concludes
  to the rules that read it. The index for that exists for ordinary rules,
  `dialog.rule/reads` (`statement.rs:76-85`).

**Taken, to confirm: (b1).** It keeps the set for a word a single key's
range, which section 4 needs. The alternative (b2) refuses nothing, costs a
second walk, and makes the set for a word depend on rules filed under no
word.

### Not known

- Whether a query that lays the lowered rules over a *branch* line finds
  the pattern-less rules of step 3 by the engine's own walk, so the driver
  need not fetch them. Today the driver's read has no line. A gathering
  rule's layer is the open point of the interim calls (call 17).
- How a compile learns the claims of a peer's relations. I found no read of
  `dialog.attribute/*` in `dialog-notation/src`.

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
3. **An index entry and a body that disagree.** A peer can write a `takes`
   entry with no body, a body filed under a word its pattern does not
   apply, or a body with no entry. **Proposal:** the rules in force for a
   word at a root are the entities with an index entry at that word, whose
   body is present, hashes to the entity, reads in this release, and has a
   pattern applying the word. Each test is a function of the root and the
   release. A body with no entry is in force nowhere, on every replica
   alike (as a rule without its `derives` entry is inert today,
   `rules.rs:24-26`). An entry that fails a test refuses the form, as in 2.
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

### What the index must guarantee

- An entry is written in the commit that writes the body, by the engine,
  never by an application: the names are reserved
  (`dialog-corpus/src/tree.rs:1761-1763`). This is a guarantee about local
  writers only. A peer's tree is not checked, which is why 3 above defines
  the set by tests a reader applies.
- A retraction removes both.
- The entity is the content address of what is stored, so the range of
  entities at a word *is* the identity of the word's rule set. No body
  needs fetching to compare two sets (section 6).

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

**Proposal: the smallest design for the word index.**

Facts, on the rule's entity `rule:<hash of the stored body>`:

| Attribute | Value | One per |
|---|---|---|
| `dialog.syntax.rule/source` | bytes: `{ format, language, rule }`, the rule as written, read by the notation | rule |
| `dialog.syntax.rule/takes` | `word:<operator>`, an entity | word a pattern applies |
| `dialog.syntax.rule/concludes` | `on:<relation>` | relation concluded |
| `dialog.syntax.rule/reads` | `on:<relation>` | relation read, other than `:syntax/form` |

- **A family of its own, not `dialog.rule/*`.** Otherwise every macro's
  entry is in the `derives` range every replica reads whole
  (`session.rs:3128`), its body is in the range hinted whole (`:2659`), and
  each macro installed renames every data rule set (`rules.rs:102-105`).
- **`word:<operator>` as an entity, not text.** VAE is ordered by value
  across all attributes (`guide/src/keys.md:42`, `:460`), so a text value
  `"app/do"` sorts among every string in the database and each word is a
  leaf of its own. An entity under one prefix puts the whole word index in
  one run, as `on:` does for the rule indexes. Not verified: that
  `word:app/do` parses as an entity for every operator a document can write.
- **Who writes them and when:** the engine, in the commit that installs the
  rule, from the body. The notation gives the words, the relations and the
  language version when it compiles the `deduce`; the statement that
  installs writes all four, as `&DeductiveRule` writes its four today
  (`statement.rs:432-463`).
- **Pattern-less rules of the closure** (`:app.do/writes*` from
  `:app.do/assert*`) are stored the same way with no `takes` entry and
  found by `concludes`. **Taken, to confirm.** The alternative, storing
  them as ordinary engine rules found by `dialog.rule/derives`, needs no
  new lookup but puts relations that hold facts only during a compile into
  every replica's set of derived relations.
- **How a compile reads them:** section 3 (b), steps 1 to 5: `takes is =
  word:W` for each distinct word, bodies by entity, then `concludes is =
  on:R` to a fixpoint, then claims.
- **`language`** is one number naming the pattern language and the
  matcher's bounds together. A release reads the numbers it knows and
  refuses a form whose word has a rule in another (section 4, point 2).
  **Taken, to confirm:** one number. The alternative is a number for the
  language and one for the bounds, which says more and doubles the cases.

What this costs to compile one form cold: the path to one VAE leaf, then up
to one EAV leaf a rule (rule entities are hashes, so a word's rules are not
neighbours), in one wave; then the same for each relation of the closure.

## 6. No owner: what can be detected

The maintainer: "there is no owner of the relation anyone with write access
to db can write things and I don't see how we could prevent others from
authoring".

### What the code does today

- Nothing prevents it, and nothing should be expected to: a commit refuses
  a local application's write of a reserved name (`tree.rs:1761-1763`), and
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

## Decisions for the maintainer

| # | Decision | Alternatives | Recommended | Its weak point |
|---|---|---|---|---|
| 1 | How a compile finds stored rules about syntax | (a) by the relation concluded, as rules are; (b) by the word, then by relation | (b) | Every distinct operator word of every text is a read, core words and misspellings included; an expansion to a new word reads again, a round later. |
| 2 | A rule that concludes `:syntax/…` with no form pattern | (b1) refused; (b2) allowed, found by a forward walk over `reads` | (b1) | An author who concludes an error from a relation of their own must also write a pattern that says only the word. |
| 3 | Where rules about syntax are stored | under `dialog.rule/*`; a family of their own | a family of their own | A second vocabulary, and a second set of upgrade, retract and quarantine paths to keep in step with the first. |
| 4 | What is stored | the rule as written, read by the notation; an engine body in a new format that holds a pattern premise | as written | The engine cannot check it. Its meaning is the notation crate's, at a `language` number: the objection `SuppliedInRule` states, moved from a formula to a whole rule. |
| 5 | A rule of the text's word that this release cannot read | inert and reported, as data rules are; refuses the form | refuses the form | One peer writing one rule in a newer language stops every older replica compiling that word until it upgrades. With no owner, that is a way to block a word. |
| 6 | A compile that cannot reach the remote | compile from what is held; fail | fail | A replica that has not fetched a word's rules cannot compile it offline, where today's expander, which reads no store, always can. |
| 7 | The intermediate rules with no pattern | with the rules about syntax, found by `concludes`; ordinary rules, found by `dialog.rule/derives` | with the rules about syntax | The driver must walk the closure itself; the engine's own walk is not reused. Whether it could be is not known (section 3). |
| 8 | What is recorded with a compiled form | nothing; the names it went through; the digest of the whole set by identity | the digest | It flags a compiled rule as stale when any rule of its word changed, including ones that would not change the result. |
| 9 | The version | one `language` number over patterns and bounds; two numbers | one | A change of a bound alone makes every stored rule "another language" to an older release. |
| 10 | The engine's whole-index read and whole-region hint for ordinary rules (section 2) | leave; make the index read by key and the hint by closure | not this topic's; raise it apart | It is the same assumption the maintainer asked about, already shipped, and "the region is small" stops being true the day libraries of rules are shared. |

## What was run, and what was not

Run, with `CARGO_INCREMENTAL=0`, one cargo command at a time:

- `cargo test -p dialog-repository --lib -- repository::fetch::tests --nocapture --test-threads=1`:
  12 passed, none failed (the three above and the nine that were there).
  The three were run twice. Every count in section 2 was the same in both
  runs but the one given as two numbers.
- `cargo fmt --all`: changed nothing outside the two files of this branch.
- `cargo clippy -p dialog-repository --all-targets --all-features -- -D
  warnings`: clean.

Not run, not verified:

- The rest of `dialog-repository`'s tests, any other crate, the workspace's
  clippy, wasm targets, the perf and soak gates.
- That the tests' counts hold on every run. The origins use no fixed seed,
  so where leaf boundaries fall can move; the assertions are on zero and
  non-zero only, and the counts are printed, not asserted.
- Anything about rules about syntax in a store. The test the brief asked
  for (two rules about syntax for two words stored in a branch, one form
  compiled on a replica without them) cannot be written yet. Missing:
  1. a stored form of a rule about syntax: a lowered rule reads facts only
     the compiler makes (`lower.rs:608-625`), and the authored one is no
     rule the engine holds;
  2. the word index;
  3. a way to build `Rules` from a store with an env: `Rules::of` takes
     forms and is synchronous (`engine.rs:181`);
  4. a read of the claims of a peer's relations.
  The three tests above are the nearest that can be run: they are on
  ordinary rules, and show what finding by relation fetches.
- Every statement under "What the code does" not named in the list of runs
  is from reading the file and lines cited, not from running it.
- Sections 3 to 6 beyond those citations are proposals.
