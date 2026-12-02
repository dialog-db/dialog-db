# Definitions on the branch: what is kept today, and what it would take

A reading of `origin/feat/notation-poc` at `fa5fa26`, of the engine on the same branch, and of tonk at `c006b50` (paths under tonk's `rust/`), made on 2026-11-19 by a research thread. Nothing was built or run. Every statement is tagged READ, TESTED (a named test pins it) or INFERRED. Sections 1 to 6 are facts; section 7 is options and nothing in it is decided.

The maintainer, 2026-11-19: a query's definition is kept and synced "just like concepts, rules and macros that is the whole point".

## 1. What reaches the branch today

The only writer is the example `Notebook` (`rust/dialog-notation/examples/notebook/session.rs:41-128`). It runs `check`, maps each `Step` onto one transaction (`session.rs:93-117`), and commits only when something wrote (`:121-128`). By form:

- **`concept`: nothing.** READ, TESTED.
- `Expander::install` keeps the concept as a `Definition` and returns `Ok(None)` (`src/expand.rs:1059-1069`), so it yields no kernel rule.
- TESTED by `it_gives_an_analyzed_tree_a_form_and_keeps_a_definition` (`src/analyze.rs:146`): the concept gives no analyzed tree.
- `design/macros/kernel.md:151` states it: "a definition has no entity until syntax is kept on a branch".
- `claims.md:193` marks "a concept is found by what the comment above it says" as *does not hold*.
- **`rule`: `dialog.rule/*` facts.** READ.
- `Step::Deduce`/`Step::Induce` are passed to `transaction.assert(rule)` (`session.rs:97-100`).
- A deductive rule asserts `dialog.rule/conclusion` (the concept entity), `dialog.rule/source` (`Value::Bytes` of the body), `dialog.rule/reads` (`on:<attr>` per premise attribute) and `dialog.rule/derives` (`on:<attr>` per head attribute) (`rust/dialog-query/src/rule/statement.rs:266-297`).
- An inductive rule asserts `source`, `induces` and `on` (`statement.rs:335-358`).
- Identity is the content address of the canonical body (`statement.rs:18-21`, `deductive.rs:455-470`).
- The body is format 4, a canonical spelling. "What the author wrote is not stored" (`rule/body.rs:1-16`).
- **A rule's description (the comment above it).** READ, TESTED.
- The comment becomes `description:` on the analyzed tree (`src/check.rs:208-223`).
- `compile` then adds `Step::Assert` of `syntax.meta/description` (text, `last`) on the rule's entity (`src/compile.rs:366-369`, `:434-457`).
- TESTED by `it_gives_a_rule_the_comment_above_it_as_its_description` (`check.rs:236`) and `it_finds_a_rule_by_what_the_comment_above_it_says` (`tests/notation.rs:1281`).
- **`(rule (syntax …))` macros and `(rule (warning …))`: nothing.** READ.
- Both are kept in `Expander.syntax` and `install` returns `None` (`expand.rs:923-1070`).
- **`query`: nothing.** READ.
- `query_forms` calls `define`, which inserts into `Expander.queries` and returns an empty rule list (`src/expand/query.rs:149-151`, `:287`).
- `design-queries.md:277`: "kept by the analyzer and compiles to nothing".
- `(select …)` of a query compiles to `Step::Select`, and a markup query to `Step::View`. Neither is written (`compile.rs:378-400`; `session.rs:106-116`).
- **A command concept: the concept writes nothing.**
- Its domain goes into `Expander.commands`, in memory (`expand.rs:1014-1024`). READ
- A top-level `(assert (cmd …))` compiles to `Step::Issue`, which goes to `transaction.dispatch`, so it holds one round and is never committed (`compile.rs:865-869`, `session.rs:96`). READ
- A rule that issues a command also emits `Step::Transient(concept entity)` (`compile.rs:417-423`). That asserts `dialog.concept/transient = true` on the concept entity (`rust/dialog-repository/src/rules.rs:100-136`). READ
- **The description of a concept or query: nothing.**
- It is carried in `Checked.declarations` (`declare.rs:24-31`, `:36-52`), which `Notebook::submit` never reads. READ, INFERRED from `session.rs` not touching `declarations`.
- The declarations also carry each concept's `ConceptDescriptor`s (`declare.rs:50-51`), and those are not written either.
- **Ground writes** are `Step::Assert`/`Step::Retract` of a `ConceptStatement`. READ

## 2. What the analyzer holds, and whether anything loads it from a branch

- **What it holds.** `Analyzer` wraps one `Expander` (`analyze.rs:44-55`). The `Expander` holds, all in memory (`expand.rs:716-753`):
- `syntax: Vec<Definition>`;
- `names`, `concepts`, `commands`;
- `queries: BTreeMap<String, Syntax>`, each query as written;
- `entries`;
- `reads`, the domains installed rules read;
- a `declared` counter.
- **Where it comes from.** `Expander::new()` submits the compiled-in `PRELUDE` (`include_str!`, `expand.rs:50`, `:757-760`). After that it grows only by `check`, which analyzes a clone and keeps the clone only when nothing is refused (`check.rs:105-147`; `analyze.rs:65-82`). READ
- **Nothing loads from a branch.** READ
- The crate's runtime dependencies are only `dialog-corpus`, `dialog-query`, `merkle-reference`, `base58`, `serde_json` and `thiserror`. `dialog-repository` is a dev-dependency (`rust/dialog-notation/Cargo.toml`).
- The module doc states the intent: "The definitions are held here, in memory. They are to be read from a replica" (`analyze.rs:9-11`).
- `design-forms.md:384` lists "The walker reading the branch" under Not built.
- **No test opens a second analyzer on a branch.** Each `Notebook::open` makes a new repository and a new `Analyzer` (`session.rs:27-36`). READ
- **A consequence for a fresh analyzer.** INFERRED
- The prelude's warning rule `(unless (dialog.rule _ on: ?domain))` (`src/prelude.clj:42-45`) is answered from `self.reads` (`expand.rs:1275-1278`), filled only by rules expanded in this session (`expand.rs:943-948`).
- So a fresh analyzer on a branch that already has the reading rules would warn "no rule reads this command" falsely.

## 3. Keeping a form as data

- **How a tree becomes a value.** `data.rs` stores a tree as dialog's `Composite`: a `Value::Record` holding a map or list, with a version byte, named by a merkle reference that does not depend on layout (`src/data.rs:1-24`). READ
- `Syntax::value()` makes every node a map with a `type` (`src/syntax.rs:349-407`).
- `encode`/`decode` give the record bytes (`:495-505`).
- `Syntax::entity()` is `form:<base58 ref>` (`:484-491`).
- `Signature { name, subject, parameters }` has `value()` and `entity()`, which is `name:<ref>` (`:722-786`).
- Decoding an unknown node type gives `Error::Read` (`syntax.rs:713-716`). An unknown record version is refused (TESTED `it_refuses_a_version_it_does_not_know`, `data.rs:192`).
- **The three `syntax.*` attributes in the tests.**
- `syntax.form/is` (record) on a `form:` entity. TESTED `it_keeps_a_form_on_a_branch_under_the_entity_that_names_it` (`tests/notation.rs:1965`) and `it_finds_a_kept_form_by_a_pattern_over_its_tree` (`:2016`), which select by a struct pattern over the tree.
- `syntax.name/is` (text) and `syntax.name/definition` (record) on the signature's `name:` entity. TESTED `it_keeps_definitions_on_a_branch_under_their_signatures` (`tests/notation.rs:1614-1689`): three `todo` definitions go in, the third a correction under the first's signature, and two come back by name alone.
- `syntax.meta/description`, on a rule's entity.
- **Who writes them.** The first two are written only by those tests, by hand-built `ConceptStatement`s (`:1636-1642`, `:1976-1979`). No code in `src/` names `syntax.form` or `syntax.name` (grep). Only `syntax.meta` is written by the build (`compile.rs:369`). READ
- **Missing between that and "a definition is stored and found by name":**
- A `Step` (or extra output of `check`) that keeps each definition's form. Definitions produce no analyzed tree today, so `check` would have to emit them from the trees themselves.
- An identity per kind:
  - a concept has `Signature::of(head, "concept")`;
  - a query has none (subject `"query"` is unused);
  - a macro whose pattern applies a variable has no signature: `Signature::of(&one("(?name ?t)"), "concept") == None` (`syntax.rs:1076`), so it would need its `form:` entity.
- A reader: a query of `syntax.name/*` (plus macros) on open, fed into the `Expander`.
- A concept's and a query's description as `syntax.meta/description` on the name entity.
- A way to remove a definition (no retract form for one).
- A decision on which form to keep: the written `(concept …)`, or the `Definition` it becomes after the prelude. The test keeps the written one.

## 4. How the engine already stores things

- **Rules.** As in section 1, with identity = blake3 content address of the canonical body (`deductive.rs:455-470`, `:543-555`; `statement.rs:18-21`). Older body formats are read, a later one is refused by name, and `Branch::upgrade_rules` rewrites old formats (`rule/body.rs:1-34`). READ
- **Concepts.** The engine stores no concept descriptor and no name. The only concept fact is the `dialog.concept/transient` marker. It is deliberately not part of the concept's content address (`rules.rs:100-136`). READ
- `claims.md:7`: "concepts and names are not stored; a query carries descriptors inline and the engine never sees a name".
- **How a second replica runs a rule it pulled.** The rule is plain facts, so a pull carries it. READ
- Deductive rules are found at query time through `dialog.rule/derives` keyed by an `on:` entity (`rust/dialog-repository/src/repository/branch/session.rs:1785-1795`).
- Inductive rules fire from the `dialog.rule/on` trigger index probed at commit (`statement.rs:51-56`; `transaction.rs:254`).
- A body that does not hash to its entity is inert (`session.rs:1918-1922`). TESTED `it_keeps_forged_bytes_inert_after_the_genuine_body_is_cached` (`session.rs:4165`).
- Rule-set caching keys on "rule facts" only: `dialog.rule/*` and the transient marker (`rules.rs:90-98`). INFERRED: a `syntax.*` write would not touch that cache.
- **Write gate.** `dialog.` is reserved against application writes, with carve-outs for `dialog.rule/`, `dialog.concept/`, `dialog.layer/`, `dialog.command/`, `dialog.provider/` and two `dialog.branch/*` attributes (`rust/dialog-corpus/src/tree.rs`, the gate around lines 1526-1560). READ
- So `dialog.concept/*` is writable from a transaction today, and `dialog.meta/*` is not (`compile.rs:366-368`).
- **What could carry each definition kind:**
- **A concept's lines.** `declare::Concept.descriptors` already holds `ConceptDescriptor`s, which have an entity. But the name and the field labels are not part of a descriptor's identity (`claims.md` "a concept's entity is its attributes"). So the signature still has to be stored beside it, as `syntax.name/*` or a `dialog.concept/*` vocabulary. INFERRED
- **A macro.** It has no engine counterpart. "a rule about syntax can be a stored rule Dialog-DB evaluates" is *open; the crate holds syntax in memory* (`claims.md:30`; `design-forms.md:36-43`). READ
- **A query.** It is not a rule:
  - Today it lowers to a `Selection`: `ConceptQuery`s plus an in-memory fold (`compile.rs:19-20`, `:396-400`).
  - fa5fa26 (`claims.md`, 2026-11-18) records the maintainer's opinion that a query should become a deductive rule plus a reducing rule over an anonymous head. That is gated: `TypeError::ReduceInOpenRule` refuses an authored rule with `reduce`. It also needs a set aggregator.
  - So `dialog.rule/*` cannot carry a query today. Even once the gate opens, it would carry the lowered rules, not the query under its name. READ, then INFERRED.

## 5. Identity and redefinition

- **Design.** `research/notation/design.md:258` (Identity): "A name binds a concept to a signature, meaning the head's labels. Redefining a name with a different body rebinds the name. Stored facts belong to attributes, not names." `design.md:111` says that in a transaction "a top-level `rule` or `concept` is installed and runs from then on", which the build does not do for `concept`. READ
- **Concepts in the build.**
- A later definition under the same signature (name + `concept` + label set) replaces the earlier one, and a definition under other labels stands beside it (`expand.rs:981-1013`). TESTED `it_replaces_a_definition_by_a_later_one_of_the_same_signature` (`expand.rs:2410`).
- A read fitting several definitions expands once per definition (TESTED `it_reads_through_every_definition_the_labels_fit`).
- **Macros.** A macro without a concept-shaped signature is pushed with `signature: None` and never replaced (`expand.rs:984-994`, `:1059`). INFERRED: an edited macro stands beside the old one. An identical resubmission is collapsed by `ask` treating answers that differ only in variable names as one (`expand.rs:1286-1287`).
- **Queries.** Keyed by name alone, and a redefinition replaces (`query.rs:287`). A query named like a concept is refused (`query.rs:273-277`). INFERRED: nothing in `install` refuses a concept defined later under a query's name.
- **Rules.** A changed rule is a new content-addressed entity. INFERRED (no retract path in `session.rs` or `compile.rs`): the notation never retracts the old one, so both stay installed.
- **Across sessions.** Nothing carries over, since the analyzer loads nothing (section 2).
- In the hand-written branch test, `last` under the signature entity replaces in order (TESTED above).
- Two writes of one round both stand and are elected by hash (TESTED `it_tells_a_name_that_was_repointed_from_one_claimed_twice`, `tests/notation.rs:1874`). That test runs on one replica only, never across two (`claims.md:71`).
- Authority is not built (`design-forms.md:383`).

## 6. What tonk does

- **Install.** A library document (YAML) is analyzed with `tonk_analyzer::analyzer::analyze_local`. Every top-level statement is planned to claims; commands go to a separate transient set (`tonk-worker/src/router/repository.rs:7054-7146`). READ
- **What is stored: compiled definitions as facts, not forms.** READ
- A concept is an entity derived from its content, carrying the marker `db.meta/concept = db:concept` and one `db.concept.with/<field>` per field, pointing to the attribute entity (`tonk-schema/src/concept.rs:1-20`, `:847-853`, `:1088-1106`).
- Attributes are `db.attribute/{id,as,pick,among}` facts.
- A name is `id:<n>` with `db.name/referent`, cardinality one (`tonk-core/src/meta.rs:21-25`; `tonk-analyzer/src/analyzer.rs:961`, `:1057`).
- Descriptions are `db.meta/description`.
- Views are facts of the builtin `xyz.tonk.view` concept: a `show` dictionary of templates, plus `bindings` as a dag-cbor `Record` resolved at lowering (`tonk-schema/src/builtin.rs:120-170`).
- `rule!:` becomes an install effect, which ends up as dialog rules (`analyzer.rs:21-23`).
- The source text is not stored: `db.meta/source` "has no real EAV backing" (`concept.rs:1093`).
- **Read-back is lazy, per reference.** `analyze(syntax, Source)` resolves each name against the branch or transaction through `tonk_schema::resolution` (`ConceptReference`/`NamedReference` to `db.name/referent`) (`analyzer.rs:126-135`; `tonk-schema/src/resolution.rs:1-30`). READ
- **Seeds and upgrades.** The library itself is re-installed on mount when the seed hash changes. A seed version is the entity `seed:{hash}` with `SeedAvailable`/`SeedInstalled` records. An upgrade uninstalls the old claims and installs the new ones (`upgrade_seed` `:4720`, `install_seed` `:4886`, `seed_record_facts` `:5560`). READ
- **A discrepancy.** `kernel.md:146` says tonk keeps descriptions as `dialog.meta/description`. The tonk source I read uses `db.meta/description`. READ

## 7. What it would take (options, not facts)

### Option A: forms as records under `syntax.*`; the analyzer reads them on open

Changes by file:
- `src/compile.rs`: a new `Step::Define { entity, kind, name, form }`.
- `src/check.rs`: emit `Define` for each declaring tree. Reuse the `declares` test of `expand.rs:796-803`, and extend `Checked.declarations` to cover macros.
- `src/syntax.rs`: identities per kind:
- concepts: `Signature(name, "concept", labels).entity()`;
- queries: `Signature(name, "query", labels)`;
- macros: `form:` entity of the rule.
- Attributes: `syntax.name/is`, `syntax.name/definition` (last), `syntax.name/kind`; `syntax.form/is` for macros; `syntax.meta/description` on the name entity.
- `src/analyze.rs` / `src/expand.rs`: `Analyzer::with_definitions(Vec<Syntax>)`, which feeds them through `check` as one document. That keeps the crate free of `dialog-repository`, and the caller queries the branch. Alternatively, an async `Analyzer::open(branch)`, which adds the dependency in `Cargo.toml`.
- Fill `reads` from the branch's `dialog.rule/on`/`reads`, or answer that premise by a branch query.
- `examples/notebook/session.rs`: write `Define`, build the analyzer from the branch on open, and rebuild on refresh when `syntax.*` changed.

What it costs, and what it leaves open:
- **Ordering** is mostly solved. `Expander::check` already puts declarations first and re-expands until nothing new is declared (`expand.rs:793-847`). That includes a macro that defines forms other definitions use, provided all stored definitions load as one batch.
- **Macros cannot be replaced**, only retracted, because they are keyed by content.
- **An older release** syncs the records as plain data. It decodes them only if their node types and composite version are known; otherwise it gets `Error::Read` or a version refusal.
- **Concurrent definitions** of one signature both stand and `last` elects by hash.
- **Hot reload** is the notation's job. The engine's rule cache ignores `syntax.*`.
- **Rebinding a concept does not re-lower rules** already installed from it. That is consistent with design.md:258.

### Option B: engine-level statements, as rules are

Changes:
- A `dialog.concept/*` (or new `dialog.definition/*`) vocabulary in `dialog-query` and `dialog-repository`: a `Statement` impl storing the `ConceptDescriptor` plus the signature, content-addressed and verified like rule bodies.
- A query stored as its lowered reducing rule once the `ReduceInOpenRule` gate opens for a head no rule reads.
- The `dialog-corpus` write gate, if the prefix is new.
- `CHANGELOG.md` with a Compatibility entry, because it is a storage change.

What it costs, and what it leaves open:
- **Gains:** a second replica's engine can answer and subscribe without the notation, and storage reuses rule verification.
- **Costs:** the engine learns names, which it deliberately does not have today. Macros still need option A.
- **Undetermined:** whether a pulled fact under a prefix an older release reserves passes that release's gate (section 8).

### Option C: definitions as rules dialog evaluates

This is `design-forms.md` columns B/C:
- A macro becomes a deductive rule over `syntax.form` records.
- Expansion becomes a query.
- The analyzer holds nothing, because the branch is its state.

It is the largest change. It needs record building in rule heads and several heads. H3, the cost of expansion as a query, is unmeasured (`design-forms.md` H3). Ordering, older peers and hot reload become the engine's existing behaviour.

Option A and B or C are not exclusive: A works now, and the in-memory `Expander` becomes a cache of the branch.

## 8. The test that would prove it

1. Session 1, a `Notebook` on branch `main`, submits one document containing:
 - a concept `todo`;
 - a command `todo/add` and the rule that reads it;
 - a macro `(rule (syntax …) (expand (pin ?t)))` that expands to a `todo` write;
 - a query `todo/card` that collects tags;
 - comments above each.
2. It asserts a to-do through the macro.
3. A new `Analyzer` is built from the branch alone, with no submission (same storage, new process state).
 - `(select (todo/card ?t is: ?card))` answers the card.
 - `(pin todo:2)` expands.
 - `(select (todo ?t …))` reads.
 - The command warning is absent.
 - `(select (syntax.meta ?e description: ?d))` finds the concept and the query by their comments.
 - Assert the specific error for a name never defined (`Error::Unknown`) and that nothing was written on that refusal.
4. Redefine `todo` under the same signature in session 1. The fresh analyzer, refreshed, uses the new body. A second definition under other labels stands beside it.
5. On a second replica, a branch with `set_upstream(main)` then `pull(Download::MinimalRanges)` as in `dialog-peer/src/peer/branch.rs:1046-1069`, or a remote through the S3 provider for a true second peer:
 - a fresh analyzer gives the same answers;
 - a definition added on the first replica after the pull appears after a second pull and refresh (hot reload).
6. Run on the filesystem provider as well as the volatile one, per the authority-tests rule.

## What I could not determine

- Whether a pull from a newer release passes `WriteScope::Application`'s reserved-prefix gate on an older release. This decides whether a new `dialog.*` prefix in option B would be refused or kept.
- The cardinality `syntax.name/definition` gets when it is declared with only `the` and `as` (`tests/notation.rs:1622-1625`). The test shows replacement, so I assume `one`/`last` by default, but I did not read where the default is set.
- Whether `InductiveRule::decode` or `DeductiveRule::decode` treats an unknown head kind in `dialog.rule/source` as inert or as an error.
- Whether tonk's analyzer ever stores or re-reads a view's template source beyond the `xyz.tonk.view/show` facts. I read only the builtin descriptor.
- Which pull helper the dialog test suites use for two genuinely separate replicas. I found only the same-repository upstream pattern.

## 9. Redefining a concept and the rules stored from it (decided 2026-12-02)

From the maintainer, 2026-12-02, in a side discussion. Nothing in this
section was checked against code when it was written; 4a is to be
verified before anything is built on it.

**Wording.** A stored rule is never recompiled. It stays as it is until
it is retracted. What a redefinition produces is a different rule,
asserted in its stead. (Sections above that say a rule is "re-lowered"
mean this: a new rule from the new lowering, and the old one retracted.)

**Orphans are accepted.**

- Facts an inductive rule already wrote under the old attributes stay.
  "That is expected." There is no migration step for them.
- Rules left stale after a sync are acceptable: a dependent installed on
  another replica, or two replicas redefining one concept differently.
  "They can be retracted as needed." No automatic re-run of an update
  after a pull is required. A retraction syncs like any other change.

**Caveat: an orphaned rule is not inert.** It still reads the old
attributes, whose facts stay, so it keeps concluding into the same head
as the new rule until someone retracts it. This differs from #947, where
the old-form rule derived nothing. So orphans have to be findable.

**The design is three pieces, in this order.**

a. A notation spelling to retract a rule. None is known to exist: the
   only `retract` in the fixtures is a rule head that retracts facts.
   Hypothesis to verify first: the engine has a path that retracts a
   stored rule, and it removes the rule's `dialog.rule/reads` and
   `dialog.rule/derives` index rows with it. Needed whatever happens to
   b and c.
b. An edge from a stored rule to the definitions it was lowered from,
   kept in the source map beside the compiled form. With it, "the rules
   lowered from a superseded definition" is one query.
c. Update, in the style of Unison's: on redefining a concept, find the
   dependents this replica can see, lower each again, and in one commit
   retract the old rule and assert the new one. Not specified anywhere
   yet.

**Open, for the maintainer.** Is update (c) in scope for 0.7, or does
the migration guide say "retract and reinstall the rules that use the
concept"? (a) and (b) are wanted either way.

## 10. The build plan (accepted 2026-12-02)

Planned on 2026-12-02 by the session that builds it, and accepted by the
coordinating session with the changes listed at the end. Read at engine
`9c219a967` (main), notation `56653e0e2` (`feat/notation-poc`), and tonk
`d687864` through the tonk worker. Nothing here is built yet.

### What is stored, per definition

- **The definition.** `definition:<hash>` of its canonical form, with
  `syntax.definition/is` (the compiled form, a record) and
  `syntax.definition/kind` (`concept` or `query`; a view is a query). It
  is immutable and holds no name.
- **Its source map.** `syntax.source/{definition, form, references}`:
  the form as written, and `[{name, entity}]` for each reference. For a
  compiled rule, the references list each definition it was lowered
  from. That is §9's edge (b): "the rules lowered from definition D" is
  one query of the source maps.
- **Its binding.** `binding:<hash of name and signature>`, with
  `syntax.binding/{name, signature}` (text) and
  `syntax.binding/definition` of cardinality one. One key holds one
  definition, and a new definition under the same key supersedes the
  old (the maintainer's "last write wins", 2026-12-02). Different
  signatures under one name are different keys and stand side by side;
  a reference picks by the labels it writes. A binding is written to
  the primary unless the document names a layer.

**The signature is computed in one place, `Signature::of`
(`syntax.rs`).** Today it holds the name, the subject and the
parameter names; the notation worker's reversal of the query union
adds the head constants, with a body equality `(= ?v :c)` normalized
to a head constant. The canonical form is hashed from the tree after
that same normalization, so the two spellings give one key and one
entity. One test pins the two together.

**What this avoids of tonk.** tonk's "last write wins" holds per field
(`db.concept.with/*`, each of cardinality one, `tonk-schema/src/concept.rs`):
a concurrent redefinition of a pinned concept can merge two shapes, and
an unpinned one leaves the old concept listed with no name. Here a
definition is one record behind one binding claim, so an election picks
a whole definition, and listing goes through the bindings.

### Concurrency

- When two replicas bind one name and signature concurrently, both
  claims of `syntax.binding/definition` are in the cell after a merge.
  Readers elect the claim of greatest standing (`dialog-corpus`
  `model/fact.rs`, `Fact::standing`): a claim whose cause holds the
  other's version supersedes it (`history/causality.rs`, tiers 1 and 2);
  among concurrent claims, the greater `(edition, hash of the version)`
  wins. The edition is causal depth, not wall-clock time, and the hash
  breaks a tie.
- The winner is deterministic, the same on every replica holding both
  claims, and silent: nobody is refused or warned.
- The loser's definition is kept: `definition:<hash>` stays with its
  source map, which records the name it was written under. It is found
  by its entity, and by a query of the definitions that the source maps
  name under a name and that `syntax.binding/definition` no longer
  points at.
- A dependent compiled against the loser keeps what it was compiled
  with, since nothing stored follows a name. The loser is a live
  definition, and the rules lowered from it are live rules: losing a
  name retires nothing (§12). (b) finds them. Corrected 2026-12-02: this
  paragraph called them §9's orphans.

### The pieces, in order

Each is a branch off `feat/notation-poc`, tests first, merged into it by
the notation worker. Branches are delivered as bundles until the
maintainer allows this session to push.

0. **`definitions/0-retract`: retracting a stored rule (§9 a).** It needs
   no stored definitions. A step reads the rule's stored
   `dialog.rule/source` by its entity, decodes it, and retracts that
   value, since the engine retracts a rule by value
   (`dialog-query/src/rule/statement.rs`, `Statement::retract`). It is
   built and tested through the rule's entity; the spelling waits for
   the maintainer. Tests, on the volatile and the filesystem providers:
   - the rule's rows are gone;
   - a deductive rule derives nothing, and an inductive one fires no
     more, from the next commit;
   - a named subscription over the rule moves;
   - a live rule retracted on one replica stops on a replica that pulls
     the retraction (no engine test pins this today);
   - a rule stored in an older body format, retracted without upgrading
     first: what happens is pinned, a refusal with a specific error
     being acceptable.
1. **The canonical form and entity**, for today's syntax: concepts, and
   queries with labels, sets, struct sugar, optional fields, keys as
   head fields, head constants and `(view …)`. The wip `definition.rs`
   (`127abc55f` on `wip/engine-fold`), ported without its namespace
   model. Making `canonical::labelling` public in dialog-query is its
   own small pull request to main. Tests: two spellings of a concept, a
   query or a view are one entity; the description never changes it;
   another signature is another entity; variables are named apart from
   their spelling; `(= ?v :c)` and the head constant are one entity.

   *Built, 2026-12-02,* on `definitions/1-canonical` (off `242d65b13`,
   with the labelling commits). `Definition::of(form)` takes the parsed
   `(concept …)` or `(query …)` form, not the expander's output, so it
   holds nothing the notation worker's rework of `expand.rs` changes.
   What is hashed is the kind and the canonical form, normalized as a
   stored rule's is (§14, "Labels"). Of a rule's steps
   (`dialog-query/src/rule/canonical.rs`):
   - *variables labelled by colour refinement and individualisation:*
     applied, through `canonical::labelling`, the same function;
   - *the head's fields re-keyed:* applied. Each head label is made
     `#0`, `#1` and on in the order of the encoding of what it holds, and
     the same map is applied wherever the definition asks for itself.
     The labelling sees a head label as a place that says nothing apart.
     Kept as written: `is:`, what a query answers, and `display:`, which
     renderer a view is for (`view/policy.rs`, `display_of`), since the
     notation reads both;
   - *premises sorted by encoding:* applied to a concept's lines and a
     query's conditions; a struct's entries are ordered by key;
   - *descriptions dropped:* the description is a comment, never in the
     form;
   - *a premise's concept fields re-keyed by what they read (`#i` by
     descriptor):* not applied. A call `(todo ?t title: ?x)` is hashed
     with its name and its labels, since which line `title:` reads is
     known only once `todo` is resolved (piece 3);
   - *a once-used variable made a blank:* not applied. The notation
     writes `_` for that, and making `?x` used once equal to `_` needs
     to know that no head or caller reads it: piece 3 at the earliest.

   Beyond a rule's steps: the definition's own name is `@` in its head
   and wherever it asks for the binding it is (the same name, as many
   items, the same labels as written, and the head's constant at each
   label that holds one), so one definition under two names is one
   entity; and a keyed line's key, written in the attribute's name
   (`xyz.nb/?k`), is lifted into a variable so the labelling sees it.

   The labelling had a fault this found. Refinement hashed an atom's
   neighbours in slot order, and slots under one key are ordered by their
   names, so atoms that repeat a key (the head's labels here, a struct's
   entries of one shape) were labelled by their spelling. A rule's atoms
   never repeat a key. The fix sorts only within a key, so no stored
   rule's identity changes. It is on the labelling branch, test first.

   Known limit: where one variable or constant stands under two head
   labels and the definition asks for itself with something else under
   one of them, which label is `#0` follows the labels' spelling.

   A name the definition asks for, other than its own, is hashed as the
   name. Piece 3 resolves it, which changes every entity a document
   makes that asks for another name. Nothing is stored before piece 2,
   and piece 2 is on the feature branch only, so no replica holds these
   entities; this is said here so piece 3 does not take it for a
   migration. Nineteen tests in `rust/dialog-notation/tests/canonical.rs`.

   *Not built: `(= ?v :c)` equals the head constant.* The test, kept out
   of the tree by the maintainer's word, so it is neither failing nor
   ignored there:

   ```rust
   /// A body equality on a head variable says what a head constant
   /// says: one query, one entity.
   #[dialog_common::test]
   fn it_makes_one_entity_of_a_head_constant_and_a_body_equality() -> Result<()> {
       let constant = "(query (open ?t is: ?x display: :tui)
           (todo ?t title: ?x done: false))";
       let equality = "(query (open ?t is: ?x display: ?d)
           (todo ?t title: ?x done: false)
           (= ?d :tui))";
       assert_eq!(entity(constant)?, entity(equality)?);
       Ok(())
   }
   ```

   It fails today: the canonical form is syntactic, and `(= ?d :tui)`
   is a condition beside a head variable. To pass, the canonical form
   substitutes the constant for the variable and drops the condition,
   and that is sound only when:
   - `=` is the built-in equality, not a name the document or the stack
     binds, which piece 1 cannot know (piece 3 can);
   - the other side is a constant, not a variable bound elsewhere;
   - the variable is not compared twice, `(= ?d :tui) (= ?d :web)`,
     which is a query with no answer and must not become either
     constant.

   The same substitution decides the signature (§10), since a binding
   is keyed by its head constants: the two spellings must be bound
   under one key, or the second supersedes nothing and stands beside
   the first. So it belongs where the signature is computed, piece 2 at
   the earliest, with the resolution of `=` from piece 3. Open: whether
   a body equality on a field the head writes as a variable is
   canonically a head constant at all when the query is called with a
   variable there; under the decided model a call names a signature, so
   a call `(open ?t is: ?x display: ?any)` asks for another binding
   than `display: :tui`, and the two spellings answer it differently
   until they are one.
2. **Writing a definition.** `Step::Define` from `check` for each concept
   and query form; `apply` writes the definition, the source map and the
   binding in the document's commit; a compiled rule's source map lists
   the definitions it was lowered from. Tests: a document writes all
   three; submitting it again changes nothing; the same signature
   supersedes the binding, and the old definition stays and is found by
   query; another signature stands beside it; a refused document writes
   nothing. Both providers.
3. **Analysis from the stack.** For each name a document applies and does
   not define, a round reads its bindings in `session:` and then the
   primary (`Selector::in_layer`); the session's shadows the primary's
   per key. The definitions are decoded and given to the expander as
   resolved, so no further names are needed. `notation/analyze` does the
   same through the `Facts` it is handed, replacing its temporary
   in-memory analysis (`supplied.rs`). The prelude's command warning
   answers from stored `dialog.rule/reads`. Tests:
   - a fresh analyzer on the same branch answers, on both providers;
   - a second replica answers after a pull;
   - two replicas binding one name and signature concurrently both
     resolve to the election's winner, the test computing which from the
     standings, and the loser is still found;
   - after that merge, the loser's dependents are what the orphan query
     returns;
   - the session shadows the primary;
   - no false "no rule reads this command".
   It waits for the notation worker's reversal of the query union, which
   changes how `expand.rs` finds a query's definitions.
4. **Stored queries and views.** A query is resolved where it is defined,
   its callees inlined and named by entity; a view's template is kept
   inside as syntax. `select` and `Live` read a stored query, and
   layout reads the template under the reader's policy, never trusting
   the writer's check. Tests: a fresh analyzer renders a stored view; a
   template the writer's policy accepted and the reader's refuses is
   refused at layout with the specific error, and nothing is mounted;
   `display: :ui` and `display: :tui` stand as two queries; a caller
   keeps its callee's earlier meaning after the callee is redefined;
   `Live` over a stored view moves on a write. A view kept by
   `Live::new(branch)` does not see the stack's `session:` layer (shown
   by the tonk worker on 2026-12-02); the window worker is sizing that
   fix, and this piece builds on it rather than around it.

### Deferred, and what each deferral leaves broken

- **Macros (stored).** A library's macros are not stored, so a fresh
  analyzer meets a document that uses one as an unknown form. The
  prelude's macros are compiled in and still work.
- **Names by layer and authority** (`gaps.md` row 58). Anyone who can
  write the primary can rebind any name, and no reference reaches
  another repository's definitions.
- **Removing a binding.** A name can be repointed and never deleted.
  A definition no name points at stays live, found by its entity and
  listed by nothing, and so do the rules lowered from it (§12).
- **Update (§9 c).** A sketch: on a redefinition, find this replica's
  dependents through the source maps; lower each again; and in one
  commit retract the old rule (piece 0) and assert the new one. Until it
  exists, dependents keep the old meaning, and the rules of the earlier
  definition, which are live (§12), conclude into the same head until
  its definition is retracted (section 13) or they are. Copies on other
  replicas, or not yet pulled, need their own retraction: a retraction
  retires only the versions its replica had seen
  (`dialog-repository/src/repository/branch/transaction/migration/convergence.rs`,
  module doc).
- **Concurrency** gives a silent winner, as above.

### How tonk lists a space's concepts

tonk's `concept:` is its built-in `AnonymousConceptQuery`
(`tonk-schema/src/concept.rs`). It reads every entity carrying
`db.meta/concept = db:concept`, rebuilds `source` from
`db.concept.with/*`, and names each through the reverse of
`db.name/referent`. From what this plan stores, a listing reads every
`syntax.binding` whose `syntax.definition/kind` is `concept`, takes the
name and signature from the binding, and the fields from the decoded
definition. The notation's prelude can offer it as a query,
`(dialog/concepts ?d name: ?n signature: ?s)`, for tonk's agent guide to
ask in place of `concept:`; or tonk's `concept:` reads it. That is a
change on tonk's side. Until it is made, `concept:` lists only tonk's
old `db.meta/concept` entities, and the migration that rewrites them into
definitions, which is the notation release's, needs pieces 2 and 4.

### Open

- The spelling for retracting a rule (piece 0). The coordinating session
  leans to naming the rule's entity, since the orphan case needs it: a
  rule written out again lowers to a different rule once its concept
  was redefined.
- Whether update (§9 c) is in scope for the notation release.

### Changes on acceptance, 2026-12-02

The coordinating session moved rule retraction first, as piece 0 and
independent of the rest; put `canonical::labelling` in its own pull
request to main; named the migration of tonk's concepts the notation
release's; kept delivery by bundles; asked piece 4 to build on the
window worker's fix to `Live`; added the test that the orphan query
returns the loser's dependents; and agreed the primary as a binding's
default layer.

## 11. Skipping a rule whose concept is not bound, and rules that conclude concepts (under discussion, 2026-12-02)

Not decided. Recorded so the next sitting starts here.

**Maintainer, on stale rules:** "it makes sense to deactivate rules when
concept they assert gets retracted or superseded ... better yet we can do
it on write which is when concepts would be firing and if their rule is
no longer bound maybe they can be retired or simply skipped. Skipping has
benefit of rules coming back online if concept is reasserted again
later."

**Maintainer, on what rules conclude:** "Perhaps deducing / inducing
concepts that in turn deduce facts is the better approach", clarified as
a procedural step, not a change to what is stored: "concepts would be
derived in first turn and then have facts derived from it next turn.
This way inductive rules would still have deductive concept deriviations
which will have inductive fact deriviations".

**Decided the same day, and assigned:** a rule's body is evaluated once
per rule, not once per head field ("Lets fix it ? Seems like a win
either way"). Branch `perf/body-once-per-rule`. It changes no answer
and nothing stored.

**The coordinator's reading, all of it hypothesis:**

- Skipping needs no name in the engine if it is a premise: a read of
  the binding, "this name and signature still points at this
  definition". It fails when the binding moves and holds again when it
  moves back. It depends on section 10's stored bindings.
- The two-step shape puts that premise in one place per concept. A rule
  concludes a tuple of the concept; one projection per concept turns
  tuples into facts, and it is the projection that reads the binding.
  The chat fixture already writes this by hand: `xyz.chat.posted` is
  derived once, and four rules read it and assert facts.
- The tuple has to be one value (a record), or it is split per field
  again, and with it the body.
- Open: whether "next turn" is a later round of the same commit or the
  next commit. A command lives for one tick, and a commit that holds a
  command should hold its effects.
- Open: whether a rule is skipped only when the concept it asserts is
  unbound, or also when a concept it reads was superseded.

## 12. When a rule is skipped (decided 2026-12-02)

Maintainer, 2026-12-02, answering section 11's open questions. This
replaces section 9's and section 11's readings where they differ.

**A name assigned to another concept does not stop the old one.** "If
name got assigned to another concept that does not mean previously held
rule is gone it means it's still addressable by it's entity and can
remain active." So a superseded definition, and every rule that asserts
it, stays live. Supersession moves a name; it retires nothing.

**A retracted concept stops the rules that assert it.** "If it was
retracted however it's different, that means it's gone now and arguably
rules should not be asserting those concepts." He holds this less firmly
than the rest ("One could even argue that perhaps rules that assert
concepts should stay, but I'm less convinced of it"). Skipping, not
retiring: a rule comes back if the concept is asserted again (section
11).

**A concept in a premise changes nothing.** "concept is just a way to
refer to set of attributes as a group. Removing group does not mean you
can't refer to their facts so I think such rules should not be
affected." "Concept in premise does not really produce anything, wheres
concept in the conclusion does."

**No second phase.** The two-step shape of section 11 (a rule concludes
a tuple, a projection writes facts) is dropped: "I'm not sure what I
suggested really helps with anything if we already can evaluate body
once and assert batch of facts. I suspect addressing gaps in current
implementation is probably more effective than adding another phase".
"Next turn" meant a round inside the same commit.

**The coordinator's reading of what follows, hypothesis until built:**

- "Retracted" is the retraction of the definition itself
  (`definition:<hash>`), not of a binding. A name removed or moved
  leaves the definition addressable and so active.
- The skip is a premise of each rule that asserts a notation concept: a
  read that its definition exists. It needs section 10's stored
  definitions (piece 2), so it is a piece after that one. A rule written
  through the engine's API or tonk's YAML has no such premise and is
  unchanged.
- The premise names the definition, so a rule's body, and so its
  identity, says which definition it asserts.
- Retracting one definition silences every rule that asserts it, on
  every replica that sees the retraction. That is the handle for
  retiring a library's old version: retract its definitions, not each
  rule.
- A definition is addressed by content, and a replica that asserts the
  same definition concurrently with another's retraction leaves it
  standing (a retraction retires only the versions it saw).
- Two versions of a concept over the same attributes, both live, derive
  into the same attributes: elections under cardinality one choose
  between the old rules' values and the new ones'. Whoever installs the
  new version retracts the old definition, or accepts that.

Section 9's "orphan" is therefore narrower: a rule is an orphan only
when its concept's definition was retracted, and then it is skipped. A
rule whose concept was superseded is a live rule of an older
definition. Section 9 (a), a spelling to retract a rule, and (b), the
edge from a rule to its definitions, stand. Section 9 (c), update, is
still open.

## 13. The plan for skipping a rule whose concept was retracted (planned 2026-12-02)

Planned on 2026-12-02 for §12, by the session that builds section 10.
Nothing in it is built yet. It was read at engine `cc1785c33` (main)
and notation `242d65b13` (`feat/notation-poc`). Each claim that the
code shows names its file. Each choice is marked as one, and each open
question as open.

### The piece

It comes after section 10's piece 2, stored definitions. Each rule that
asserts a notation concept gets one more premise, its guard: a read
that the concept's definition is stored.

- **What it reads.** The fact `syntax.definition/kind` of
  `definition:<hash>`, with the value `"concept"`. Entity, attribute and
  value are all constant. A choice: it reads `kind` and not
  `syntax.definition/is`, since `is` is the compiled form, a record,
  and the guard needs only to know that the fact is there.
- **Where it is added.** In the expander, where a rule's head applies a
  notation concept and is expanded to the primitive read of its lines.
  The guard is added to the rule's body there. By the time `compile.rs`
  lowers the rule (`ruled`, around line 1126), its head is a read of
  attributes, and nothing says which concept it came from.
- **Which rules get it.** Only a rule whose head (`derive`, `assert`,
  `retract`, or the issuing `hold`) applies a notation concept with a
  stored definition. A rule that names a concept only in a premise gets
  none (§12: "concept in premise does not really produce anything").
  Neither does a rule written through the engine's API or tonk's YAML.
  The exact function in `expand.rs` is not yet found.
- **It is in the rule's identity.** The rule's canonical form keeps its
  premises with their constants (`dialog-query/src/rule/canonical.rs`).
  So the definition's hash is part of the rule's entity. One
  consequence: two definitions over the same attributes now lower to
  two rules where they lowered to one, since a definition's labels or
  description can differ while its attributes do not.
- **What it costs.** A premise with constant entity, attribute and value
  is estimated as a point lookup, `LOOKUP_COST` (100), the least an
  attribute premise costs. The greedy planner takes the cheapest
  feasible premise first, so the guard is evaluated first: one point
  lookup per evaluation of the rule, and nothing else when it fails.
  `estimate_reflects_binding_and_cardinality`
  (`dialog-query/src/planner/feasibility.rs`) pins the estimate. A
  test of the piece asserts the order in the rule's plan.

### What a retraction and a re-assertion do

A definition is retracted by retracting its facts. The notation has no
spelling for it yet: the same open question as piece 0's.

- **A deductive rule.** It derives when read. With the guard failing, it
  derives nothing from the next read on, and its derived answers are
  gone, since none is stored (`branch/session.rs`,
  `it_invalidates_discovery_when_a_rule_is_retracted`, for the rule's
  own retraction). When the definition is asserted again, it derives
  again.
- **An inductive rule.** It fires at commit. With the guard failing, it
  fires no more from the next commit on. What it already wrote stays,
  as it does for a retracted rule (`transaction/induce.rs`,
  `it_stops_firing_a_retracted_rule`).
- **Subscriptions.** A subscription over a deductive rule reads the guard
  as part of its demand, so the retraction moves it, and its rows go.
  Over what an inductive rule wrote, nothing moves, since those facts
  stay.
- **A replica that pulls the retraction.** It skips the rule from its
  next evaluation. A definition is addressed by content. One replica
  retracting it while another asserts the same definition unseen leaves
  it standing after a sync, since a retraction retires only the
  versions it saw (`transaction/migration/convergence.rs`, module doc).

### A hazard the guard brings: it is a trigger

Every attribute a rule's premises name is in its trigger index:
- `dialog.rule/on` for an inductive rule;
- `dialog.rule/reads` for a deductive one.

Both are built from `when` and `unless` alike
(`dialog-query/src/rule/statement.rs`, `on_entities`,
`reads_entities`). So the guard makes `syntax.definition/kind` a
trigger of every guarded rule:

- **Re-asserting a definition fires its inductive rules over every
  current match.** Dispatch evaluates a candidate seeded by the row that
  touched it (`transaction/induce.rs`, module doc). The guard's row
  binds only the constant definition, so the rest of the body is
  evaluated in full. "Coming back online" is then a catch-up: one
  firing for every match that holds now, including matches that arose
  while the rule was skipped. The novelty check keeps a head already
  present from being written twice, but a head that was never written
  is written then.
- **Writing a definition touches every guarded rule.** Any definition
  written touches the attribute, of every definition. So every guarded
  inductive rule is a candidate in that commit. Every guarded deductive
  rule's conclusions count as touched through derivation, and inductive
  rules reading those are evaluated in full (`induce.rs`, the cases
  listed in its module doc). Piece 2 writes definitions when a library
  is installed, and on each document submitted if it writes them again.

Options, not decided:

1. **Keep the guard a trigger.** Accept the catch-up on re-assertion,
   and have piece 2 write a definition only when it is not already
   stored. The cost then falls on each install and re-assertion.
2. **Keep the guard out of the trigger indexes.** It would be evaluated
   when the rule is evaluated, but no write to a definition would
   trigger it. A retraction then stops the rule from its next
   evaluation, and a re-assertion resumes it from the next commit that
   triggers it otherwise, with no catch-up. This is an engine change:
   the rule body has to mark the premise, and that is a format and
   identity change to stored rules (a CHANGELOG compatibility entry).
3. **Make the guard a built-in the engine knows,** in place of a premise:
   "this rule asserts definition D". This is also an engine change, and
   it gives the engine a notion of a definition it has avoided so far.

I lean to option 2: §12's "skipping, not retiring" reads as resuming,
not catching up. It is the maintainer's call.

### Two concepts over the same attributes

A concept whose name another took over, and that is not retracted, keeps
its rules live (§12, §14). Its rules and the other concept's then derive
into the same attributes, as any two rules over shared attributes do:

- Under cardinality many, both values are there.
- Under cardinality one, readers elect among them by standing. A derived
  row's standing is the greatest standing among the facts its match
  cites (`notes/attribute-heads.md`, election over the union). So the
  winner per entity is the rule whose premises read the newer facts,
  not the concept defined later.

Whoever takes over the name and wants the earlier concept's rules to
stop retracts its definition.

### Tests

Written first, on the volatile and the filesystem providers:

1. A retracted definition: a guarded deductive rule derives nothing at
   the next read, a guarded inductive rule fires no more at the next
   commit, and the retraction writes nothing else. The test checks
   that no other fact changed.
2. The definition asserted again: the deductive rule derives again, and
   the inductive rule fires again. Under option 1 the test pins the
   catch-up firing; under option 2, that there is none.
3. A rule that only reads the concept in a premise is unaffected by the
   retraction.
4. A rule whose concept's name moved to another definition (the binding
   superseded, the definition not retracted) is unaffected.
5. A replica that pulls the retraction skips the rule. A replica that
   asserted the same definition concurrently, unseen, leaves it standing
   after the sync.
6. The guard is the first step of the rule's plan.
7. Two concepts over one attribute of cardinality one: the elected
   value follows the standing of the facts cited, as above.
8. A subscription over a guarded deductive rule moves on the retraction,
   and again on the re-assertion.

### Open

- Option 1, 2 or 3 above.
- The spelling for retracting a definition, which is the same question
  as piece 0's spelling for retracting a rule.
- Which function in `expand.rs` the guard is added in, to be found when
  this piece is built.

## 14. What a concept is (maintainer, 2026-12-02)

In answer to the coordinator's "two versions of a concept":

"Two versions of the concept is not a thing, concept should be defined
in terms of attribute relations agnostic of spelling or naming. Giving
same concept two names is totally fine. If you changes relation in the
concept that's not a second version it's different concept that may take
over a name if signature and name stayed same. That doesn't remove
concept or stops rules. If you retract concept concept (attribute
holding it's definition) then rules stop".

So:

- A concept's identity is its attribute relations. Its name is not part
  of it, and neither is how it was spelled.
- One concept may be bound under several names.
- Changing a relation makes another concept. It may take over the name
  (same name and signature). The earlier concept is not removed and the
  rules that assert it keep running.
- Retracting the concept, that is the fact that holds its definition,
  stops the rules that assert it.

This withdraws the coordinator's question whether installing a library
should retract what it "supersedes": taking over a name retires nothing,
by decision. Two concepts that share attributes each derive into them,
as any two rules over shared attributes do.

**Shared attributes (maintainer, 2026-12-02).** "two concepts derived
with shared attributes do derive either same values and converge or we
pick winner deterministically and I believe there's already logic for
that in place". The logic he means, as the concurrency worker read it
(not re-verified by the coordinator): under cardinality one a reader
elects by standing, and a derived row's standing is the greatest
standing among the facts its match cites (`notes/attribute-heads.md`,
election over the union); under cardinality many every value stands. So
the winner is the same on every replica that holds the same facts, and
it is chosen per entity by the facts cited, not by which concept was
defined later.

**Labels (maintainer, 2026-12-02).** "Compiled definition should do same
normalization trick as rules to have canonical entities". Labels are
naming: a definition's entity comes from its canonical form as a stored
rule's does, and the author's labels live with the binding. So
`(todo ?t title: ?x)` and `(task ?t name: ?x)` over the same attribute
lines are one concept under two names; the engine's own concept entity
already leaves field names out (`concept/descriptor.rs` ~297-318).
Piece 1 does this (§10, piece 1).

**Queries (maintainer, 2026-12-02).** "Similar thing for queries except
without names they're kind if inert". A query's, and so a view's,
definition is canonical and nameless as a concept's is, and may be bound
under several names. A query whose name moved to another definition is
not stopped, because nothing runs it: it answers only when asked, and it
is asked by name. So nothing has to be skipped or retracted for a query
that lost its name; it stays findable by its entity, and a stored caller
that inlined it keeps it (section 10).
He added: "Still around but they don't do anything unless selected or
subscribed to". So a query whose name moved is still there and still
answers a select or a subscription that reaches it (by its entity, or a
subscription opened before the name moved); it only costs nothing while
nobody asks.
