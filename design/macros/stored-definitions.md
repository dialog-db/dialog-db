# The canonical stored form of a definition

Status: **a problem statement and options, for the maintainer to choose
from. Nothing here is decided by this document, and nothing is to be built
from it before he has reviewed it.** Written 2026-12-24 by a session on
branch `design/stored-definitions`.

How to read it:

- A statement of how things are cites a file and line, a requirement's
  number (R1 to R78 are `design/notation-requirements.md` on
  `docs/notation-requirements`), or an issue.
- A number marked **measured** came from
  `rust/dialog-notation/tests/stored_definitions.rs` on this branch. Run it
  with `cargo test -p dialog-notation --test stored_definitions -- --nocapture --test-threads=1`.
- Anything marked **proposed** is this session's. Anything marked
  **taken, to confirm** is a call this session made alone, with the
  alternative beside it.
- "He" is the maintainer, Irakli. His words are quoted with their date.

Where this stands beside what exists on this branch:
[`design/stored-definitions.md`](../stored-definitions.md) and its folder
are the topic's earlier work (2026-12-03 to 2026-12-07). It decided
direction (definitions as facts, addressed by content, names as facts) and
proposed `definition:`, `source:` and `binding:` entities. It predates the
decision that a rule about syntax is an ordinary rule (2026-12-23), body
format 6, and the source map built in #1185. This document does not
replace it. It takes the one question that work left open and that
everything now waits on: the stored shape.

## 1. The problem

A user cannot define a rule about syntax and have it stored and synced.
His words, 2026-12-24: "I don't care about syntax rules if users can't
define them and sync them".

A rule about syntax is now an ordinary `deduce`. Its premise reads a form
by a pattern, ``(?f :syntax/form `PATTERN)``. Its conclusion holds a
template. So the question is not how to store a rule about syntax. It is
what one stored form of a definition is, such that this rule is one case
of it. His words, 2026-12-23: "what we should do is define a good
canonical form that makes most sense for us and migrate everything to it".

### What must be true of a stored definition

Each row is a requirement and where it comes from. The last column says
whether the stored rule of today meets it, with the evidence. "Today" is
this branch: `feat/syntax-rules-engine-alone` at `5ce43ba6`, which has
body format 6 and does not have the source map of #1185.

| # | Requirement | Source | Today's stored rule |
|---|---|---|---|
| Q1 | What is stored is data, not text that must be parsed. | "We should be storing data not strings that we then need to parse" (2026-12-23). R66: "we would not store source". | **Met in part.** The body is dag-cbor of the rule's descriptor, not text (`rust/dialog-query/src/rule/body.rs:1-6`). But it is one opaque `Value::Bytes` (`rule/statement.rs:437-441`): no query or pattern can read inside it, and it is decoded whole. Whether that counts as "data" is question 2 of part 7. |
| Q2 | One canonical form for a rule, a claim, a concept, and a rule about syntax. No form of storage for rules about syntax alone. | "I don't think we should try and shape claims into attributes or rules into something else"; "I do not think we should make custom forms for the syntax rules which increases decoherence" (2026-12-23). | **Not met.** Three shapes exist: a rule is a bytes body with index facts; a claim is five facts, one a field (`dialog-corpus/src/tree.rs:1704-1710`); a concept stores nothing of its own (part 2). |
| Q3 | The stored form is the compiled form, the one cheapest to evaluate. | R66: "Store compiled form the most efficient representation for evaluating" (2026-12-05). | **Met in part.** The body is the canonical spelling, which is decoded, analysed, typed and planned at load (`design/stored-definitions/design-source-map.md`, "Facts this rests on"). It is not what the evaluator runs. |
| Q4 | Identity is the hash of the canonical spelling. Two spellings that differ in names or in the order of premises are one definition. A definition is never changed. | R67; #1189 "Identity from the canonical spelling, never from the name"; `notation-requirements.md:1827`. | **Met for ordinary rules.** `rule:<merkle reference of the canonical spelling>` (`rule/reference.rs:1-12`, `rule/deductive.rs:877-886`). For a rule that holds a pattern value: measured in part 3. |
| Q5 | A set pattern inside a definition is spelled with its members in canonical order. | #1189, requirements. | **Measured in part 3.** |
| Q6 | A source map beside the definition, never in its identity, holds: names as written and the entities they resolved to; the order of parameters and premises as written; `start-column` and `end-column`; every macro expansion. The form before expansion can be printed back. A rename shows in what is printed. | R66, with his words of 2026-12-04 to 2026-12-14. Milestone criteria 1 to 7. | **Not met on this branch**: nothing is kept (`body.rs:70`, "What the author wrote is not stored"). **Met for names of one kind** on `feat/notation-integration`: #1185 stores `dialog.source/names`, stored name to written name, for a deduction's head layer variable only. No order, no span, no entity, no expansion (#1214's closing comment: "The map holds names only"). |
| Q7 | Each spelling of one definition keeps its own map. | Milestone criterion 3. | **Met on #1185**: one fact of cardinality many on the rule's entity, one value a spelling (`rule/source.rs:19-21` at `0c1f330c6`). |
| Q8 | A name is a fact that points at a hash. A definition goes when its last name does. A use whose definition is no longer named shows `<name>#<hash segment>`. | R67 (2026-12-05). | **Not met.** A rule has no name fact but an effect's `dialog.rule/name` (`tree.rs:1665`). A rule about syntax's `:name` is inside the lowered body (part 3). |
| Q9 | A keyword written on a form is a relation asserted on the form itself. | R40 (2026-12-14). | **Not met.** "A rule's `:name` is stored nowhere today" (R40, State). |
| Q10 | A definition not used is not fetched. A rule about syntax is found by the word its pattern is about. Definitions fall in one region of the tree, so fetching one brings neighbours. A separate partition only "if it would make a real difference". | 2026-12-23: "syntax rules that are not used should not be replicated"; "Sure we need to index them"; "we do want those definitions to fall in the same tree region". | **Met in part.** A rule is found by one key, `dialog.rule/derives is = on:<relation>`. There is no index by word. Bodies sort by hash, so a word's rules are scattered (part 4, "Finding"). |
| Q11 | What is stored carries a version, so there is a path to migrate. | "We should absolutely version things so we have path to migrations when necessary" (2026-12-23). | **Met.** `{"format": 6, "rule": …}` (`body.rs:5`), with `Branch::upgrade_rules` as the path for formats 0 to 5. |
| Q12 | Compatibility is owed to what v0.5.0 stored. 0.6 is the one breaking release, and it migrates rules. | R3. "next update will be 0.6 and it will need to migrate rules" (2026-12-01). | **Met by design**: formats 0 to 5 are read and `upgrade_rules` rewrites them (`body.rs:20-27`). What v0.5.0 holds is in part 2. |
| Q13 | Nobody owns a relation. Any peer who can write can add a rule. So detection, not prevention. A mark under `dialog.` is an index a reader checks against the rule. | 2026-12-23: "there is no owner of the relation anyone with write access to db can write things". Spec 001, "The relations of syntax are reserved". | **Met for the body**: a reader checks a body against its entity (`rule/deductive.rs:782-789`, `stored_as`), and a mismatch is reported as `forged` (`dialog-repository/src/rules/error.rs:150`). Index facts are not checked against the body on a pull. |
| Q14 | Replicas converge: the same writes, in any order, end in the same state. | R26. #1189's comment of 2026-12-23: "He has said replicas must converge." | **Met for storage** (facts are a set). **Open for meaning** when one replica cannot read a body another can: part 4, "A body a replica cannot read". |
| Q15 | Data a replica did not write never stops it. What it cannot use is set aside and reported. A peer's source map that does not decode leaves the definition working. | R2. Milestone criterion 5. | **Met**: `dialog.rule/invalid`, `dialog.rule/error` with kinds `older`, `newer`, `forged`, `undecodable`, `ill-typed`, `cycle` (`rule/statement.rs:102-130`). |
| Q16 | Everything of a definition is under `dialog.`, written by dialog only. | R39. | **Met**: `RULE_STORAGE`, `is_reserved` (`tree.rs:1658-1667`, `:1761`). Enforced at a local commit and not on a pull. |
| Q17 | What a rule about syntax means is the engine's evaluation of it. Matching before the engine is a faster way, and nothing of it is stored. | "inversion should be implementation detail like JIT" (2026-12-23). | **Bears on what is stored**: see part 3, "What there is to store". |
| Q18 | A stored form can be taken back. | "No we need to figure out retracting forms" (2026-12-04). | **Met for a rule**: `(retract rule:<hash>)`. |
| Q19 | No regression of the perf or soak gates. | Decision 11 of the handover. | **A cost is known**: one more fact a rule cost `rule-install` +9.3% to +27.5% (`notation-requirements.md:1847-1859`). Every option below that adds facts pays it. |

### The gap, in one paragraph

Today's stored rule already meets identity, version, quarantine and
reservation. It does not meet four things. It is not one form with claims
and concepts (Q2). It keeps almost nothing of what the author wrote (Q6).
It has no name facts (Q8, Q9). It cannot be found by word (Q10). And for a
rule about syntax there is a fifth, which the next parts measure: the
thing the engine compiles is not the thing the author wrote. One authored
rule becomes one to four ordinary rules, and which of the two is "the
definition" is the first question for him.

## 2. What is stored today

All of this section is measured on this branch by
`a_claim_a_concept_and_a_rule_as_stored` in the test named above, unless a
line cites something else. The test's whole output is
[`stored-definitions/measurements.txt`](stored-definitions/measurements.txt).
The document applied is three claims, the concept and one rule over the
todo fixture's relations (`rust/dialog-notation/tests/fixtures/todo.clj`,
lines 8 to 10 and 44):

```clj
(claim (:todo/text text) :xyz.todo/text)
(claim (:todo/state [:open :done]) :xyz.todo/state)
(claim (:todo/loud text) :xyz.todo.loud/text)
(concept (?t :todo/pending {:text ?x})
  (?t :todo/text ?x :todo/state :open))
(deduce (?t :todo/loud ?x) (?t :todo/text ?x))
```

After it is applied, the branch holds **nine facts under `dialog.`** for
these six forms, and a revision record. "Bytes" below is entity plus
attribute plus value, each counted once.

### The rule

`(deduce (?t :todo/loud ?x) (?t :todo/text ?x))` is four facts on one
entity, 546 bytes:

| entity | attribute | value | bytes |
|---|---|---|--:|
| `rule:GM8nZ8HH…ttLZQ` | `dialog.rule/source` | 185 bytes of dag-cbor | 252 |
| same | `dialog.rule/conclusion` | `concept:2L2rvWAY…ivu6` | 123 |
| same | `dialog.rule/derives` | `on:xyz.todo.loud/text` | 89 |
| same | `dialog.rule/reads` | `on:xyz.todo/text` | 82 |

The body, decoded:

```
{"format": 6,
 "rule": {"deduce": {"~0": {"the": "xyz.todo.loud/text"}},
          "when": [{"assert": {"cardinality": "one", "the": {"symbol:": "xyz.todo/text"}},
                    "where": {"is": {"?": {"name": "~0", "type": {"type": {"text": {}}}}},
                              "of": {"?": {"name": "this", "type": {"type": {"entity": {}}}}}}}]}}
```

- `?x` is `~0` and `?t` is `this`. The names the author wrote are gone
  (`rule/canonical.rs:1-12`).
- The short name `:todo/loud` is gone. The body holds the attribute it
  resolved to, `xyz.todo.loud/text`. Nothing stored says the author wrote
  `:todo/loud`.
- **What the hash is taken over.** Not these bytes. The entity is the
  merkle reference, under the type `RULE`, of a map of the rule's kind to
  its set of writes, the set of its premises, and where present its
  negated premises, `needs`, name and trigger
  (`rule/reference.rs:129-183`). The premises are a set, so their order is
  not in it. A reader decodes the body, computes this again, and compares
  it with the entity (`rule/deductive.rs:782-789`).
- **Three copies.** Every fact is written in three orders, by entity, by
  attribute and by value, and a value up to 4,096 bytes is held inline in
  the key (`dialog-corpus/src/key.rs:125-159`, `:196-224`;
  `guide/src/keys.md:466`). So the 185 bytes of body are in the tree three
  times. This is read from the code, not measured here.

### The concept

`(concept (?t :todo/pending {:text ?x}) …)` stores **no concept**. It
stores one rule, five facts, 808 bytes: a body of 362 bytes, a
conclusion, two `reads` and one `derives` of `on:concept.todo/pending`.
Its write holds a pattern, the record `{:text ~0}`:

```
"deduce": [{"attribute": {"the": "concept.todo/pending"},
            "is": {"match": {"map": [[{"text:": "text"}, {"?": {"name": "~0"}}]]}},
            "of": {"?": {"name": "~1"}}}]
```

- So a pattern value inside a stored rule exists today, in format 6, for
  an ordinary concept.
- The engine's own `concept:<hash>` entity (`dialog.rule/conclusion`) is
  made of attributes and holds no name. Nothing is stored on it but, where
  it applies, the marker `dialog.concept/transient` (`tree.rs:1682`).

### The claims

The three claims store **nothing**. The branch holds no
`dialog.attribute/*` fact after the document is applied. A claim lives in
the analyzer's memory, and a second replica does not know it.

The engine has a stored form for an attribute's declaration, which the
notation does not write: five facts on `the:<reference>`,
`dialog.attribute/identifier`, `/type`, `/cardinality`, `/among`,
`/description`, written by `Transaction::declare` as machinery
(`tree.rs:1693-1710`; `dialog-repository/src/repository/branch/attributes.rs`).
Its identity is the merkle reference, under `ATTRIBUTE`, of the relation,
cardinality, type and listed values
(`dialog-query/src/attribute/descriptor.rs:842-865`). This is a third
shape: a record spread over five facts, one a field.

### What a source map adds

On this branch, nothing. On `feat/notation-integration` since #1185
(`0c1f330c6`, read through the GitHub API, not fetched here):

- One fact on the rule's own entity, `dialog.source/names`, value bytes:
  dag-cbor of `{names: [{stored: "~1", written: "layer"}]}`
  (`rust/dialog-query/src/rule/source.rs:11-17`, `:67-80` at that commit).
  About 33 bytes for one name, by arithmetic, not measured.
- Not in the rule's identity. Two spellings of one rule are one entity
  with two values of the attribute (`source.rs:19-21`).
- It holds one kind of name only, the layer variable of a deduction's
  head. No rule a local commit can produce stores one today (#1185's
  body).
- Why bytes and not a composite value, from that file: "building a
  composite and its reference for every rule installed cost a rule install
  a third of its instructions".
- What the fact costs: `rule-install` +27.5% as a separate `source:`
  entity of two facts, +14.48% as one fact, +9.3% as one fact written only
  when the map adds something (`notation-requirements.md:1847-1859`).
  "Almost all of that cost is the tree write of the extra fact, which no
  smaller encoding avoids" (`:1849`).

### What v0.5.0 stored

Read at tag `v0.5.0` (`875cc7f1`).

- **A rule**: the same shape. `rule:<base58 of a merkle reference>`, with
  `dialog.rule/source` (bytes, dag-cbor, `{"format": 3, …}`),
  `/conclusion`, `/derives`, `/reads`, and for an inductive rule
  `/induces` and `/on` (`rust/dialog-query/src/rule/statement.rs:266-357`
  and `rule/body.rs:1-6` at the tag). Written as an application's own
  facts: v0.5.0 let an application write all of `dialog.rule/`
  (`dialog-corpus/src/tree.rs:1548-1561` at the tag).
- **A concept**: nothing but the marker `dialog.concept/transient`.
- **An attribute's declaration**: nothing. `dialog.attribute/` does not
  appear at the tag.
- **A rule about syntax, a claim of the notation**: nothing. There is no
  `dialog-notation` crate at the tag.
- **What moved since.** Every rule, concept and attribute identity: the
  head went from one concept to a set of writes, an attribute's hash from
  `{the: [list], pick, …}` to `{the, cardinality, …}`
  (`dialog-query/src/migration.rs:22-27`, generations 1 and 2). A v0.5.0
  rule on this release is inert, reported as `older`, until
  `Branch::upgrade_rules` installs it again in format 6 under its new
  identity (`CHANGELOG.md:7080-7104`). The upgrade is idempotent, and two
  replicas that run it write the same facts
  (`dialog-repository/src/repository/branch/upgrade.rs:137-149`).

So "migrate everything" has one thing to migrate from a release: rules in
format 3, and the transient marker. A path for it exists and is tested
(`branch/transaction/migration.rs`, eleven tests). Claims, concepts as
definitions, names and source maps have nothing stored in any release.
Whatever is chosen for them is new, not a migration.

### A real space's size

tonk-team, as the 0.5.0 fixture holds it: 284 concepts, 135 rules (115
inductive, 20 deductive), 89 transient marks, a rule about 1.1 to 1.3 KB
(`design/macros/design-clauses.md:673` on `claude/spec-001-inner-forms`;
not measured again here). The two rules above are smaller, 546 and 808
bytes, since they read one and two relations.
