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

## 3. Three rules about syntax, carried through every option

### What there is to store

A rule about syntax exists in two shapes on this branch, and they are not
the same thing.

- **The rule as its author wrote it**: one `deduce`, with a pattern after
  a backtick in a premise and a template after a backtick in the
  conclusion.
- **What the engine evaluates**: the engine-alone lowering
  (`rust/dialog-notation/src/syntax_rules/lower/whole.rs`) turns the one
  rule into ordinary `deduce` rules over three relations of a form
  (`syntax.form/operator`, `syntax.form/value`, `syntax.form/key`, and with
  keyword pairs `syntax.form/keyed` and `syntax.form/after-keywords`),
  with the engine's own patterns over the form's value. It writes one
  rule for each case the engine cannot say in one pattern: a set that may
  be empty, a key that may be left out, keyword pairs or none.

Measured, how many stored rules one authored rule becomes today:

| rule | as written | stored rules | of which |
|---|--:|--:|---|
| (a) `app/overdue` | 113 bytes | 1 | |
| (b) `app/assert-each`, no pairs | 185 bytes | 2 | the set empty or not |
| (b') `app.do/induce` | 307 bytes | 4 | the set empty or not, and two helper rules for its two `distinct` |
| (c) `app/assert-each`, with pairs | 221 bytes | 4 | set empty or not, times pairs or none |

So the first thing to settle is which of the two is the definition. R66
says the compiled form is stored and what was written is derived from a
source map with "every macro expansion". Read one way, the lowered rules
are the definition and the lowering is an expansion the map records. Read
the other way, the authored rule is the definition and lowering is how the
engine plans it. The options below differ first on this.

The four options, named here and argued in part 4:

- **A. The lowered rules, stored as rules are today.** Nothing changes in
  the body format. An index by word, a source map and names are added
  beside them.
- **B. One rule for one authored rule, in the engine's own body.** The
  body is today's, extended so that the pattern a form is read by and the
  template are whole values in it, the set members as a set. Lowering
  moves to where a rule is planned. A is what B is today wherever the
  engine can say a pattern in one piece; (a) already is.
- **C. The canonical core form, kept as the value a form is kept as.**
  Every definition, a rule, a claim, a concept, is one canonical
  `(deduce …)`, `(induce …)` or `(claim …)` form, stored as a composite
  value (`design/composite-value.md`), named by that value's reference.
- **D. The parts as facts.** A definition is a `form:` entity and each of
  its parts is a fact about it, as R40 says of a keyword on a form.

### (a) The smallest: one pattern, one expansion

As written (`tests/syntax_rules_engine.rs`, `OVERDUE`), 113 bytes:

```clj
(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue
  (?f :syntax/form `(app/overdue ?t)))
```

**A.** One rule, five facts, 1,333 bytes (measured):

| entity | attribute | value | bytes |
|---|---|---|--:|
| `rule:3QBNgwmf…4yLcc` | `dialog.rule/source` | 876 bytes of dag-cbor | 943 |
| same | `dialog.rule/conclusion` | `concept:Ai9aazRQ…iYp3` | 123 |
| same | `dialog.rule/derives` | `on:syntax.rule/expansion` | 92 |
| same | `dialog.rule/reads` | `on:syntax.form/operator` | 89 |
| same | `dialog.rule/reads` | `on:syntax.form/value` | 86 |

The body (measured; the two `composite:map` constants are the quoted
`:todo/overdue` and `true`):

```
{"format": 6, "rule": {
  "deduce": [{"attribute": {"cardinality": "many", "the": "syntax.rule/expansion"},
              "of": {"?": {"name": "~0"}},
              "is": {"match": {"map": [
                ["is", {"map": [["operand", {"map": [["items", {"list": [<51 bytes>, <38 bytes>]}],
                                                     ["terms", {"map": []}], ["type", "parameters:"]]}],
                                ["operator", {"?": {"name": "~2"}}], ["type", "application:"]]}],
                ["rule", "app/overdue"]]}}}],
  "when": [{"assert": {"the": "syntax.form/operator"}, "where": {"of": "~0", "is": "app/overdue"}},
           {"assert": "==", "where": {"this": "~1", "is": <6 bytes>}},
           {"assert": {"the": "syntax.form/value"},
            "where": {"of": "~0",
                      "is": {"match": {"...": {"?": {}}, "map": [["operand", {"...": {"?": {}}, "map": [
                        ["items", {"list": [{"?": {"name": "~2"}}]}], ["terms", {"?": {"name": "~1"}}],
                        ["type", "parameters:"]]}]]}}}}]}}
```

- *Identity* is taken over the lowered rule: its one write, its three
  premises as a set. The rule's name is inside the write
  (`["rule", "app/overdue"]`), so it is in the identity.
- *Two spellings.* `?f ?t` renamed `?form ?todo`: **one entity**
  (measured, asserted). The same rule with no `:name`: **two entities**
  (measured), because the driver names an unnamed rule by the reference
  of its form as written (`syntax_rules/lower.rs:483-494`) and that name
  is in the body.
- *The word.* `app/overdue` is a constant in a premise. No index fact
  holds it. `derives on:syntax.rule/expansion` is the same for every rule
  that concludes an expansion.
- *Source map.* Names (`~0` is `f`, `~2` is `t`), and the record of the
  lowering: that these three premises and this write were one pattern
  premise and one template. Without that record the map cannot give the
  authored rule back, so for A the map holds, in effect, the pattern and
  the template as written: about the 576 bytes the authored form is as a
  value (measured).
- *Printed back from the body alone* (by hand; no printer of a stored
  rule exists on this branch):

  ```clj
  (deduce (?~0 :syntax.rule/expansion* {:rule "app/overdue" :is {:operator ?~2 :operand {:items [':todo/overdue 'true] :terms {} :type :parameters} :type :application}})
    (?~0 :syntax.form/operator "app/overdue")
    (?~1 = {})
    (?~0 :syntax.form/value {:operand {:items [?~2] :terms ?~1 :type :parameters} ...}))
  ```

  With the map as described: the rule as written, less its layout.

**B.** One rule. Proposed body, not built: one write whose `is` is the
template, one premise that reads `syntax/form` by the pattern, the word
inside the pattern, no `{:rule … :is …}` wrapper and no helper premise.
Bytes: not measured; below A's 876, since it is A's body less those three
things.

- *Identity*: the one write and the one premise. The name is not in it;
  it is a fact beside (part 4, "Shared").
- *Two spellings*: one entity for renamed variables, by the same
  labelling that gives it today (measured for A). Named or not makes no
  difference, since the name is outside.
- *Source map*, proposed shape, 234 bytes in dag-cbor (measured on a
  hand-built map, `proposed_source_maps`): names, the order of premises
  and conclusions as written, each short name with the entity it resolved
  to, the name, and a span of columns for each premise and conclusion.
- *Printed back from the body alone*:

  ```clj
  (deduce (?~0 :syntax/expansion `(?~1 :todo/overdue true))
    (?~0 :syntax/form `(app/overdue ?~1)))
  ```

  With the map and the name fact: the rule as written, less its layout.

**C.** One fact: `(definition:<reference> dialog.definition/form <composite>)`.
The authored form as a value is 576 bytes (measured); the canonical form
renames two variables and drops `:name`, so about that. With entity and
attribute, about 650 bytes, and index facts beside.

- *Identity*: the reference of the canonical form's value. No decoding is
  needed to check it; canonicalizing is needed to check that it is
  canonical.
- *Two spellings*: **today two entities**, `form:4Pyk2eT3…` and
  `form:3jcDDigW…` (measured): a form's value keeps the names written.
  One entity needs a canonicalizer that reads a pattern and a template.
  None exists: `rule/canonical.rs` works on the engine's premises, not on
  forms.
- *Source map and printing*: as B.

**D.** About 24 nodes in the authored form (counted by hand), each an
entity with at least a fact for its kind and one for each child. Not
built or measured: some 50 to 70 facts, where A, B and C write 5, about 6
and about 3.

### (b) A rest, and a template written once for each member

As written, 185 bytes. It is the port's `app/assert-each`
(`tests/syntax_rules_engine.rs`, `PORT_OVER`) without its keyword pairs:

```clj
(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))
```

**A.** Two rules, ten facts, 3,750 bytes (measured): bodies of 1,422 and
1,414 bytes. The first reads the set's members by `[... (each [_ ?fact])]`
and refuses the empty set; the second is the empty set, kept as one blank
member. As the lowering writes the first:

```clj
(deduce (?f :syntax-rule/expansion* {:rule "app/assert-each" :is {:operator 'app/do :operand {:items [] :terms
          {:effect {:entries [... (each {:operator 'assert :operand {:items [?fact] :terms {} :type :parameters} :type :application})] :set true :type :map}
           :when {:entries ?premise :set true :type :map}} :type :parameters} :type :application}})
  (?f :syntax-form/operator "app/assert-each")
  (?f :syntax-form/value {:operand {:items [{:entries [... (each [_ ?fact])] :type :map} ... ?premise] :terms ?terms1 :type :parameters}})
  (unless (?fact = ['_]))
  (?terms1 = {}))
```

- The rest `... ?premise` and the `each` are in the stored body, under
  the wire keys `...` and `each` (`rust/dialog-query/src/pattern.rs:1088`,
  `:1096`). So the engine's pattern values do hold a rest and a template
  for each member today.
- *Identity*: two entities for one authored rule. Retracting the rule is
  retracting both, and nothing stored says they belong together.
- *Two spellings.* The port's `app.do/induce`, four premises, written
  with other names and its premises in the opposite order: **the same
  four entities** (measured). Two named parts of a pattern in the other
  order, `{:when ?w :effect ?e}` and `{:effect ?e :when ?w}`: **one
  entity** (measured).
- *Two members of a set in the other order*,
  `#{(first ?a) (second ?b)}` and `#{(second ?y) (first ?x)}`: **two
  entities** (measured, `members_and_keys_in_either_order`). The lowering
  takes named members out one after another with `collection/apart`, in
  the order written, and that chain is in the body. #1189 requires one
  identity here. A does not give it.
- *Source map*: as (a), for each of the two rules, or once for the pair
  if something ties them.

**B.** One rule. The set that may be empty is one pattern, and the two
cases are the planner's. Bytes: not measured; about one of A's two
bodies, 1.4 KB.

- *Identity*: one entity. The members of a set pattern are a set in what
  is hashed, as premises are (`rule/reference.rs`, `Type::SET`), so their
  order is not in it. **Not built**: the labelling has to tell members
  apart by what they hold, and two members alike but for their variables
  (`#{(item ?a) (item ?b)}`) are the case the tie-breaking search exists
  for (`canonical.rs:70-71`, bound 1,024).
- *Printed back from the body alone*:

  ```clj
  (deduce (?~0 :syntax/expansion `(app/do {:effect #{... (assert ?~1)} :when #{... ?~2}}))
    (?~0 :syntax/form `(app/assert-each #{... ?~1} ... ?~2)))
  ```

**C.** One fact, the canonical form, about 956 bytes as a value
(measured on the authored form), about 1.03 KB with entity and attribute.
Set members are a map's entries in a form's value, whose order the
reference ignores (`syntax.rs:1275-1277`), so member order would not be
in the identity. Renamed variables are, until a canonicalizer exists.

**D.** Not counted. More nodes than (a), in the same proportion.

### (c) Keyword pairs

As written, 221 bytes, the port's `app/assert-each` as it is:

```clj
(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))
```

How keyword pairs are read is open (#1407). The two ways:

- **K1, facts beside the form** (built, the interim): where a form is
  kept, its pairs are read out once into two more facts of its entity,
  `syntax.form/keyed` and `syntax.form/after-keywords`
  (`lower/whole.rs:58-75`).
- **K2, the reader keeps pairs as named parts**: the form's own tree
  changes, and with it the identity of every call with pairs. Not built.

**A under K1.** Four rules, 24 facts, 8,610 bytes (measured): bodies of
1,531, 1,523, 1,687 and 1,679 bytes. Two read the pairs from
`syntax.form/keyed` and the parts after from
`syntax.form/after-keywords`; two are for a form with no pairs. Each of
the four is an entity of its own.

**A under K2.** Not built, so not measured. The pairs would be the named
parts of the form's value, read as `:terms ?keywords`, so the rule would
lower as (b) does: two rules, about 3.8 KB. **The stored rules, their
count and their identities differ between K1 and K2.** A stores a guess.

**B.** One rule. Under K1 its pattern says pairs by a construct the
engine does not have ("the engine gets a feature only this needs", in
the handover's words), or the pairs stay two premises and the rule is
lowered before it is stored, which is A. Under K2 its pattern is (b)'s
with `... ?keywords` among the named parts. **B's stored body differs
between K1 and K2** unless the pattern in the body is a pattern over a
form (a kind of value the engine knows as a form) and not over the tree
a form's value happens to be. That is the dependency on stage A in part
8.

**C.** One fact, about 1,128 bytes as a value (measured on the authored
form). The pattern is stored as the form the author wrote,
`... {?key ?value}`, which is one node whichever way pairs are read from
the forms it is matched against. **C's stored form is the same under K1
and K2**, as long as the backtick keeps its content as written. What does
change under K2 is the rule's own `:name :app/assert-each`, a keyword
pair on the `deduce`; the canonical core form writes it as a named part
already, so the identity does not move.

**D.** As C for what depends on K: the nodes are the authored form's.

Source map for (c), proposed shape: 268 bytes (measured on a hand-built
map). For `app.do/induce`, with five variables, four premises and five
short names: 498 bytes.

### What part 3 shows

| | A | B | C | D |
|---|---|---|---|---|
| stored rules for a, b, b', c | 1, 2, 4, 4 (measured) | 1, 1, 3, 1 (b' keeps its two helpers) | 1, 1, 1, 1 | 1 each, as many facts as nodes |
| bytes once for a, b, c | 1,333 / 3,750 / 8,610 (measured) | below 1.3 KB / about 1.9 KB / about 2.1 KB (estimated from A's bodies) | about 0.65 / 1.03 / 1.2 KB (form values measured, not canonical) | not measured |
| renamed variables, premises reordered | one identity (measured) | one identity (same labelling) | two today (measured); needs a new canonicalizer | as C |
| set members reordered | **two identities** (measured) | one, if built as a set | one (a form's reference ignores it) | one |
| a rule with no name, renamed | **two identities** (measured) | one | one | one |
| the same under K1 and K2 | **no** | only with a pattern over forms | yes | yes |
| printed from the body alone | the lowered rules | the rule, canonical names | the rule, canonical names | the rule, canonical names |

## 4. The options

### Shared by every option

These five are needed whichever body is chosen. They are proposed here
once; the options differ only where a line says so.

- **S1. An index by the constant of a guard.** Proposed: one fact on the
  definition's entity for each word its patterns take,
  `(rule:<h> dialog.rule/takes word:<operator>)`, written by dialog when
  the rule is installed, derived from the body, and checked against the
  body by a reader before use (spec 001: "take the fact as an index").
  It is the spike's `takes` (`store.rs:60` on
  `spike/syntax-rules-partial-replica`), kept under `dialog.rule/` since
  there is one family. It is general: a rule whose first premise reads a
  relation with a constant is found by that constant, which is what the
  engine's rule dispatch already does in memory (`design-clauses.md`,
  "a rule set indexes its rules by a guard"). `word:app/do` sorts beside
  `word:app/tag`, so a namespace's words are neighbours
  (`dialog-corpus/src/key/varkey.rs:385-392`).
- **S2. A source map, one fact a spelling, never in the identity.**
  Proposed: #1185's `dialog.source/names` grown, not a second fact:
  names by stored name; the order of premises and conclusions as written,
  as a permutation; each short name with the entity it resolved to; a
  span of `start-column` and `end-column` for each premise and
  conclusion; for each macro applied, the macro's entity and which
  premises and writes it gave. Keys a reader does not know are passed
  over, as #1185's reader does (`source.rs:238-252` at `0c1f330c6`).
  Measured on hand-built maps: 234, 268 and 498 bytes for (a), (c) and
  `app.do/induce`. A map that does not decode is set aside and the
  definition works (criterion 5; built in #1185).
- **S3. Names as facts.** Proposed: `dialog.rule/name`, which exists for
  an effect (`tree.rs:1665`), for every named definition, outside the
  identity. R67: "names are like references in gc". Today the name of a
  rule about syntax is inside the lowered body, and for an effect the
  name and trigger are in the identity on purpose (`canonical.rs:126-138`,
  "two effects of one body under two names are two rules"). That is at
  odds with R67 and is question 5 of part 7.
- **S4. A version in the body.** As today: `{"format": N, …}`, read
  before the rest (`body.rs:140-170`, `Stamp`).
- **S5. What a replica does with a body it cannot read.** See "A body a
  replica cannot read" under each option; the proposal is the same for
  all and is in part 6.

**Where a body lies.** Not an option of its own, and proposed only as
something to measure. Today a body is under `rule:<hash>`, so it sorts by
its hash among every rule, and "one word's sixteen rules brought about a
third of all the blocks of rules" at 4,020 rules
(`partial-replication.md:69-74` on the spike branch). His wish is that
"definitions fall in the same tree region so we'll often end up bringing
more definitions once fetching some". Two ways to get that without a
partition:

- *Keep the body under its hash and hint the region*, as 0.5 does
  ("The region is small", `session.rs:2700-2708`). True at tonk-team's
  size, 135 rules. It fetches every body at 4,000.
- *Put a copy of the body under what it is found by*:
  `(word:app/do dialog.word/rule <body>)`. Then one range read by entity
  gives every body of the word, and the neighbours are the bodies of
  `word:app/…`. The body's identity is still its hash, checked by the
  reader. It costs the body once more in each of three orders. **Not
  built, not measured.** His bar is "only if it would make a real
  difference", so the measurement comes first: the spike's test, with
  bodies read from the word's range.

### A. The lowered rules, stored as rules are today

*What it is.* The driver installs each rule the lowering gives with
`assert(&rule)`. Bodies stay format 6. S1 to S3 are added beside.

*What changes for ordinary rules, claims and concepts.* Nothing for
rules: no identity moves, and v0.5.0's rules migrate by `upgrade_rules` as
built. A claim starts to be stored as the five `dialog.attribute/*` facts
the engine has. A concept stays a rule with a name. So there are still
three shapes, and "migrate everything to it" is not done.

*Found by word, and round trips.* S1, on each lowered rule. A cold
compile of one form reads one index range a word and one entity range a
rule. The spike measured, for a form of `app/do` among the port's rules:
8 fetch requests with 428 rules stored, 15 with 4,020; a word no rule
takes, 2 (`partial-replication.md:160-165`). Under A each authored rule
is 1 to 4 entity reads (measured above) where the spike read one, and
each is under its own hash. So more than the spike's count, by a factor
between 1 and 4 on the entity reads; not measured. And the engine's own
lookup must not be used: every rule that concludes an expansion derives
`on:syntax.rule/expansion` (measured), so `derives is = on:…` finds every
rule about syntax in the database. The spike measured that case for
ordinary rules: 2,008 requests for 1,024 rules that derive one relation
(`partial-replication.md:337`).

*Checked against its entity.* Yes, as today (`stored_as`).

*A body a replica cannot read.* As today: `newer`, set aside, reported.
The index fact is still readable, so the replica can know a rule of that
word exists. But A has a second way to differ that no version number
covers: the lowering. The author's replica lowers once and stores the
result. A release with a better lowering stores other rules for the same
authored rule, under other entities, and both sets are then on the
branch and both fire. They agree only if the two lowerings mean the
same.

*Versioning.* The body's format number. The lowering has none. To carry
a stored rule to a new lowering, the authored rule is needed, and under A
it exists only in the source map. Then the map is no longer "read only on
the way to a person" (`rules/source.rs:12-13` at `0c1f330c6`).

*Bytes.* 1.3 KB, 3.8 KB, 8.6 KB for a, b, c, against 0.5 to 1.3 KB for an
ordinary rule; each held in three orders.

*The fast way.* Matching before the engine needs the authored pattern
(`lower.rs`, `Pattern`). Under A it must be read from the map, or the
lowering must be undone. Neither is built.

### B. One rule for one authored rule, in the engine's body

*What it is.* The body is the engine's descriptor, as today, in a next
format. A premise that reads a form holds the whole pattern as one value
and a write holds the whole template; the members of a set are a set in
what is hashed. The cases the lowering writes as several rules become
the planner's. `plan.md` on this branch (step 3, 2026-12-06) set this
line: the stored body is the canonical form and "the primitive forms
`deduce` and `induce` are its spelling". Format 6 is that step, built.

*What changes for ordinary rules, claims and concepts.* A rule that holds
no pattern over a form keeps its format 6 bytes and its identity, by the
rule the code already follows: "A body is written in the lowest format
that can say it" (`body.rs:32-36`). So no ordinary rule moves, unless S3
takes an effect's name out of its identity. A claim becomes a definition
of the same shape: one entity, `the:<reference>` as now, one body fact
with `{"format": N, "claim": …}`, and the index facts derived from it;
the five field facts go, which no release wrote. A concept is a rule and
a name fact; whether it also gets a body of its own is question 6.

*Found by word, and round trips.* S1, one entity a rule: the spike's
counts as measured, 8 and 15 requests. The engine's dispatch must use S1
on the store for a rule with a guard, in place of `derives` (#1410).

*Checked against its entity.* Yes: decode, canonical spelling, reference,
compare. Costs what it costs today, about 195 µs a body by this branch's
earlier measurement (`design/stored-definitions/design-source-map.md`,
"Two changes beside it").

*A body a replica cannot read.* `newer`, set aside, reported, and the
index fact says which word. The pattern language is part of the format,
so a release that reads format N reads every pattern in it. Two releases
that both read the body and plan it differently is a bug by his rule that
the engine's evaluation is the meaning, not a state the design allows.

*Versioning.* The format number covers the pattern language. A new
pattern feature is a new format, and a rule that does not use it is
written in the old one.

*Bytes.* Estimated, not measured: below 1.3 KB, about 1.9 KB, about
2.1 KB for a, b, c, in three orders.

*What it needs first.* The engine's patterns must say, in one pattern,
everything a pattern over a form says: a key that may be left out, more
than two named members of a set, the empty set, keyword pairs. Four of
those are gaps today (`design/macros/engine-gaps.md`, "Gaps left"). And
the wire keys `after` and `each` and the formula `collection/apart`,
added this week, become part of a synced format. Until then B can store
only the rules that lower one to one, which (a) does.

### C. The canonical core form, as the value a form is kept as

*What it is.* One entity a definition, `definition:<reference of the
value>` (or `rule:`, `the:` by kind), and one fact whose value is the
canonical core form as a composite. The engine's rule is built from it
when it is loaded. It is `definition:<hash>` of `wip/engine-fold`
(R67, State) and of this branch's earlier topic, with the 2026-12-23
direction added.

*What changes for ordinary rules, claims and concepts.* Everything
stored, once: every rule's body and identity (a third generation after
`migration.rs:22-27`), by `upgrade_rules` reading format 3 to 6 and
writing forms. R3 allows it: 0.6 is the one breaking release. It is the
only option in which a rule, a claim and a concept are literally one
shape, and in which a query can read inside a definition, since the
engine's patterns read a composite in place
(`design/composite-value.md`, goal 2).

*Found by word, and round trips.* S1; the spike's counts. A composite of
this size is inline in the key like a body.

*Checked against its entity.* The reference of the value is the entity,
so a mismatch is found without decoding. That the form is canonical
needs the canonicalizer run. A peer's form that is not canonical is a
second definition that means the same as the first.

*A body a replica cannot read.* As B, with one more case: the value
reads as a tree whatever the release, so "cannot read" means "a core
form this release does not know", and a version of the core language has
to be a field of the form, read first.

*Versioning.* Two numbers: the composite's layout, which the value
carries (`composite-value.md`, goal 3), and the core language.

*Bytes.* About 0.65, 1.03 and 1.2 KB for a, b, c (measured on forms not
yet canonical), against A's 1.3, 3.8 and 8.6. An ordinary rule is 320
bytes as a form against 185 as a body; a claim 254; a concept 419
against 362 (measured).

*What it costs.* (1) A canonicalizer over forms, through patterns and
templates. `canonical.rs` is 3,758 lines over the engine's premises and
would be written again or made to give a form. (2) Speed: R66 asks for
"the form cheapest to evaluate". A form is read, analysed, compiled and
planned at load, where a body is decoded and planned. And #1185 measured
that "building a composite and its reference for every rule installed
cost a rule install a third of its instructions". (3) The engine would
read what the notation defines; today `dialog-query` does not depend on
`dialog-notation`.

### D. The parts as facts

*What it is.* R40 taken all the way: a definition is a `form:` entity,
and its word, its parts and its keywords are facts about it. Finding by
word is an ordinary read by value, with no index of its own. Forms that
occur in many definitions, `(assert ?fact)`, are stored once.

*Why it is here.* It is the only option where nothing is opaque and
nothing needs an index written beside it.

*Why it is not carried further.* One more fact a rule cost `rule-install`
9 to 27 percent (`notation-requirements.md:1847-1859`); this is tens of
facts a rule. A cold read of one rule is a walk, a round trip a level
unless the nodes are clustered, against his "avoid roundtrip for each".
A body cannot be checked against its entity without fetching every node.
And his words read against it: "I don't think we should try and shape
claims into attributes or rules into something else"; of composites,
"composites are taken apart, and a field that needs an index gets an
index of its own" (`composite-value.md`, goal 4), which is C with S1.

## 5. Decision matrix

Each cell is a fact with where it comes from in this document, or "not
known". 🟢 meets the requirement, 🟡 in part or with work named, 🔴 does
not.

| requirement | A. lowered rules | B. one rule, engine body | C. canonical form value | D. parts as facts |
|---|---|---|---|---|
| Q1 data, not text | 🟡 dag-cbor in one bytes value; opaque to queries | 🟡 the same | 🟢 a composite, read in place | 🟢 facts |
| Q2 one form for rule, claim, concept | 🔴 three shapes stay | 🟡 one shape (entity, body, derived index), two vocabularies | 🟢 one | 🟢 one |
| Q3 cheapest to evaluate | 🟢 what the engine runs | 🟢 decoded into the engine's types | 🔴 read, analysed and compiled at load; a third of an install to build (#1185) | 🔴 assembled from facts |
| Q4 one identity for renamed variables and reordered premises | 🟢 measured | 🟢 same labelling | 🔴 two today (measured); a new canonicalizer | 🔴 as C |
| Q5 set members in canonical order | 🔴 two identities (measured) | 🟡 by a set in the hash; not built | 🟢 a form's reference ignores entry order | 🟢 |
| Q6 source map gives the form before expansion | 🔴 the map must hold the authored rule; it becomes needed to migrate and to match fast | 🟢 names, order, spans, references; 234 to 498 bytes | 🟢 the same | 🟢 the same |
| Q7 each spelling its own map | 🟡 a map for each lowered rule | 🟢 as #1185 | 🟢 | 🟢 |
| Q8, Q9 names are facts | 🔴 name inside the body; unnamed rule's identity follows its spelling (measured) | 🟢 with S3 | 🟢 with S3 | 🟢 it is R40 |
| Q10 found by word, cold | 🟡 S1; 1 to 4 entity reads an authored rule | 🟢 S1; 8 requests at 428 rules, 15 at 4,020 (spike) | 🟢 the same | 🟡 a read by value, then a walk; not known |
| Q10 neighbours brought along | 🔴 bodies by hash (spike: a third of rule blocks for one word) | 🔴 the same, unless a body lies under its word | 🔴 the same | not known |
| Q11 versioned | 🟡 body yes; lowering no | 🟢 one number | 🟢 two numbers | 🟡 a fact a node, or one on the root |
| Q12 migrate from v0.5.0 | 🟢 `upgrade_rules` as built | 🟢 the same; no ordinary rule moves | 🟡 every identity moves once more; path exists | 🟡 as C |
| Q13 body checked against entity | 🟢 | 🟢 | 🟢 by hashing; canonical only by running the canonicalizer | 🔴 needs every node |
| Q14 replicas converge | 🟡 two lowerings of one rule can both be stored | 🟢 one body a rule | 🟡 a peer's non-canonical form is a second definition | 🟡 as C |
| Q15 unreadable set aside | 🟢 as built | 🟢 as built | 🟡 to build for forms | 🟡 to build |
| Q17 the same under K1 and K2 | 🔴 4 rules or 2 | 🟡 only with a pattern over forms | 🟢 | 🟢 |
| Q19 cost against today's rule | 🔴 1.3 to 8.6 KB, 5 to 24 facts | 🟡 about 1.3 to 2.1 KB, plus S1 to S3: three facts | 🟡 0.65 to 1.2 KB, plus S1 to S3; install cost not known | 🔴 tens of facts |
| what must exist first | S1 on the store | the engine gaps filled; S1 | a canonicalizer over forms; forms read by the engine | all of it |

The rows that decide:

- **Q17, Q5 and Q8 rule A out as the place to stop.** What it stores
  depends on the keyword-pair guess, on the order set members were
  written in, and on whether the rule has a name. All three are
  measured.
- **Q3 and Q4 are what C pays** for Q1 and Q2: a second canonicalizer
  and a compile at load.
- **B meets the most with the least new**, and its yellow cells are all
  one thing: the engine's patterns being complete and stable.

## 6. Proposal

**Proposed, by this session; his to decide.**

B, with S1 to S3, reached through A where A is already B.

1. The definition of a rule about syntax is the one rule its author
   wrote, in the engine's body: one write holding the template, one
   premise holding the pattern, set members a set. Its identity is the
   reference of that, with the name outside.
2. Every definition has one shape: an entity that is its hash, one body
   fact with a format number, index facts dialog derives from the body
   and a reader checks against it, one map fact a spelling, and name
   facts. A rule has it now. A claim takes it. A concept is a rule and a
   name.
3. No ordinary rule's bytes or identity change. The migration from
   v0.5.0 is the one that exists.
4. A rule a replica cannot read is set aside and reported, as R2 and
   #1189 say, **and** a form of a word that such a rule takes is refused
   at the check, naming the rule. The index fact is outside the body, so
   the replica knows the word without reading the body. That keeps "data
   never breaks a working system" for every other word and keeps two
   releases from compiling one form two ways.
5. Stage B starts by storing the rules that lower one to one today,
   which is every rule with no set that may be empty, no key that may be
   left out and no keyword pairs, and refuses the others at the check
   with an error that names the gap (R1). Each gap filled in the engine
   widens what can be stored, with no change to what is already stored.

Why B and not C: his own line of 2026-12-05 and 2026-12-06 is that the
stored body is the canonical form, built for evaluation, and that
`deduce` and `induce` are how it is spelled. Format 6 is that, and the
labelling that gives one identity to two spellings already reads through
pattern values (measured). C would write that work again over forms to
gain that a query can read inside a definition, which nothing has asked
for yet.

**Its weakest point.** B stores nothing well until the engine's pattern
language is the whole pattern language, and that language is a week old.
`after`, `each` and `collection/apart` are not reviewed as features of
rules. A key that may be left out, more than two named members, the
empty set as one blank member and keyword pairs are open. Whatever of
this is stored before it settles has to be migrated when it changes, and
a pattern over the tree of a form's value moves with every change to how
a form is read (#1407, #1408). C does not have this weakness: it stores
the pattern as the author's form and lets the meaning move under a
version number. If the pattern language is expected to keep moving
through 0.6, C's cost may be the smaller one. That is a judgement about
the next months that this session cannot make.

A second weak point: a dag-cbor body in a bytes value may not be what he
means by "data". If it is not, B's body becomes a composite value of the
same descriptor, and #1185's measurement says an install pays for it.

## 7. For him to decide

In the order they block. Each can be answered in a line.

1. **Which is the definition of a rule about syntax**: the one rule as
   written, canonical (B, C), or the ordinary rules it lowers to (A)?
2. **Is a dag-cbor body in one bytes value "data"**, or must a definition
   be a value a query can read into (a composite)?
3. **Keyword pairs** (#1407): K1, K2, or a feature of the engine. Every
   stored pattern's identity waits on it under A and B.
4. **A rule of a word that this release cannot read**: set aside only
   (#1189 today), refuse the whole compile (the spike), or set the rule
   aside and refuse forms of that word (proposed)?
5. **Is a name ever part of an identity?** R67 says a name is a fact.
   An effect's name and trigger are in its identity today, and a rule
   about syntax's name is inside its lowered body. Proposed: out, for
   both.
6. **Does a concept, and does a claim, get a stored definition of its
   own**, or is a concept a rule and a name, and a claim the attribute's
   declaration in the new shape?
7. **Is the source map synced with its definition** or kept by each
   replica (the milestone's Open)? Proposed: synced, as #1185 built it.
   And what `start-column` counts from, since no text is stored.
8. **Where a body lies**: under its hash with the region hinted, as 0.5,
   or also under the word it is found by? Proposed: measure at 400 and
   4,000 rules before choosing.
9. **May stage B begin with the rules the engine says in one pattern**,
   refusing the rest at the check, or does it wait until every pattern
   can be stored?
10. **Does a compiled record name the rules about syntax it was compiled
    under** (spec 001, Open)?

## 8. What this needs

From stage A, each with its issue:

- Keyword pairs decided (#1407). Under A and B the stored body differs
  by the answer.
- `...` and the form after it as one node, with its four calls confirmed
  (#1408). A stored pattern with a rest changes identity when the node
  changes (`design-clauses.md`, "It breaks a stored pattern or template
  with a rest").
- The engine's pattern values stable on the wire: `after`, `each`
  (`dialog-query/src/pattern.rs:1092`, `:1096`) and `collection/apart`
  (`formula/collection.rs:68-69`, `Apart`) reviewed as features of rules (handover,
  "For the maintainer to decide").
- The gaps left, filled as features of rules: a key that may be left out
  (6), a gathered set as parts in order (7), what named members leave
  (3), a map key that is a variable (9), a quote inside a pattern (10)
  (`engine-gaps.md`, "Gaps left"; #1407).
- A bound on what a match may cost in the engine, so that more than two
  named members can be lowered (`engine-gaps.md`, "Members of one set").
- **New, no issue yet**: set members in a pattern in canonical order.
  Measured here: two orders, two identities. #1189 requires one.
- **New, no issue yet**: the rule's name out of what it concludes
  (`{:rule "name" :is …}`, `lower/whole.rs:24-27`). A conflict would name
  each rule by its entity, shown as `<name>#<hash segment>` (R67).
- The relations a form is kept under named once and for all, and under
  `dialog.` (`syntax.form/operator`, `syntax.form/value`; spec 001,
  "Open: whether the short spelling `:syntax/expansion*` stands for the
  full name"). They are in every stored body and index fact.
- What two rules that conclude different values of one form give
  (#1235).
- The engine's wrong answer on a derived relation read by a merge
  (#1421), since every branch this stands on carries it.

From the source-maps work (milestone "0.6 · Source maps"):

- #1185, merged on `feat/notation-integration`: the fact
  `dialog.source/names`, its decode that passes over unknown keys, and
  its set-aside of a bad map. S2 grows it. It is not on this branch.
- The map holding more than names: the order of premises, spans, each
  reference with its entity, each macro applied (milestone criteria 1,
  2, 4 and 7; #1214's closing comment lists them as not done).
- #1198: a rule's plan-cache key must not depend on its written names,
  or two spellings of one stored rule cost twice.
- #1055: a stored rule that concludes a fold's helper relation. A rule
  about syntax with `distinct` stores two such helper rules (measured,
  `app.do/induce`), so a peer can forge one for a macro as for any rule.

From elsewhere:

- #1410: finding rules by the constant of a guard on the store, and the
  read of the whole `dialog.rule/derives` index on a first derived read.
- #1167: the analyzer's definitions rebuilt from the branch on open, pull
  and merge.
- #1189, whose requirements this document is the first step of.

## What was not found or not verified

- **B's and C's bytes for the three rules are estimates.** Neither is
  built. A's are measured.
- **Round trips are the spike's**, read from its document and not run
  again here. No count was taken for A's extra entity reads or for a
  body lying under its word.
- **The three copies of a body in the tree** are read from the key code,
  not measured.
- **`feat/source-maps` holds no implementation.** What #1185 built was
  read through the GitHub API at `0c1f330c6`; it is on no branch fetched
  here.
- **`wip/engine-fold`'s `definition.rs`** was not read; what it holds is
  from R67 and the milestone's text.
- **Whether the notation writes `dialog.attribute/*` for a claim on
  `feat/notation-integration`.** On this branch it does not (measured).
- **A canonical order for members alike but for their variables**
  (`#{(item ?a) (item ?b)}`): the two spellings tried gave two
  identities under A (measured, `set-alike`); whether the tie-breaking
  search settles it once members are a set is not known.
- The perf and soak gates were not run. Nothing here changes a path they
  measure: the code added is a test and one hidden accessor
  (`Rules::compiled`, `syntax_rules/engine.rs`).

## Calls taken, to confirm

1. This branch existed with the earlier topic's 70 commits and no code
   of the engine-alone work. `feat/syntax-rules-engine-alone` was merged
   into it, so the measurements run here. The alternative: a branch from
   the feature branch with this document alone, leaving the earlier
   topic where it was.
2. Rule (b) is the port's `app/assert-each` with its keyword pairs taken
   out, so that (b) and (c) differ in the pairs alone. The alternative:
   `app.do/induce` as (b), which is measured too and shown as (b').
3. "Bytes" counts entity, attribute and value once. The alternative: the
   three keys a fact is written as, which this session did not measure.
4. D is argued in a paragraph and not carried through each rule's facts.
   The alternative: build a writer of nodes as facts to count them.
5. The index fact is named `dialog.rule/takes`, the spike's word under
   the rule family. The alternative: `dialog.rule/guards` with the
   relation and the constant, for guards that are not words.
