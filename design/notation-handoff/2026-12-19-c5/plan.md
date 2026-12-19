# C5: the attribute is identifier, type and cardinality; claims stored on the branch

Track: change C5 of the target notation (`design/updates/target-notation.md`
on `design/target-notation`, Part 3 C5, Part 4 OQ5 and OQ9), requirements
R53 and R54 (`design/notation-requirements.md`). The maintainer chose the
clean v0.6 break: "I want 0.6 to do what's best not compromise and require
another breaking change". Written 2026-12-19 against `origin/feat/m1.2` at
`15bc43c88`. Branch `wip/m1.2-c5` off `feat/m1.2`; pull requests into
`feat/m1.2`. Engine and storage first; the notation half after #1097 (the
legacy deletion), which touches only `dialog-notation`.

## What is already true (read from the code)

- **The value's type is in every stored key.** A key's value slot is one
  type byte and the value (`dialog-corpus/src/key/varkey.rs` ~341), after
  entity and attribute in EAV and AEV, first in VAE. Numbers are the
  exception: a tree whose manifest sets `NUMBER_BAND` keys every number
  in one band, and `natural`, `integer` and `float` are views of it
  (`model/value.rs` ~1521, `model/selector.rs` ~52).
- **The type is in an attribute's identity.** `AttributeDescriptor::reference`
  (`dialog-query/src/attribute/descriptor.rs` ~837) hashes `the`,
  cardinality, `as` and `among`. Its docs already say "two attributes over
  one relation under different types or cardinalities are two attributes".
  A rule's identity holds its concepts' references, so the type is in
  every rule's identity already.
- **A typed read filters what does not fit** (`concept/query.rs`, `read_as`).
- **The notation refuses an ambiguous read and lists the choices,** over
  claims held in memory: `Relations::fitting` gives `Several` (several
  fit) or `Unfitting` (none fits, several declared)
  (`dialog-notation/src/phase/claim.rs` ~1271).

## What is not

1. **Claims are not stored.** The analyzer holds them in memory
   (`analyze.rs` ~9: "They are to be read from a replica"). A document
   that declares nothing cannot resolve an attribute (R54).
2. **Rules are found by relation alone.** `dialog.rule/derives` is
   `on:<domain>/<name>` (`dialog-repository/src/rules.rs` ~20), so two
   rules concluding one identifier under two types are read as one
   attribute and mixed in an election. `QuarantineReason::Unlike`
   (`dialog-query/src/session/dependencies.rs` ~220-310) sets the later
   aside to stop that, and `RuleError::Unlike`
   (`dialog-repository/src/rules/error.rs`) reports it.
3. **A cardinality-one write supersedes across types.** The cell is
   (entity, attribute): `dialog-corpus/src/tree.rs` ~1973 scans every
   value of the attribute. An integer written to `x/v` supersedes its
   text. Under R54 they are two attributes, and one must not supersede
   the other.

## Decisions taken, to confirm

Taken by this session on 2026-12-19 under the coordinator's standing
rule (take the recommendation, mark it "to confirm", continue). Each
names what it rules out.

- **D1. No change to key bytes.** The type is already in the key. The
  attribute is a stored declaration (D2), the rule lookup is by type
  (D3), and the cell is per type (D4). Ruled out: putting the type in the
  attribute component of every key, a re-key of every fact and a new
  sync format for nothing the key does not already hold.
- **D2. Claims are stored as machinery facts** on the attribute's entity
  `the:<AttributeDescriptor::reference>`, under `dialog.attribute/*`:
  identifier, type, cardinality, description. Written by the engine
  (`WriteScope::Machinery`, R39 keeps applications out) when a rule is
  installed, for each attribute its body names, and by an explicit
  `declare` a document's claims go through. Read by identifier, all
  types at once, for resolution (R54) and dormancy (C4). Synced like any
  fact. A peer's claim that does not decode is set aside and reported
  (R2), never trusted.
- **D3. Rules are found by identifier and type.** The `derives` lookup
  keeps only the rules whose head types the read's type admits. Two rules
  under two types answer two attributes. `QuarantineReason::Unlike` and
  `RuleError::Unlike` are removed, and `unlike_tests.rs` becomes peer
  tests that both rules answer, each under its own type.
- **D4. A cardinality-one cell is (entity, identifier, type).** A write
  supersedes only values of its own type. Numbers keyed in one band are
  one type for this (`number`): an integer written over a float of the
  same identifier supersedes it, as a number read already sees both.
  Ruled out: two number attributes under one identifier. The check
  refuses declaring two number types under one identifier with a
  specific error, so what is accepted runs (R1).
- **D5. Cardinality is part of the attribute, and one identifier and
  type has one cardinality.** Two cardinalities under one identifier and
  type stay refused (`Error::Uncardinal`), because the store cannot tell
  their facts apart. Ruled out: two attributes that differ only in
  cardinality.
- **D6. Rule identities do not move.** The inputs of the `ATTRIBUTE`
  hash stay as they are, so no third identity generation.

Recorded as accepted in the decisions index on 2026-12-19 (`27ac8b382`)
by the coordinator, the maintainer being away and having asked not to
block; still his to confirm. Two related calls from the same message:
a claim's attribute identifier stays required in v0.6 (Q27), and a
premise reads a child view directly, `(?p :todo/list ?list)`, once the
check knows the relation is a view: that is C5-5's to add, keeping the
`{:html ?list}` form working.

**D2 amended 2026-12-19, to confirm.** Declarations are written only by
`Transaction::declare` (a document's claims go through it, C5-5) and by
the one-off upgrade (C5-4), not at every rule install. Writing them at
install grew the Perf gate's rule-install scenario by 67% of its bytes
(44,139,606 to 73,706,206) and rule-dispatch by 0.22%, and it left
rules installed into a durable layer or arriving from a peer
undeclared, and declarations standing after their rule was retracted.

## Pull requests, in order

| # | What | Criteria | Files | Size |
|---|---|---|---|---|
| C5-1 | Stored claims: write `dialog.attribute/*` on rule install and through `declare`; read them by identifier; a peer's malformed claim set aside and reported. The API C4 needs. | R54 (resolution from the database), R2 | `dialog-repository/src/repository/branch/` (new `attributes.rs`, install path), `dialog-corpus/src/tree.rs` (`DECLARED` if needed), tests on volatile and filesystem | M |
| C5-2 | Rule lookup by type; `Unlike` removed; peer tests | R54 (two types, two attributes) | `dialog-query/src/session/dependencies.rs`, `dialog-repository/src/rules.rs`, `rules/error.rs`, `unlike_tests.rs` | M |
| C5-3 | Cardinality-one cell per type (numbers one band); the check refuses two number types under one identifier | R54, R1 | `dialog-corpus/src/tree.rs` (~1973), `dialog-query` write path, notation check | M, high risk |
| C5-4 | `Branch::upgrade_rules` writes the claims of installed rules; CHANGELOG `Compatibility and migration` | R2, versioning | `branch/upgrade.rs`, `CHANGELOG.md` | S |
| C5-5 | After #1097: the analyzer seeds `Relations` from stored claims; resolution and ambiguity from the database; the compiled form inlines the choice; a premise reads a child view directly, `(?p :todo/list ?list)`, with `{:html ?list}` still working | R54 | `dialog-notation/src/phase/claim.rs`, `analyze.rs`, `store/repository.rs` | M |

C5-1 and C5-2 are independent. C5-3 changes what a write means, so it is
its own PR with its own review. Each PR is breaking where it changes what
a replica stores or answers, marked `!`, with a compatibility bullet.

## Compatibility, to write into the CHANGELOG

- An older replica holds facts keyed as before, no claims, and rules
  under the identity generation it has. Nothing is re-keyed.
- On upgrade, `Branch::upgrade_rules` writes the claims of the rules it
  holds (C5-4). Facts are untouched.
- An older release reading what this one writes: it ignores
  `dialog.attribute/*` facts (reserved, machinery), finds rules by
  relation as before (so two typed rules mix there, as they always did),
  and supersedes across types on its own writes. A fact it writes that
  supersedes across types arrives here as written, and is kept.
- Embedders: run `Branch::upgrade_rules` once.

## Open risks

- A peer's claims can make a read ambiguous that was not. Compiled rules
  are unaffected (the choice is inlined); a document checked again is
  refused with the choices listed, which is R54's behaviour.
- C5-3 changes election, the most widely felt semantics. It needs the
  Perf and Replication gates and a peer test of both orders of arrival.
- The notation's `Error::Unlike` for two concepts of one name with
  different members is not a type clash and stays.
