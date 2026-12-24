# A claim's stored form

2026-12-24, revised after its review (`reviews/form-value-review.md` on
`review/form-value`). A design, nothing built, for #1484 and R54. **Measured**
names a test in `rust/dialog-notation/tests/form_value.rs`; **verified by the
review**, one in its test file; **proposal** is mine, not the maintainer's.

His words: "define a good canonical form that makes most sense for us and
migrate everything to it" (2026-12-23). R54: "two types under one identifier
are two attributes, not a conflict"; "Document may not have own declaration so
resolution from db and surfacing choice if there are multiple is required";
"compiled version inlines unambiguously". Of a name: "Outside identity".

## What exists

A claim is written `(claim (:chat/say {:text text :at natural}) :xyz.chat/say)`:
a short name with a type, then the relation in full. The check reads it into
the relation, one or many, and a type, and writes a type back (`Claim::read`,
`Type::read`, `Type::form` in `phase/claim.rs`, read). Nothing of it is stored,
so a replica without the source text is refused every name (#1484).

## The stored value: plain data

Proposal, changed by the review: a map of data. The claim above is
`{"many" false "the" xyz.chat/say "type" {"record" {"at" "natural" "text" "text"}}}`:

| a type | as data |
|---|---|
| a word, `any`, `keyword` | its text, `"integer"` |
| an enum, `[:todo :done]` | the set of its cases, `#{:done :todo}` |
| a record, `{:b (option integer)}` | `{"record" {"b" {"option" "integer"}}}` |
| a keyed collection, `{text entity}` | `{"key" "text" "value" "entity"}` |

Measured, `a_claim_as_plain_data`, made by `Claim::read`: 96 bytes for the
claim above, 58 for `(:badge/tag* keyword)`, 59 for `(:thing/size integer)`.
One claim: a record's members in any order, an enum's cases in any order, any
short name. Two: another type; a collection against a record of a member named
`text`; one against many (all asserted).

- **Why not the claim form's own value**, proposed before (89, 66 and 66
  bytes): it tied a claim's entity to which of `( )` and `[ ]` is the plain
  list and to a field's name being text, both open in `form-value-design.md`.
  A map of data holds no form (asserted: no list, neither mark), so its entity
  waits on neither and 0.6 can build it now. I found no case where the form's
  own value earns that tie. It costs "a claim is its own form": a rule that
  takes a claim apart reads a map by its keys.
- An enum's cases are a set: the check asks only whether a value is one
  (`Type::misfit`, read). To confirm that their order means nothing.

**What a stored rule holds of a claim.** The earlier version said it holds the
claim it was checked against. That is false, and withdrawn. Verified by the
review (`what_a_stored_rule_does_not_hold_of_the_claim_it_was_checked_against`):
it holds the relation in full, one or many, and a scalar's type where a
variable or a blank stands; of a record it writes, of an enum, and of the
members a premise does not read, nothing. So R54's "compiled version inlines
unambiguously" is true of a scalar at a variable only: two record claims of
one relation are one attribute to a stored rule that writes one. To say which
claim it was checked against a rule would hold the claim's entity, in its
identity: 0.6 or a break. Not proposed: nothing that runs would read it.

## What identifies it, and where the short name lives

Proposal: `claim:` with the reference of the map, the hash every value has, no
encoding of its own. `Claim::refers`, which today shows an author `claim:`
with the reference of the declaring form, short name inside, then says this
entity. The short name is a fact beside it, `(claim:… dialog.meta/name
:chat/say)`, many to many. What that rests on, the sentence above withdrawn
(reasoned; the review agrees with the conclusion):

- A stored rule holds no short name, only the relation in full, and no running
  rule looks a claim up: a name fact is read only where text is compiled.
- A writer who can assert a name fact can as well assert a claim. Inside the
  content, a rename is a new claim, and R66 asks for renames: "if I say renamed
  concept / claim projected source should be reflecting new name". Wrong if a
  space has writers who may assert names, not claims.

## What a peer's facts do to a document

A document with no claim of its own takes a name's meaning from the database,
which peers write. R54 asks for that, and for the choice to be surfaced.

- **A name fact.** One from a peer that ties a short name to a second claim
  stops every document that uses the name without claiming it from compiling,
  on every replica it reaches; one retracted, if honoured, lets new text
  compile against the claim that is left, unrefused (the review's, reasoned).
  What limits both: a document's own claim comes first, a remedy written into
  each document. Proposal: the check also says which claim a name taken from
  the database was. A replica's own choice as a fact: not designed.
- **One and many.** A document claiming `:xyz.badge/tag*` and `:xyz.badge/tag`
  is refused today (`Uncardinal`); R54 makes two types two attributes, not two
  cardinalities (verified by the review). Two replicas can each store one, and
  after a sync both are held: two entities, one relation, one type. Proposal:
  neither is set aside and none wins; for a document that claims neither, the
  name is refused with both listed, on every replica alike. A winner by hash
  is computed alike too, and changes without a word what half the replicas'
  new text means. Facts and rules written each way: not looked at.

## The smallest part 0.6 can build

1. **Store on evaluation**: each claim's map as a fact's value,
   `(claim:<h> dialog.claim/value <map>)`, and its name fact.
2. **Resolve from the database**, a document's own claim first. A short name
   it does not claim is looked up by its name fact. One claim: used, and said
   to be the database's. Several, or one relation claimed one and many:
   refused with the list. None: `Undeclared`.
3. **Set aside what cannot be used**, reported, the rest resolving: a value
   that reads as no claim; a claim whose entity is not the hash of its value;
   a name fact on an entity that holds no claim.
4. **Count the round trips** of a cold check. No step waits on a choice of the
   main document.

## To confirm, and not verified

- A claim is identified without its short name: his "I expected name +
  signature to be unique not just name" (2026-12-06) is read with "name" as the
  relation in full, as R54 has it. One or many is in its identity.
- The refusal is what "surfacing choice" asks, though a peer's fact causes it.
- A type's word is the notation's, `integer`, where the engine's says `int`.
- Not verified: nothing is stored, synced or resolved, no peer's claim written,
  no lookup measured; a concept's claim, a command's and a layer not looked at.
