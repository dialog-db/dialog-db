# A claim's stored form

2026-12-24. A design, nothing built. It applies `form-value-design.md` (the
value a form is) to a claim, for #1484 and R54. **Measured** names a test in
`rust/dialog-notation/tests/form_value.rs`; **reasoned** is run by nothing;
**proposal** and **to confirm** are this document's, not the maintainer's.

His words: "I don't think we should try and shape claims into attributes or
rules into something else, what we should do is define a good canonical form
that makes most sense for us and migrate everything to it" (2026-12-23). R54:
"The type is part of the attribute: two types under one identifier are two
attributes, not a conflict", "Document may not have own declaration so
resolution from db and surfacing choice if there are multiple is required", and
"compiled version inlines unambiguously so other forms added have no impact".
Of a name (#1481): "Outside identity"; "mostly there to find them in order to
print or retract or replace".

## What exists

A claim is written `(claim (:chat/say {:text text :at natural}) :xyz.chat/say)`:
a short name with a type, then the relation in full. The notation stores nothing
of it, so a second replica without the source text is refused every name,
`Undeclared` (#1484). The engine's attribute declaration cannot hold one: two
record claims of other members are one declaration (the stored form's design,
part 2.7, measured there). That design proposes `claim:<hash>` over bytes in a
format of its own, with the short name a `dialog.meta/name` fact; its reviewer
found that a name fact then decides which claim a form is checked against.

## The canonical form

Proposal. A claim's canonical form is the claim with its short name taken out:
the relation in full, starred where it holds many, and its type.

```
(claim (:xyz.chat/say {:text text :at natural}))
  {() [claim {() [:xyz.chat/say {"at" natural "text" text}]}]}     89 bytes
```

It is the claim form's own value: the relation is the entity a keyword is, a
type's word a symbol, a record a map. It has no variables, so nothing is
renamed, and a map keeps its own order, so nothing is sorted by hand. Measured,
`a_claim_as_a_canonical_form`:

| claim | written | value | the other design's content |
|---|---|---|---|
| `(:xyz.chat/say {:text text :at natural})` | 48 | 89 | 112 |
| `(:xyz.chat/say {:text natural})` | 39 | 75 | 91 |
| `(:xyz.badge/tag* keyword)` | 33 | 66 | 68 |
| `(:xyz.thing/size integer)` | 33 | 66 | |

A record's members in another order are one claim; another type under one
relation is another claim, which is R54; many for one, `:xyz.badge/tag*` for
`:xyz.badge/tag`, is another claim (all asserted).

**It is what a rule already inlines.** In the canonical core form of a rule
(`form-value-design.md`, part 7) a relation with its type is written
`(?0 (:xyz.thing/size int) _)`. That head is the form a claim holds (asserted,
with the notation's word `integer`): a stored rule holds the claim it was
checked against, which is R54's "compiled version inlines unambiguously". The
engine's body holds the same today for a scalar type (shown there); for a
record's type it was not read.

## What identifies it

Proposal: `claim:` with the reference of the canonical value, the hash every
value has. Two replicas that write one claim write one entity; no encoding of
its own and no format number stand between the form and the entity. A value
that is not a claim's form (a peer's, an older release's) is set aside and
reported, as a rule that does not decode is.

## Where the short name lives

Proposal, as the stored form's design has it: a fact beside the claim,
`(claim:… dialog.meta/name :chat/say)`, many to many. Today's spelling,
`(claim (:chat/say T) :xyz.chat/say)`, is read as the claim
`(claim (:xyz.chat/say T))` and that fact. The reviewer's finding, weighed
(reasoned, not run):

- A name fact acts only where source text is compiled: it says which claims a
  short name may mean on this replica. A stored rule holds its claim inline, so
  no name fact changes what a stored rule means.
- One claim under a name: the form is checked against it. Several: R54 refuses
  the form and lists them. None: `Undeclared`, as today.
- A writer who can assert a name fact can as well assert a claim. With the
  short name inside the content he adds a second claim of that name and gets
  the same refusal, so keeping it inside buys nothing against him. It would buy
  an index fact that can be checked against the content, and it would cost a
  rename: "if I say renamed concept / claim projected source should be
  reflecting new name" (R66) asks for a name that moves.
- What stays true: a retracted name fact leaves new text `Undeclared`, and a
  peer's name fact on another claim makes new text ambiguous until an author
  chooses. Both show at the check, where the author can act. This is wrong if
  a space has writers who may assert names and not claims.

## The smallest part 0.6 can build

1. **Store on evaluation.** For each claim of a document, two facts: its value,
   `(claim:<h> dialog.claim/form <value>)`, a fact's value as it is and not
   bytes in an envelope; and its name.
2. **Resolve from the database.** A short name a document does not claim is
   looked up by its name fact: one claim is used, several are refused with the
   list, none is `Undeclared`. A document's own claim comes first (proposal).
3. **Set aside what cannot be used**: a `dialog.claim/form` value that is not a
   claim's form, or a name fact on an entity that holds none, is reported and
   the rest resolves as before.
4. **Count the round trips** of a check on a cold replica; the names of one
   source text are asked together (#1484).

What 0.6 fixes for good is the canonical value, since it is a claim's bytes and
so its entity: which of `( )` and `[ ]` is the plain list (choice 1 of the main
document), and that a field's name is text. A claim's entity is new in 0.6, so
nothing stored moves.

## To confirm

- A claim is identified without its short name. His "I expected name +
  signature to be unique not just name" (2026-12-06) is read with "name" as the
  relation in full, as R54 has it.
- The canonical form keeps the word `claim` around the head. Without it a claim
  is `(:xyz.chat/say T)` alone, and the relation a rule inlines is then the
  claim's whole value and could be named by its entity instead.
- A type is spelled with the notation's words (`integer`); the engine's body
  says `int`.

## Not verified

- Nothing is stored, synced or resolved here: the test values claim forms and
  compares entities in one process. No peer's claim was written.
- How a record's type stands in a rule's body, and whether every type a claim
  can write has a value (`(list text)` is refused by the check today, per the
  stored form's design).
- The lookup by name fact and its round trips on a cold replica.
- The reader takes `(claim (:xyz.chat/say T))` as a form; the check was not
  asked whether it accepts a claim of one part.
