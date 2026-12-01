# Glossary: entity representation

- **Entity**: the subject of a fact, and a value a fact may hold
  (`Value::Entity`). Today an `Entity` is a `Uri` (its normalized string)
  shared behind an `Arc` with that URI's 64-byte key form
  (`rust/dialog-capability/src/identity/entity.rs`).
- **URI**: the string form of an entity today: a scheme, a colon and the
  rest, accepted and normalized by `url::Url` (the WHATWG URL parser).
- **Scheme**: the part of a URI before the first colon (`did`, `asset`,
  `node`, `revision`, `concept`, `id`, ...). In this topic "kind in the
  scheme" means a scheme used to say what sort of thing the entity names.
- **Kind**: what sort of thing an entity names, as far as dialog behaves
  differently for it: a key that signs, a content address (a node, an
  asset, a revision, a definition), a name chosen by a person (`id:…`),
  an external identifier (`did:web`, `https:`, `urn:uuid`). Not the same
  as a dialog type (`text:`, `natural:`), which is a value's type.
- **Normalization**: the rewriting `url::Url` applies on parse (scheme
  lowercased; for the special schemes `http`, `https`, `ws`, `wss`,
  `ftp`, `file`, host lowercased, default port dropped, dot segments
  removed, an empty path made `/`; non-ASCII percent-encoded) and what it
  refuses (whitespace, a relative reference, a special scheme with no
  host). Measured in [evidence](evidence/normalization.md).
- **Canonical rendering**: the string `url::Url` renders for a parsed
  URI. dialog stores only canonical renderings, and reading one back
  checks it is canonical (`Uri::check_stored`).
- **Index key**: the bytes the search tree sorts facts by
  (`rust/dialog-corpus/src/key/varkey.rs`): a tag byte, then entity,
  attribute, value type and value, each order-preserving and
  self-delimiting. The entity is the full URI, `0x00`-escaped and
  terminated: variable length.
- **Key form** (of an entity): the 64 bytes `Uri::key_bytes` computes, the
  first 32 bytes of the URI then the BLAKE3 hash of the rest (or zeroes).
  Used only by the history key (`dialog-corpus/src/history/key.rs`), but
  computed for every `Entity` built.
- **Keyword**: a name used as a value or an entity (`:done`, `user/alice`):
  bounded, printable, sortable by its text. For 0.6, `Entity` gains a
  `Keyword` variant stored without rewriting facts (fixed, not reopened
  here).
- **Flag day**: a change every replica must make at once, because replicas
  on either side of it cannot exchange data.
