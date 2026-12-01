# Entities are URIs, which costs size, normalization, kind and parsing

**Phase: Delimiting.** Target: the release after 0.6. The problem
statement below is a draft for the maintainer to confirm; a strategy
matrix is drafted ahead of it in [direction](entity-representation/direction.md),
with every decision blank. Working material:
[journal](entity-representation/journal.md),
[claims](entity-representation/claims.md),
[glossary](entity-representation/glossary.md),
[use cases](entity-representation/use-cases.md),
[evidence](entity-representation/evidence/).

**Fixed for 0.6 and not reopened here:** `Entity` gains a `Keyword`
variant stored without rewriting facts; `Symbol` is loosened to allow
unqualified names.

## Description

The maintainer's four complaints, each measured on main `65ea77b55`:

1. **Entities are variable size because a URI is.** An entity is its full
   URI, escaped, in every index key (`rust/dialog-corpus/src/key/varkey.rs`).
   In practice 5 to 56 bytes; the type bounds nothing. The perf and soak
   datasets use 5–14-byte entities; `Entity::new()` mints 55–56
   ([census](entity-representation/evidence/census.md)).
2. **URIs need normalization.** Parsing goes through `url::Url`, which
   rewrites `http`, `https`, `ws`, `wss`, `ftp` and `file` URIs, percent-
   encodes non-ASCII and refuses whitespace, and leaves `did:` and `urn:`
   as written: `file:foo` is stored as `file:///foo`, `user:é` as
   `user:%C3%A9`, and `did:web:Example.COM` and `did:web:example.com` are
   two entities ([normalization](entity-representation/evidence/normalization.md)).
3. **Kind is put in the scheme.** Eleven schemes carry a kind by convention
   (`revision`, `node`, `asset`, `concept`, `rule`, `the`, ...). Random
   entities and hashes of replicas and branches are spelled as
   `did:key:z6Mk…`: none of 1,000 random ones decode as an ed25519 key,
   and `schema.rs` documents the hash case. One revision has two entities,
   `revision:` and `blake3:` ([census](entity-representation/evidence/census.md)).
4. **Parsing costs.** Checking an entity read back from a key is about 1%
   of a read scan; rendering hashes as base58 entity strings about 3.6%
   of a commit-heavy scenario; per entity 174 to 3,378 instructions to
   check and up to 7,593 to parse an `https` one
   ([cost](entity-representation/evidence/cost.md)).

## Problem

*Draft, for the maintainer.* An embedder cannot count on one name for
one thing: an entity is rewritten by URL rules made for browsers, so what
is written is not always what is read back, and two spellings of one
external identifier are two entities. Neither the embedder nor the engine
can tell what an entity names (a key that signs, a hash, a name) except by
a string prefix that nothing enforces and that dialog itself uses
inconsistently. And every entity costs its length in every key that holds
it and a check each time it is read. The cause is that one representation,
a normalized URI string, carries an entity's identity, its kind and its
storage form at once.

Open before this is final: whether these are one problem or several (the
size and parse costs may matter on their own, without the other two); and
whether size, not parse, is where entities cost most, which the evidence
so far does not settle ([claims](entity-representation/claims.md)).

## Approach

Not decided. Six approaches are laid out against the criteria the
maintainer named (fixed size; a keyword inline; a key told from a hash;
external identifiers; the upgrade) in
[direction](entity-representation/direction.md).
