# Direction: entity representation

Drafted 2026-12-01 ahead of the maintainer's first sitting, from the
evidence alone. **Nothing here is decided.** The markers are the
drafter's reading of the evidence, to be argued with; a `?` is an open
question.

**Decision:** what an entity is stored, compared and printed as, from the
release after 0.6.

**For the problem** (draft, see the [top story](../entity-representation.md#problem)):
an embedder cannot count on one name for one thing, and neither it nor the
engine can tell what an entity names except by a prefix nobody enforces,
because one representation, a normalized URI string, carries identity,
kind and storage form at once; and every entity costs its length in every
key that holds it.

**Fixed for 0.6, not reopened:** `Entity` gains a `Keyword` variant,
stored without rewriting facts; `Symbol` is loosened to allow unqualified
names. Every column below has to absorb that variant.

## Approaches

- **A. Status quo**: a URI string normalized by `url::Url`, kind in the
  scheme by convention, full string in every key.
- **B. URIs, dialog's own canonical form**: keep strings, drop the WHATWG
  rewriting (validate, never rewrite), name the kind schemes dialog
  reserves and refuse them from users.
- **C. A closed sum**: `PublicKey([u8; 32]) | Hash([u8; 32]) |
  Keyword(bounded text)`, with a tag byte in the key; an external
  identifier is a `Hash` of its text (or a fourth variant, `?`).
- **D. Multihash, identity for keywords**: a multicodec code then a
  multihash: ed25519-pub for keys, blake3 for hashes, the identity
  "hash" carrying a keyword's bytes inline.
- **E. A custom CID**: a version, a codec that says the kind, a
  multihash; dialog's own codec table.
- **F. IPLD as the data model**: an entity is a CID, a link to a block.

## Matrix

| criterion \ approach | A. Status quo | B. Own canonical URIs | C. Closed sum | D. Multihash | E. Custom CID | F. IPLD |
|---|---|---|---|---|---|---|
| **fixed size in a key** | 🟡 no: 5 bytes to unbounded, the full string escaped ([census](evidence/census.md)) | 🟡 no, as A | 🟢 a key or a hash is 1 + 32 bytes; a keyword is bounded (bound `?`) but not fixed | a key or a hash is a 2-byte code + 32 (34); a keyword is code + length + bytes, bounded | as D plus a version byte | as E; a CID's size depends on its hash |
| **a key that signs is told from a hash** | 🔴 not reliably: random ids and hashes are spelled `did:key` ([census](evidence/census.md); 0 of 1,000 random ids decode as keys) | the scheme says it, if dialog stops spelling hashes as `did:key`; a user can still write `node:…` unless B refuses reserved schemes | 🟢 by the variant, enforced by the type | by the multicodec code; enforced only if dialog refuses codes it does not know | by the codec | 🟡 a CID means a link to a block; a public key is not a block, so a key is a CID whose block nobody holds `?` |
| **a keyword: inline, bounded, sortable, printable** | as text under a scheme, sortable by its bytes | as A | 🟢 inline, sorted by its text within its variant | inline under the identity code, sorted after the 2-byte code | as D | 🔴 the IPLD data model has no symbol or keyword; a keyword would be a string, losing its kind |
| **external identifiers** (`did:web`, `https:`, `urn:uuid`) | stored as written after normalization; two spellings, two entities ([normalization](evidence/normalization.md)) | 🟢 stored as written, validated, never rewritten; two spellings still two entities | a `Hash` of a canonical text loses the text unless stored beside it `?`; or a fourth variant, which is A for that variant | the identity code inline (unbounded), or a hash with the text kept elsewhere `?` | as D | a CID of the text's block; the text must be stored as a block |
| **what a writer reads back** | 🟡 sometimes not what it wrote (`file:foo` → `file:///foo`, `user:é` → `user:%C3%A9`) | 🟢 what it wrote, or a refusal | what it wrote for keys, hashes and keywords; an external identifier `?` | as C | as C | as C |
| **decode and compare** | check 174–3,378 instructions, decode 562–4,387 per entity ([cost](evidence/cost.md)); compare by bytes over the full string | 🟢 the check becomes a validation without the WHATWG parse; still variable length | 🟢 a tag and 32 bytes copied; compare 33 bytes | a varint and 32 bytes | as D | a CID parse |
| **order in the index** | by URI text: entities sharing a scheme cluster; random ids scatter within it | as A | by variant, then bytes: keys and hashes scatter uniformly, keywords sort by name | by code, then bytes | by version, codec, then bytes | as E |
| **a printable form** | the URI itself | 🟢 the URI itself | needs a text syntax per variant (`?`: did:key for a key, a prefix for a hash, `:name` for a keyword) | the multibase of the bytes | the multibase CID | the CID string |
| **fit with what dialog talks to** (UCAN and DIDs for keys, peers for hashes) | DIDs are URIs: a key's `did:key` is native | as A | a key prints as a `did:key` for UCAN; the rest is dialog's own | 🟢 multicodec is what `did:key` encodes; a key is a `did:key` without the prefix | its own codec table, shared with nobody | 🟢 IPLD tooling reads it, but 🔴 its data model has no symbol, keyword or set (the composite value, `design/composite-value.md`, has them) |
| **upgrade** | nothing | every stored entity re-validated; those the old rules rewrote stay as rewritten `?` | every key and node changes: a migration in the shape of the number band's (#593) `?` | as C | as C | as C, and the value model changes too |
| **cost to build** | none | the URI module and its tests | a new type through every crate that holds an `Entity` (`?` sites), a key encoding, a manifest field, a migration | as C, and a multicodec table | as D and a codec table | as C, and the data model moves under the composite value |

## Questions each column must answer

The maintainer and the coordinating session asked these of every
approach; where the matrix has a `?`, the answer is not known yet.

1. Fixed size or not.
2. A keyword inline (bounded, sortable, printable) or hashed.
3. Whether a public key stays distinguishable from a hash where behaviour
   differs (the maintainer's opinion: yes, a key signs).
4. What `did:web`, an `https` URL and `urn:uuid` become.
5. The upgrade: every index key, so every node hash and every revision
   after it, changes. How a peer detects that the other speaks another
   encoding, and who re-encodes. The number band is the precedent: a
   critical manifest field (`value_encoding`) that an older release
   refuses by name, a deterministic rewrite (`Branch::migrate`), and a
   pull that rewrites an old head before merging, so the newer side
   carries the upgrade and the older side refuses rather than misreads.
   Whether that covers entities depends on whether anything besides index
   keys holds an entity's encoded bytes under a signature or a hash
   (revisions sign their payload; definition identities hash their
   parts): open, in the [claims](claims.md).

## Decisions

Left blank for the maintainer.

- Approach:
- Scope (which kinds, whether external identifiers are in):
- What is measured before deciding:
