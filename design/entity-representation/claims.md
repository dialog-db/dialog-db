# Claims: entity representation

Every claim the topic rests on, as a fact (with evidence a reader can
follow), a hypothesis (with what would confirm or refute it) or an
opinion (with its owner). Main `65ea77b55` unless said.

| claim | kind | backing | status |
|---|---|---|---|
| An entity in an index key is its full URI, `0x00`-escaped and terminated: variable length | fact | `rust/dialog-corpus/src/key/varkey.rs` module docs ("Lossless (no 32-byte truncation-plus-hash) and variable-length") | holds |
| Only the history key holds an entity at a fixed width, 64 bytes: the first 32 of the URI, then BLAKE3 of the rest | fact | `dialog-capability/src/identity/uri.rs` `Uri::key_bytes`; `dialog-corpus/src/history/key.rs:48` | holds |
| Every `Entity` built computes the 64-byte key form, hashing the URI past its 32nd byte, though only the history key reads it | fact | `identity/entity.rs` `TryFrom<Uri>`; [cost](evidence/cost.md): decode minus check is 400–1,000 instructions per entity | holds |
| User entities in the perf and soak datasets are 5–14 bytes; `Entity::new()` mints 55–56 | fact | [census](evidence/census.md) | holds |
| Entity bytes are a large share of a real replica's tree bytes | hypothesis | confirmed by: on a tonk replica export, the sum of entity bytes across the keys of every leaf, over the leaves' total bytes, above about a quarter; refuted if under a tenth. Needs a real dataset; a research topic. | open |
| `url::Url` rewrites the special schemes (`http`, `https`, `ws`, `wss`, `ftp`, `file`): host case, default port, dot segments, an empty path, an added authority; percent-encodes non-ASCII; refuses whitespace and a special scheme with no host | fact | [normalization](evidence/normalization.md) | holds |
| Two spellings of one external identifier are two entities (`did:web:Example.COM`, `did:web:example.com`; a UUID in two cases) | fact | [normalization](evidence/normalization.md) | holds |
| No entity in the perf datasets reaches the URL parser: all take the byte-scan fast path | fact | [cost](evidence/cost.md), `url parse` column 0 in nine scenarios | holds |
| Real data holds entities that reach the URL parser (`https`, `did:web`) | hypothesis | confirmed by a count of such entities on a tonk replica; refuted if none | open |
| Eleven schemes are used to carry a kind: `did:key` (for random ids and for hashes), `revision`, `blake3`, `node`, `asset`, `blob`, `the`, `concept`, `rule`, `session`, `on` | fact | [census](evidence/census.md) | holds |
| A random entity is spelled as an ed25519 `did:key` but is none: 0 of 1,000 decode with dialog's `ed25519_key_of` | fact | [probe](evidence/probes/er_didkey.rs), [census](evidence/census.md) | holds |
| A hash is spelled as a `did:key` for replicas, branches and (formerly) revisions | fact | `dialog-repository/src/schema.rs:60–80` (its doc says so), `history/version.rs` `legacy_entity_uri` | holds |
| One revision has two entities, `revision:<hash of version>` and `blake3:<hash of payload+signature>` | fact | `history/version.rs` `entity_uri`; `history/revision.rs:128`; `branch/metadata.rs:110` | holds; whether both are needed is not settled here |
| Checking a stored entity costs about 1% of a read scan (about 157 instructions per entity in `read-scan`) | fact | [cost](evidence/cost.md) | holds |
| Rendering 32-byte hashes as base58 entity strings costs about 3.6% of `commit-rows` | fact | [cost](evidence/cost.md): `to_base58` 2.32%, `hashed_uri` 1.32% | holds |
| Parse, decode and check per entity: `did:key` 2,281 / 1,494 / 487 instructions; `https` 7,593 / 4,387 / 3,378 | fact | [cost](evidence/cost.md) | holds |
| Parse cost is not where most of an entity's cost is; its size (in every key, every node, every comparison) is | hypothesis | confirmed by a prototype fixed-width entity under the perf sweep moving instructions and node bytes by more than the ~1% check cost; refuted if it moves only that | open |
| A public key must stay distinguishable from a hash wherever behaviour differs (a key verifies a signature) | opinion | the maintainer and the coordinating session, 2026-12-01 | - |
| A change of entity encoding changes every index key, so every node hash and every revision after it | fact | entities are in every key (`varkey.rs`); a node's hash covers its keys; a revision names its tree's root | holds |
| That makes it a flag day across replicas | hypothesis | the number band (#593) changed key encoding the same way and was one-way, not a flag day: a critical manifest field (`value_encoding`) makes an older release refuse the tree by name, `Branch::migrate` rewrites deterministically, and a pull meeting an old head rewrites it before merging (CHANGELOG, "A tree's manifest now sets `value_encoding`"). Refuted for entities if the same mechanism carries over; confirmed if something besides index keys (signatures over entities, identities hashed over entity bytes) cannot be rewritten by the receiver | open |
| Definition identities (`concept:`, `rule:`, `the:`) would change with the entity encoding | hypothesis | confirmed if `merkle_reference` hashes an entity's encoded bytes rather than its printed string; check `dialog-query/src/identity.rs` and `merkle_reference`'s entity encoding | open |
| For 0.6, `Entity` gains a `Keyword` variant stored without rewriting facts, and `Symbol` is loosened to allow unqualified names | fact (decided) | the maintainer, relayed 2026-12-01; not reopened here | holds |
| The four complaints (variable size, normalization, kind in the scheme, parse cost) are problems worth a format change | opinion | the maintainer, 2026-12-01 | - |
