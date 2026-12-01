# Where entities are minted, by kind

Measured on main `65ea77b55`, 2026-12-01. Production code only: every
`.rs` under `rust/` except `tests/`, `benches/`, `examples/`, files named
`*test*`, `helpers` modules, and each file's inline `#[cfg(test)]` module
(the script stops reading a file at it). The script is
[`probes/census.py`](probes/census.py); its full output, every site with
file and line, is [`census-raw.txt`](census-raw.txt). Byte lengths are of
the stored URI; base58 of 32 bytes is 43 or 44 characters (44 for all
but about 1 in 17 hashes).

## Constructor calls

| constructor | what it mints | production calls |
|---|---|---|
| `Entity::new()` → `Uri::unique()` | a random `did:key:z6Mk…` | 5 (`commit.rs:573` a commit's lineage; `concept/descriptor.rs:703` a new concept instance; 3 in `history/invariants.rs`) |
| `Entity::from_blob` | `asset:<base58(hash)>` | 5 |
| `Entity::from_legacy_blob` | `blob:<base58(hash)>`, read only | 1 |
| `Entity::from_node` | `node:<base58(hash)>` | 2 (`branch/metadata.rs:104`, `dialog-query/src/resolver.rs:647`) |
| `hashed_uri(prefix, hash)` | `<prefix><base58(hash)>` | 4 (`identity/entity.rs`, `history/version.rs`) |
| `EntityExt::of(value)` | `did:key:z6Mk<base58(blake3(dag-cbor(value)))>` | 2 (`schema.rs:715` a replica, `schema.rs:771` a branch) |
| `identity::entity(scheme, reference)` | `concept:…`, `rule:…`, `the:…` | 4 (`concept/descriptor.rs:318`, `rule/deductive.rs:554`, `rule/inductive.rs:171`, `migration.rs:351`) |
| `Version::entity_uri` | `revision:<base58(hash)>` | via `hashed_uri` |
| `Version::legacy_entity_uri` | `did:key:z6Mk<base58(hash)>`, read only | via `hashed_uri` |
| `Revision::entity` | `blake3:<base58(hash)>` | 1 (`history/revision.rs:128`, used by `branch/metadata.rs:110`) |
| `format!("session:{name}")` | a stack layer | `stack.rs:898` |
| `format!("on:{attribute}")` | a rule trigger index | `rule/statement.rs:111`, `:158` |
| `format!("id:{tag}-{index}")` | a perf dataset entity | `dialog-perf/src/env.rs:291` |
| `format!("bug:{index}")`, `member:{n}` | soak dataset entities | `dialog-soak/src/{join,catchup,writer}.rs` |

## Kinds as the URIs carry them

| kind (what dialog does with it) | spelled | length | the scheme says the kind? |
|---|---|---|---|
| a key that signs (a profile, an operator) | `did:key:z6Mk…`, proper multicodec | 56 | yes, and it is true |
| a random identifier (a concept instance, a lineage) | `did:key:z6Mk<base58(32 random bytes)>` | 55–56 | says "key"; none of 1,000 decode as an ed25519 `did:key` with dialog's own `ed25519_key_of` ([probe](probes/er_didkey.rs)). It is the public half of a key whose private half is dropped. |
| a hash of a value (a replica, a branch) | `did:key:z6Mk<base58(hash)>` | 55–56 | says "key"; is a hash. `schema.rs:60` documents this: "nothing in dialog-db enforces that the bytes actually *are* an ed25519 public key" |
| a revision | `revision:<base58(hash of the version)>`; before that `did:key:z6Mk<same>` (still read) | 52–53 | yes, by a scheme dialog made up |
| a revision, as a record's subject | `blake3:<base58(hash of payload+signature)>` | 50–51 | names the hash function, not the kind; a second entity for one revision |
| a tree node | `node:<base58(hash)>` | 48–49 | yes, by a made-up scheme |
| an asset | `asset:<base58(hash)>`; before that `blob:` (still read) | 49–50 | yes, by a made-up scheme |
| a definition | `the:`, `concept:`, `rule:` + base58 of a merkle reference | 47–52 | yes, by made-up schemes |
| a stack layer, a trigger index | `session:<name>`, `on:<attribute>` | varies | yes |
| a name a person chose | `id:…`, `user:…`, anything | varies | no |
| an external identifier | `did:web:…`, `https://…`, `urn:uuid:…` | varies | the scheme is the identifier's own |

Eleven made-up or misused schemes carry a kind: `did:key` (for random ids
and hashes), `revision`, `blake3`, `node`, `asset`, `blob`, `the`,
`concept`, `rule`, `session`, `on`. A reader that wants the kind strips a
prefix and base58-decodes (`Entity::node_hash`, `Entity::blob_hash`,
`identity::parse`), and nothing stops a person writing a fact about
`node:anything`.

## In the perf and soak datasets

User entities are `id:<tag>-<index>` (perf, 10–14 bytes) and
`bug:<n>`, `member:<n>`, `id:space` (soak, 5–10 bytes). The system
entities each commit adds are the 48–56-byte hashed and keyed forms
above. So both datasets under-represent user entity size against an
application that mints with `Entity::new()` (tonk's concept builder
does, `concept/descriptor.rs:703`): 55–56 bytes against 10–14. No real
replica's distribution was measured; that is an open hypothesis in the
[claims](../claims.md).
