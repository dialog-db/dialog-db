# Journal: entity representation

## Reflective inquiry

|  | Understanding | Activity |
|---|---|---|
| **Status** | *What do we know?* Each of the four complaints is measured on its own ([evidence](evidence/)). Size: an entity is its full URI in every index key, 5 to 56 bytes in practice, unbounded by type; the datasets measure the short end. Normalization: `url::Url` rewrites the special schemes, percent-encodes non-ASCII and refuses whitespace, and leaves `did:` and `urn:` alone, so two spellings can be two entities and a write can read back differently. Kind: eleven schemes carry kinds by convention, and random ids and hashes are spelled as `did:key`s that decode as no key. Parse: checking a stored entity is about 1% of a read scan; base58 rendering of hashes about 3.6% of a commit-heavy scenario; per entity 174–3,378 instructions to check, up to 7,593 to parse an `https` one. | *Where are we at?* **Delimiting**: the description and the evidence are written, the problem statement is a draft for the maintainer to confirm, and a strategy matrix is drafted ahead of that, undecided. |
| **Agenda** | *What do we need to know?* Whether size (not parse cost) is where entities cost most, on a real replica: the share of entity bytes in a tree. Whether real data reaches the URL parser. Whether anything besides index keys holds an entity's encoded bytes under a signature or a hash (it decides whether the upgrade is one-way, like the number band, or a flag day). Which kinds dialog behaves differently for, beyond a key that signs. | *Where are we going?* The maintainer's first sitting: confirm or rewrite the problem statement (is it one problem or four?), then the use cases, then argue the matrix. A research topic for the two size hypotheses, if the maintainer wants them settled before deciding. |

## 2026-12-01, Describing to Delimiting: the four complaints, measured apart

**Asked.** The maintainer, through the coordinating session: entities are
variable-size because a URI is; URIs need normalization; kind is put in
the scheme (`revision:{hash}`, `node:{hash}`, hashes written as
`did:key`); parsing costs. State and measure each separately; start with
the problem and the evidence, not a solution; target the release after
0.6; leave the decisions blank.

**Learned.**

- Size. The search tree's keys hold the full URI (`varkey.rs`); only the
  history key truncates and hashes to 64 bytes, but every `Entity`
  computes that 64-byte form anyway. The perf and soak datasets use
  10–14-byte `id:` entities, so they under-represent size against an
  application that mints with `Entity::new()` (55–56 bytes). Whether size
  is where most of the cost is remains a hypothesis.
- Normalization. Measured on 31 inputs ([normalization](evidence/normalization.md)).
  The rules differ for six special schemes and everything else; `did:web`
  and `urn:uuid` are not case-normalized, so external identifiers keep two
  spellings.
- Kind. The census found more than the complaint named: a random entity is
  spelled as a `did:key` and decodes as no key (0 of 1,000), a replica and
  a branch are hashes spelled as `did:key`, and one revision has two
  entities (`revision:` and `blake3:`).
- Parse. About 1% of a read scan; the URL parser itself is never reached
  by the datasets. On the commit path the cost is the base58 rendering of
  hashes into entity strings.
- Contradiction raised, not resolved: the brief calls the upgrade a flag
  day; the number band (#593) changed every key the same way and was
  one-way, the newer release rewriting and merging older heads and the
  older one refusing by name. Both cannot be true for entities without
  knowing what else holds an entity's bytes. It is in the claims ledger
  as a hypothesis.

**Decided.** Nothing about the approach. Scope of this sitting: evidence,
a draft problem statement, a drafted matrix with six columns and the five
questions as rows, every decision blank. The problem statement is the
drafter's, so it is a draft until the maintainer has read it.
