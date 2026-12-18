# Revisioned passage retrieval

The standalone Index stores a lexical index and a proximity map in one Dialog
`PersistentTree`. The application supplies one resolved passage set per space.
Keep the resulting root alongside the source revision. Reopen an earlier root
with `Index::open` against the same subject to query that snapshot. Retention
and replication of the tree blocks remain the caller's responsibility.

## Convergence contract

Given the same format, tokenizer, model fingerprint, stable passage IDs, text
bytes and fixed-point vector coordinates, independent stores should arrive at
the same root. No insertion order, peer identity, query score, parent root or
timestamp is serialized. Empty indexes converge to Dialog's empty root.
Mutations return new indexes and preserve readers of prior versions.

The caller resolves concurrent edits to the same passage **before** applying
a batch. Tests cover independent stores, disjoint branch edits in opposite
orders, repeated writes, ties, deletion, and rebuilding every intermediate
state from scratch. These tests compare the actual Dialog root hashes. They
do not demonstrate that two inference runtimes produce identical vectors.
For replication, distribute the canonical i16 coordinates or verify that the
model pipeline produces identical bytes. Never assign IDs from arrival order.

## Layout and queries

Keys have a one-byte namespace, a 32-byte digest and a big-endian u64 ID.
Unused components are zero. Format 2 stores the following rows.

| Namespace | Key | Value |
|---|---|---|
| 0 | singleton | profile, counts, vector root |
| 1 | passage ID | text and original i16 coordinates |
| 2 | BLAKE3(term), inclusive upper ID | packed posting block |
| 3 | BLAKE3(bucket bytes) | packed representatives or leaf records |

- **Lexical.** Split on non-alphanumeric characters and lowercase each token.
  Pin the Rust Unicode tables for peers building across toolchain versions.
  The tail block supplies document frequency. BM25 uses k1 = 1.2 and b = 0.75.
  Matching the complete token sequence doubles the score. Edits recompute
  postings only for changed passages. Similarity considers up to 64 candidates
  from titles and recurring words. It reads frequencies from posting tails,
  discards terms in a majority of fields when there are multiple fields,
  and opens up to 24 of the rarest lists. It requires two distinct matches.
  Text search keeps common terms for phrases. This borrows positional retrieval from
  [FTS5](https://sqlite.org/fts5.html) and uses Dialog for ordered storage.
- **Vector.** Inspired by [Dolt's proximity map](https://www.dolthub.com/blog/2025-06-23-vector-index-deep-dive/),
  every three leading zero bits of the ID hash promote a point one level.
  Representatives own themselves. Other ties prefer smaller IDs. Branches
  contain little-endian i16 coordinates and child digests. Leaves pack IDs
  and signed high bytes. A beam searches several buckets per level, then
  reranks the shortlist by squared L2 on the original coordinates, following
  [Vec1's reranking approach](https://www.sqlite.org/vec1doc.html).
  Select consistent scaling across all inputs. For cosine-like ranking,
  normalize before fixed-point conversion. The exact oracle scans passage rows.
- **Hybrid.** Reciprocal rank fusion uses a constant of 60 over the top
  10 × limit results per channel. Equal scores prefer smaller IDs. The query
  vector must come from the same model and preprocessing as the corpus.

A level-zero edit rewrites only affected bucket paths. Changing any promoted
point currently repartitions all vectors, writing only changed rows. The
builder materializes that set in memory. Large duplicate clusters can create
large buckets. A zero-dimensional profile with empty vectors builds only the lexical index.
[Tonk Trails](https://github.com/tonk-labs/tonk/pull/1432) uses this mode in its WebAssembly worker.
No embedding inference is included. This is an experimental storage format.

## Posting blocks and merges

Format 2 requires rebuilding from source passages when opening a format 1
checkpoint. Each posting stores the passage ID gap, token count, occurrence
count and position gaps as unsigned LEB128 integers. IDs restart from zero
in each block and positions restart in each passage. This adapts the
[FTS5 doclist and position list design](https://sqlite.org/fts5.html#the_fts_index)
to stable unsigned IDs. The wire formats differ.

Dialog’s geometric rank on a domain-separated term and ID ends a block
with probability about 1/128. This is an expected size, with no hard cap.
The row key is an inclusive upper bound, so an edit can seek directly to
its block. Deleting a boundary joins the next block. The final row always
uses u64::MAX and prefixes the term’s document frequency. A real passage
with that ID belongs in the final row. Queries merge sorted cursors, holding
a tail and at most one interior block per term plus the best k results.

The posting_footprint test measures keys plus values for one term appearing
at offsets 0, 3, 129 and 299 in 4,096 passages of length 300. Format 1 used
331,776 bytes. Format 2 used 38,293 bytes for sequential IDs and 67,440 for
scattered IDs. This excludes tree framing, source passages and other terms.

## Partial replication

For shared lexical search, build a `replica::Projection` from the resolved
fields of one pinned revision. Each `add` takes a stable ID, source text and
an application locator. Use a namespace digest that identifies the field
selection, tokenizer and locator format. Call `prepare` with that revision
and its corpus, then `Branch::publish_search` on the result. Publication
is a separate conditional commit. If the source tree has moved, retry from
the new source. This initial build and the recovery path read every field.

For subsequent saves use `replica::Edits::change` with each changed field’s
stable ID, previous text and optional replacement text and locator. As with
[FTS5 external content](https://sqlite.org/fts5.html#external_content_tables),
removal needs the old terms. Shared format 3 adds a 32-byte BLAKE3 fingerprint
before each locator to reject incorrect previous text. Format 2 remains
readable and requires one full projection before incremental publication.

`Edits::prepare` takes a verifier for the history since the seal. The caller
must cover every intervening source edit and reject divergent histories.
On failure rebuild from resolved facts. The local and shared indexes use the
same block editor. Terms whose positions and field length did not change
need no reads. For other terms, seek to the affected block, consume adjacent
blocks only through the next surviving anchor, then repack and diff the rows.
A change in field length affects every term in that field because each
posting carries the length for BM25.

The sparse edit test cycles through paragraphs from three crate READMEs to
make 4,096 fields with distinct section identifiers. Replacing one identifier
read 4 of 48 nodes to prepare the publication and emitted 4 nodes in a native
run. These are tree node counts, excluding network and source reads. After
further deletions and insertion, a clean build must agree on all live rows.
Revision seals, history and deletion markers can differ between peers.

The projection lives in the same signed corpus tree as EAV, AEV and VAE.
Tag 7 is followed by the namespace, then a locator or posting key. The bare
prefix carries a seal with the source tree, publishing version, format and
corpus statistics. No passage text or vectors are copied into this region.
Locators and postings are visible to space readers and reveal indexed terms
and positions. Only publish fields whose visibility allows this.

After adopting a head, open `replica::Replica` against that head's corpus
and ordinary node provider. A search reads the seal, posting tails and
relevant ranges through existing block hydration. Fetch locators for winners
and resolve them against the same revision. Missing blocks are errors.
Missing or outdated seals return None, so a client can use local search.
An ordinary edit or divergent merge invalidates the seal. Recompute from
resolved facts before serving shared results again. Choosing a packed row
from either parent could silently lose the other parent's postings.

The cold replica test queries 4,096 synthetic fields, copies only the
nodes touched by the query and locator lookup into an empty store, then
repeats the lookup without access to the original store. It also checks
stale publication, replacement, namespace isolation and merge invalidation.

## Reproduce

Run from the workspace root.

```sh
cargo test --locked -p dialog-retrieval -- --nocapture
cargo run --locked -p dialog-retrieval --example recall < fixture.json
```

The recall example uses an isolated volatile Dialog archive. It reports
overlap with the exact top ten for beam widths 1, 4, 8 and 32 with up to
100 reranked candidates. It measures approximation error, not human relevance.
Supply a JSON object with the following shape. Use a 32-byte fingerprint of
the actual model and preprocessing in place of this placeholder.

```json
{
  "profile": {
    "model": [0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],
    "dimensions": 2
  },
  "passages": {
    "1": {"text": "Local first", "vector": [1024, 0]},
    "2": {"text": "Shared references", "vector": [0, 1024]}
  },
  "queries": [[1000, 12]]
}
```

### High-dimensional stress test

The following synthetic noise fixture gave Recall@10 of 7%, 26.5%, 34% and
77% respectively. Uniform independent coordinates lack the clusters a
proximity tree exploits. Keep exact search available until measurements with
real passage embeddings justify an approximate configuration.

```sh
python3 - <<'PY' | cargo run --locked -q -p dialog-retrieval --example recall
import json, random
rng = random.Random(461)
def vector():
    return [rng.randint(-3200, 3200) for _ in range(384)]
print(json.dumps(dict(
    profile=dict(model=[0]*32, dimensions=384),
    passages={i: dict(text=str(i), vector=vector()) for i in range(512)},
    queries=[vector() for _ in range(20)])))
PY
```
