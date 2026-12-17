# Revisioned passage retrieval

This experiment stores a lexical index and a proximity map in one Dialog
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
  postings only for changed passages. This borrows positional retrieval from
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

This tree is a derived index separate from the corpus. Both branches can
modify different postings inside the same row. Merge the source facts,
then apply the resolved passage delta to either index. Choosing either
packed row wholesale can discard edits. The same-block test exercises the
delta step with two independent stores. A replicated region alongside
EAV/AEV/VAE would need a shared policy for indexed attributes, identity
and tokenization, plus a merge path that regenerates affected blocks
and counts after resolving claims.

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
