# Push closure under a sole remote: report

## Step 1: the failing tests (this commit)

Branch `fix/push-closure-sole-remote`, on top of `main` at `ac25220`.

### What the tests do

`rust/dialog-repository/src/repository/branch/integration_tests/lost_blocks.rs`,
8 tests, provisioned S3 remote, each with a fixed `Seed`:

1. A writer (volatile store, or filesystem store in a temp directory) tracks
   one remote, the S3 bucket.
2. Optionally pushes 4 batches of 75 facts once (so the next push has a base),
   then writes 2 more batches, plus a blob or a spilled value for those cases.
3. Loses what it minted since the base, from its own store:
   - `Node`: one tree node below the head's root that is reachable from the
     head and not from the base (the lexically first such digest);
   - `Blob`: the bytes of the blob it imported;
   - `Spill`: the bytes of the spilled value.
4. Restarts (reopens the peer on the same storage) so no in-memory node cache
   answers for the store, and pushes.
5. A second, empty replica pulls from the remote with `Download::Everything`
   (every block and blob of the head).
6. Passes when either the push failed and the remote head is where it was,
   or the push returned `Ok` and the second replica downloaded everything.

| test | store | lost | base |
|---|---|---|---|
| `it_does_not_publish_above_a_lost_node` | volatile | node | yes |
| `it_does_not_publish_above_a_lost_node_on_a_first_push` | volatile | node | none |
| `it_does_not_publish_above_a_lost_blob` | volatile | blob | yes |
| `it_does_not_publish_above_a_lost_spill` | volatile | spill | yes |
| `..._on_disk` (4 tests, same matrix) | filesystem | | |

The filesystem variants are `#[cfg(not(target_arch = "wasm32"))]`, with
the doc comment naming the volatile test that covers the browser.

Test-only support added to `dialog-storage` (gated `cfg(any(test, feature =
"helpers"))`, like `retain_blocks`): `Volatile::retain_blobs` and
`Storage::<VolatileSpace>::volatile_blob`.

The step-1 assertion accepts any push error. The specific variant comes
with the fix in step 2, and the tests will then match on it.

### Failing output on main (all 8 fail, same digests on two runs)

```
test result: FAILED. 0 passed; 8 failed

it_does_not_publish_above_a_lost_blob(_on_disk):
  after the push from a writer that lost a Blob (the push returned Ok), the
  remote serves a head a replica cannot download
  Caused by: Download walk failed: Blob not found: FpUenaHkPVsE1oGVTfomnR3auqfPGLorHZpBDt1VZZzL

it_does_not_publish_above_a_lost_node:
  ... lost a Node (the push returned Ok) ...
  Caused by: Revision references block blake3#2F1nME5ZBctvpA5hcHzZH5SVUERiaHtJfNNu4WLB58BK, which is not present
it_does_not_publish_above_a_lost_node_on_a_first_push:            blake3#82R6V2G6...
it_does_not_publish_above_a_lost_node_on_a_first_push_on_disk:    blake3#2W3BEHaq...
it_does_not_publish_above_a_lost_node_on_disk:                    blake3#4dKvAAun...

it_does_not_publish_above_a_lost_spill(_on_disk):
  ... lost a Spill (the push returned Ok) ...
  Caused by: Revision references block blake3#2rkomLMU..., which is not present
```

So all three holes exist on main under a sole remote: the node frontier
(`upload_tree`, the `if !sole_remote` skip), blob bytes and spilled values
(`ship`, the `if !sole_remote` skips on a local miss). Each push returned
`Ok` and published a head the remote cannot serve.

A note on the rig: a first version read only `user/name` facts back, and
one seed passed on main, because the lost node was in a region (history or
revision records) such a read never visits. The reader now downloads
everything, which reaches every region.

Step 2 (the fix and the options table) follows in this file.

## Step 2: the fix

### Why main published the hole

`upload_tree` diffs the base (last sync point with the target) against
the head over the local archive, both sides `MissingBlocks::Boundary`.
A current-side block absent locally becomes a frontier link
(`unresolved_target`). Under a sole remote, main attributed every
frontier link and every blob or spilled value with no local copy to the
target at no request, so a minted-then-lost block was taken for one the
target holds.

### What the replica already records

The tracking cell and `Bases` record trees the target holds (sync
points), not blocks. A local path from such a tree to a block is exactly
what the diff prunes as shared. Nothing records which blocks were minted
and which were hydrated. One local signal does exist, inside the diff
itself: the source (base) side's `seen` set, every hash the base walk
named (its root, and the links of every base node it read locally).

### Options

Counts are existence checks (forked catalog gets and blob reads) per
push. "Measured" values are asserted by the tests named; the others are
reasoning, marked as such.

| option | full replica, small / large | lazy (adopted by root, MinimalRanges), small / large | adopted head to a new branch, same remote (no base) | sound | stored format |
|---|---|---|---|---|---|
| main: attribute all to the sole remote | 0 / 0 (measured) | 0 / 0 (measured) | 0 (measured) | no: 8/8 lost-block tests publish a hole | unchanged |
| A: probe every frontier root and every unheld blob/spill, at any remote count | 0 / 0 (measured) | **1** / 0 (measured, before B) | 1 (measured) | yes, given target closure-completeness | unchanged |
| A+B (implemented): A, less frontier roots the base names (`TreeDifference::source_names`) | 0 / 0 (measured) | 0 / 0 (measured) | 1 (measured) | yes, given target closure-completeness and that the sync base is a tree the target holds | unchanged |
| (c) probe only frontier links directly under a node this push minted | as A+B | as A+B | as A+B | reduces to A: every frontier link's parent is a current-side node read locally and not shared with the base, which is the novelty set; nothing local separates minted from hydrated nodes, so "minted" cannot be evaluated without a new record | unchanged, or a new record (below) |
| C: record minted (or hydrated) digests, skip probes for non-minted frontier | 0 | 0 | 0 | sound only while the record survives the same loss the blocks did; losing it is the same failure | **new stored record**, written on every commit or hydrate: stop-and-report item, not built |
| D: check local closure only, no requests | 0 | 0 | 0 | no: cannot tell held-by-reference from lost | unchanged |

Where the 1 on the lazy small write came from (diagnosed with
instrumentation, then removed): an index node buffers ops per child link,
so a one-fact commit buffered its write against the root's first child
without reading it. The diff must expand that child to apply the pending
ops; the lazy replica does not hold it, so it was a frontier link,
though it is the base's own node (the base root, held locally, names it).
B skips exactly that case. The bound for A alone is one probe per
distinct child that received buffered ops without being read, so it grows
with the change, not with fanout; B brings the measured cases to 0.

The remaining cost: a push with no base (first push of an adopted head,
or `push().to()` a new branch on the same remote) checks each subtree
root it holds by reference. Measured: 1 (the head's root, adopted by
root and never read). A head adopted by root and written on would have
its unread children there, up to the root's fanout, checked 16 at a time.

### What was implemented and why

A+B. It needs no stored-format change, no dependency and no `unsafe`,
closes all three holes (nodes, blobs, spilled values), and keeps the
measured common cases at zero requests.

- `PushError::Unheld { branch, missing: Unheld::{Node, Blob, SpilledValue} }`.
  It is also used for the multi-remote "reachable from no store" errors,
  which were `PushError::Tree` and `PushError::Blob` before.
- Under a sole remote, `settle_frontier` probes every remaining frontier
  root concurrently, before any shipment or node upload, so a lost node
  is refused with nothing written.
- `ship` no longer skips a blob or spill it does not hold under a sole
  remote. `ensure_*` probes the target, and with no source remote a miss
  refuses.
- `TreeDifference::source_names` (dialog-search-tree) filters the
  frontier, for the multi-remote forward path too.
- CHANGELOG entry under Unreleased. The commit is marked `fix!`:
  `PushError` is not `#[non_exhaustive]`, so the new variant breaks
  exhaustive matches.

### Passing output after the fix

```
lost_blocks (11 tests: the 8 step-1 tests, now matching
PushError::Unheld with the lost digest and checking the head's root
was not uploaded, plus 3 request-count tests)
test result: ok. 11 passed; 0 failed

it_counts_the_checks_of_a_push_from_a_full_replica        (0,0) small, (0,0) large
it_counts_the_checks_of_a_push_from_a_lazy_replica        (0,0) small, (0,0) large
it_counts_the_checks_of_a_push_of_an_adopted_head_to_a_new_branch   (1,0)
```

The same three tests run against main (printing rather than asserting)
gave (0,0) everywhere, so the only extra cost measured is the 1 check in
the no-base case.

### Commits

- `0175b76` test(push): a push from a replica that lost blocks it minted publishes a hole
- `2cb14e9` fix!(push): refuse a head above content no store holds, under a sole remote too
- `259bc87` docs(push): say which local sign tells a held block from a lost one
- `02335af` style(push): import paths clippy asks for
- then this report, and its removal

All are signed, with no attribution trailers.

### Gates (all run here)

- `cargo test -p dialog-repository --features helpers,integration-tests -- --test-threads 2 --skip withdrawal_oracle`:
  lib 1387 passed, 0 failed, 8 ignored (the existing `read_amplification`
  measurements), 8 filtered (`withdrawal_oracle`); doctests 22 passed.
  Run at `2cb14e9`. After the comment and import-only commits I re-ran
  the `push` and `lost_blocks` tests: 55 passed.
- `withdrawal_oracle`, the 8 tests one at a time: 8 passed.
- `cargo check -p dialog-repository --target wasm32-unknown-unknown`: ok.
- `cargo fmt --all -- --check`: ok.
- `cargo clippy -p dialog-repository -p dialog-storage -p dialog-search-tree --no-deps --all-targets --all-features -- -D warnings`: ok.
- Not run here: the cross-target (`web-integration-tests`) build and run
  of the new tests in a browser, and the Perf and Replication gates (CI).

### Open questions, with my recommendation

1. **Breaking API.** `PushError::Unheld` is a new variant on an
   exhaustive enum. The multi-remote "reachable from no store" errors
   move to it from `Tree` and `Blob`. Recommendation: keep it (a
   specific variant is what `authority-tests.md` asks tests to match)
   and title the pull request `fix!`. Making `PushError`
   `#[non_exhaustive]` is a separate decision.
2. **Writes on a blob or spill refusal.** A lost node is refused before
   anything is written. A lost blob or spilled value is found while the
   shipments run 16 at a time, so other blobs or spills of the same push
   can land on the target before the refusal. No node lands, so the
   target stays closure-complete and its head is unmoved. Making it
   write nothing would need a check-then-send split of the shipments,
   which doubles the local reads of every shipped value. Recommendation:
   accept the orphan bytes (content-addressed, harmless), unless you want
   the stricter rule.
3. **Recovery.** A replica refused this way cannot push that head until
   the content comes back, and the only way forward today is resetting to
   the remote's head, which drops the writes above the hole. That
   matches "data never breaks a working system" (the remote keeps
   working) but leaves the local replica stuck with no specific
   recovery command. Recommendation: a follow-up that reports which
   local commits reference the lost content.
4. **The no-base cost.** Pushing a head held by reference to a branch
   it has no sync base with checks each subtree root it holds by
   reference: 1 measured for an untouched adopted head, up to the
   root's fanout (16 concurrent) for an adopted head written on.
   Recommendation: accept it. It is rare, it is the only case left
   where the target is asked, and treating another branch's sync base
   on the same remote as a base would remove it, which is a larger
   change to the attribution rules.
5. **Premise of B.** It assumes the sync base is a tree the target holds
   whole: the same premise the existing base-side `Boundary` already
   relies on. A target that collects garbage or loses blocks would break
   both. Nothing to do now; worth stating in the protocol notes.
