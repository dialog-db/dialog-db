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
