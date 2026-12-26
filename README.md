# Programs of the review of #1684 and #1708

Throwaway test code. Nothing here is meant to land.

## 1684, at b33360851

- `old_store.rs`: one source, built as an example of `dialog-repository` in both releases. In a checkout of `v0.5.0` it goes into `rust/dialog-repository/examples/` as it is; in one of #1684, first remove the `#[cfg(new)]` line.
  `old_store write <dir>` with v0.5.0, then `old_store new <dir> [commit] [cat]` with #1684. The store keeps its absolute path, so to run it again restore the same directory, not a copy elsewhere.
  `write <dir> loop` also installs a rule that its own write feeds: then `upgrade_rules` fails as a whole.
- `random-orders.patch`: `zz_upgrades` in `upgrade_firing_tests.rs`. `ZZ_FROM`, `ZZ_TO`: the seeds. `ZZ_RETURNS=1`: an older replica may write the old rule again.
- `cure.patch`: the tried cure, on with `ZZ_CURE=1`. `ZZ_BASE=1` leaves the change of #1684 out.

Run with `RUST_MIN_STACK=33554432`.

## 1708, at e8864d5f2

`probes-and-cure.patch`:

- `zz_cost`: round trips and blocks of one poll, 1, 10 and 40 layers beside the read one. `ZZ_SAY=1` prints each round and each comparison.
- `zz_layers`: random orders against a fresh read. `ZZ_FROM`, `ZZ_TO`: the seeds.
- `rules_moved` in `subscription.rs`, asking the layers together. Without that hunk it is the change as it stands.
- `ZZ_BASE=1` turns the watch off.

A layer holds 1,200 facts of about 300 bytes, so its tree has more than one level, and the replica pulled with `Download::MinimalRanges` and no budget for reading ahead.

## Second look at #1684, c0bd2d49e

- `1684/orders-c0bd2d49e.patch`: `zz_withdrawn` (a rule withdrawn after the upgrade and received again), `zz_layer_orders` (what a durable layer receives, the layer away at times), `zz_upgrades` (the random orders of the first look). `ZZ_RETURNS=1` lets the old body come back, `ZZ_FROM` and `ZZ_TO` choose the seeds.
- `1684/withdrawn-cure.patch`: the cure tried for the first.
