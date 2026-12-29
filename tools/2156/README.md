# Tools for #2156 and #2295

Not to be merged.

- `temporary_tests.rs`: `zz_trips` counts what a cold device waits for as it
  migrates a space of 20, 300, 1,000 and 4,000 rules. `zz_pulls` prints what
  becomes of a value a person edited or took back, over an ordinary pull
  between two devices of this release, for five forms of one effect.
- `run.sh <checkout of #2156>` runs both. They need `migrate_once_tests`, so
  they do not build on integration alone.
- `shared-300.zst`, `shared-4000.zst`: spaces v0.5.0 pushed, packed by
  `pack_shared.py`.
- `player_for_v0.5.0.rs`: goes into `rust/dialog-remote-fs/tests/` of a checkout
  of v0.5.0 with `player_dependencies.patch` applied, and plays the steps given in `SCRIPT` into the directory `OUT`.
  The table on #2295 is
  `rules a labels; push a; pull b; write b plain/note id:b one; write a app.user/name user:bob Bob; push a; write a app.out/label user:bob Edited; push a; pull b; write b plain/note id:b two; show b end`.
