# Tools for #1395 (#1415), not to be merged

On 0d1e4545e, in the dev profile. `RUST_MIN_STACK=67108864`.

- Random walks, live against anew:
  `FROM=0 TO=200 cargo test -p dialog-notation --test live_in_layers zz_walk -- --nocapture`.
  Prints `TOTAL steps … wrong … errors …`. 0 wrong of 295,200 on 0d1e4545e.
- Older walks over rules read within a layer:
  `SEEDS=1 cargo test -p dialog-notation --test zz_mw -- --nocapture`.
- Rounds of one poll, 12 trees and 5 orders of answers, for fetches from the
  remote (`order` 0 to 4) and for every block read (`order` 5 to 9):
  `cargo test -p dialog-repository --features integration-tests,helpers --lib zz_gate -- --nocapture > zgnew.txt 2>&1`,
  the same on the base into `zgold.txt`, then `python3 wip/table.py` beside the two.
  The gate (`helpers.rs`, `mod gate`) is by the reviewer of #1416. Native only,
  one count at a time.
