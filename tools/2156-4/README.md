# The third look at #2156, on its join with #1300 and #2375

Run on 7f56acd63 (`wip/tonk-pin`). It needs the 0.5.0 device: `player.rs` goes to
`rust/dialog-remote-fs/tests/` on a checkout of `v0.5.0`, as `../2156-3/README.md`
says, and `OLD_PLAYER` names its test binary.

1. `git apply prog.patch`, then copy `zz_first.rs` and `zz_second.rs` to
   `rust/dialog-repository/src/repository/branch/migrate_once_tests/` and
   `zz_third.rs` to `.../malformed_tests/`.
2. `cargo test -p dialog-repository --features helpers --lib zz_ -- --nocapture`,
   with `RUST_MIN_STACK=134217728`. With `-j 1` it fits in 16 GB.

New here:

- `zz_effect_arrives` (R13): an effect that came by a pull on 0.5.0 and had run
  over nothing there when the device migrated. It prints; it asserts nothing.
- `zz_effect_arrives_layered` (R14): the same through a stack.
- `zz_echoes_apart` (R12): an effect with no trigger over a derived relation, and
  what a person edited or took back on 0.5.0. It prints how many are wrong.

`arrives_on_integration.sh dev-int migrate` plays the same on integration, where
`upgrade_rules` stands for the move. `dev-old` is `../2156-2/web/device.rs` built on
0.5.0, `dev-int` is `device_for_integration.rs` built on integration, both as a test
of `dialog-remote-fs`. The paths at the top of the script are of my machine.
