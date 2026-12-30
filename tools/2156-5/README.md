# Programs of the review of #2156's join with #1300, at 9834173d

As `tools/2156-4`, on the new hash, with one program more:
`zz_effect_replaced` (R15) in `zz_second.rs`. An application replaced its
effect on one device of 0.5.0, and the new effect came to another by a pull.

At 9834173dc008c6e6f57b02badabbc558aba23917: `git apply prog.patch`, put
`zz_first.rs` and `zz_second.rs` in
`rust/dialog-repository/src/repository/branch/migrate_once_tests/`, and
`zz_third.rs` in `.../branch/malformed_tests/`. Build the player of
`tools/2572/player.rs` at v0.5.0 (its README says how), and run

    OLD_PLAYER=<player> cargo test -p dialog-repository --features helpers --lib \
      zz_effect_replaced -- --nocapture

`replaced_on_integration.py` runs the same stores on integration. It wants
`$TOOLS/bin/player50`, and as `$TOOLS/bin/dev-int` the device of
`tools/2156-4/device_for_integration.rs` built there.
