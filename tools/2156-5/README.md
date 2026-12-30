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

## At 93a448fa

The files are now those that ran at 93a448fae086755bd7de8f33e0df30238b79a577;
for 9834173d take them from this branch's history. `zz_effect_replaced` has six
cases more, of effects with an `unless`, a value taken back and a value edited.

`trips.patch` prints the waits of `it_replaces_a_library_in_few_round_trips`,
and with `ZZ_PLAIN=1` runs a replacing effect without the comparison:

    [ZZ_PLAIN=1] cargo test -p dialog-repository --features helpers --lib \
      it_replaces_a_library -- --nocapture

## The vault after the move, at 7b0e11de

`zz_stored_persona.rs`: a peer's files of v0.5.1, whose state branch then
migrates. Put it in `rust/dialog-remote-fs/tests/`, beside
`stored_persona.rs`, whose fixture it reads, and run

    cargo test -p dialog-remote-fs --test zz_stored_persona -- --nocapture

`zz_second.rs` is now the one that ran at 7b0e11de, with two programs more:
`zz_owed_when_moved` (R16), a branch of 0.5.0 whose effects had yet to run,
moved before and after a save is tried, and `zz_two_first_saves` (R17), two
handles that make the first save of one branch at once.

All of it ran again at 5b58d8da (batch 11 joined), with the same patch.

## A library replaced on another device, in round trips

`replace_trips.rs` counts what a device of 0.5.0 waits up to its first and
second save, on a checkout with the migration and on one without. Its top says
how to run it; `replace_trips.patch` gives it `Branch::zz_mark`. The spaces are
the player's:

    write a app.in/r0 id:one zero
    write a app.in/r1 id:one one
    write a plain/note id:one first
    library a <rules>
    write a app.out/r1 id:one Edited
    push a

each in a directory named by the number of rules, with `shared` a link to `.`.
`replace_trips_sum.py <dir>` counts runs kept there as `m-new-1.txt` and
`m-old-1.txt`.

`moved_again.py` saves a value of 0.5.0 again right after the move, #2572 with
#2156. It wants `$TOOLS/bin/player50`, and as `$TOOLS/bin/dev-12` the device of
`device_for_batch_12.rs`, put in `rust/dialog-remote-fs/tests/device.rs`, with
`tempfile` and `dialog-query` among the crate's dev-dependencies.
