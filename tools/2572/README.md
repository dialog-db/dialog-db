# Programs of the review of #2572

At 13ce9ecc:

- `git apply prog.patch`. It adds the module and the test's dependencies, and a
  switch: with `ZZ_OFF=1` in the environment the change of #2572 is off.
- `zz_again.rs` goes to `rust/dialog-repository/src/stack/`. Run
  `cargo test -p dialog-repository --features helpers --lib zz_again -- --nocapture`,
  once with `ZZ_OFF=1` and once without, and compare what is printed.
- `device.rs` goes to `rust/dialog-remote-fs/tests/`. Build it with
  `cargo test -p dialog-remote-fs --test device --no-run`.

At v0.5.0 and at v0.5.1: `git apply player.patch`, put `player.rs` in
`rust/dialog-remote-fs/tests/`, and build `--test player`.

Copy the three binaries to `$TOOLS/bin/` as `dev-again`, `player50` and
`player51`, then run `TOOLS=<dir> python3 again.py` (one device, on each
release) and `again_mixed.py` (a device of each release on one vault).

The form of the finding is the `form` step of `device.rs`:

    OUT=$(mktemp -d) SCRIPT="vault
    new a
    form a p/x e:1 ta u3
    any a p/x
    form a p/x e:1 ta u3
    any a p/x" bin/dev-again play_natively --nocapture --exact

## Three devices, at 2563c1ba

`three.py`: three devices hold one form, each edits one field, saves again
and syncs in a random order. Every edit has to be read on every device.
Put the device program at `$TOOLS/bin/<name>` and run

    TOOLS=<dir> python3 three.py <name> on 300

`again2.py` is the same by hand, with two devices.

`same.py` compares two heads program by program, every read and whether the
head moved: `A=<name> ONE=1 TOOLS=<dir> python3 same.py`, with the later head as
`bin/dev-again` and integration's rule as `bin/dev-again-1`. Without `ONE=1`
there are two devices, whose keys are new in each run and decide a tie, so a
head then differs from itself too.
