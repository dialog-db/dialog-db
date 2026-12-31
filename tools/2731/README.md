# Programs for the review of #2731 (d4ecd3842)

`hooks.patch` goes on d4ecd3842: `REVIEW_OFF=1` leaves out what #2731 asks and writes again. `overruled-review.rs`
goes to `rust/dialog-repository/src/repository/branch/migrate_once_tests/overruled/review.rs` and `joined-review.rs` to
`.../migrate_once_tests/joined/review.rs`. Run with

    TMPDIR=<a folder to delete after> RUST_MIN_STACK=134217728 \
      cargo test -p dialog-repository --features helpers --lib overruled::review::o1 -- --nocapture

- `o1`: random schedules, on a thing whose view is renamed and a twin whose view isn't. `REVIEW_SEEDS=from..to`,
  `REVIEW_DEVICES=2|3|4`, `REVIEW_CALL=1` for `migrate().sync()`, `REVIEW_TRACE=1`. The review ran seeds 100 to 599.
  Seed 132 with three devices and the call is the small case where a value written again covers a later change.
- `o2`: the same value saved again, by a commit that takes it back and writes it.
- `joined::review::w1`: what a device waits for that held the space on 0.5 and pulls what another one moved.

`compare.py` sorts the outputs of `o1` and names a folder of the reviewer's container.

## At bfa802a67

The two programs are now those of this head; the ones that fit d4ecd3842 are in this branch's history.
`hooks-bfa802a67.patch` goes on bfa802a67. It adds two settings beside `REVIEW_OFF=1`: `REVIEW_CURE=1` takes the age of a
row as the newest over all its claims, and `REVIEW_NONE=1` takes what a device had not sent as unknown.

- `o3` (`REVIEW_CALL=1`): a label saved again loses to the rule's. `REVIEW_CURE=1` shows it right.
- `o4` (`REVIEW_CALL=1`): an older label is read over a later label, text or view of a device that has moved.
- `o1` ran seeds 3000 to 3499. `REVIEW_AFFIRM=1` adds a step that takes a value back and writes it again.

## At 89edb583e

`hooks-89edb583e.patch` goes on 89edb583e. There `REVIEW_CURE=1` is another one: `read_at` in `migrate/overruled.rs` also
looks for the claim a rule's answer is as new as in the records that came.

- `o5` (`REVIEW_CALL=1`), three devices: what a rule reads was last changed by a person on a second device, who did not
  read the rule's value. The third migrates and reads the older label. `REVIEW_CURE=1` shows it right.
- `o1` ran seeds 3000 to 3499 and 6000 to 6499.

## At 56841f3f0

`hooks-56841f3f0.patch` goes on 56841f3f0. There `REVIEW_CURE=1` is in `settle` of `migrate/carried.rs`: a value is as new
as the newest of its claims, each at the age it stands for.

- `o6` (`REVIEW_CALL=1`), three devices: two save the same label again, the third typed a later one. The older one is
  written again over it. `REVIEW_CURE=1` shows it right.
- `o1` ran seeds 7000 to 7999. `when.py` reads its output with `REVIEW_TRACE=1` for one seed and says at which step the two
  things first differ. "N pulled" for a device that had moved is #2767.
- Seed 7683 (3 devices, `REVIEW_AFFIRM=1`): a label copied by two migrations in turn is dated by the first copy. It is
  wrong with `REVIEW_OFF=1` too, in another way.

## At edb4ca0ec

`hooks-edb4ca0ec.patch` goes on edb4ca0ec. `REVIEW_CURE7=1` is in `asked` of `migrate/overruled.rs`: a cell that is to be
written again for what else it holds is asked about too.

- `o7` (`REVIEW_CALL=1`), four devices: one types a label and moves, another typed a later label and a text after it, the
  last typed nothing. The text is the newest and the label is read. With `REVIEW_CURE7=1`, and with `REVIEW_OFF=1`, the
  text is read.
- `o1`, seeds 8071 and 8461 with `REVIEW_DEVICES=4 REVIEW_AFFIRM=1`: the same.
- The library tests don't build on 16 GB with all test modules in. Those that have nothing to do with this were left out by
  putting `#[cfg(any())]` on them.

`REVIEW_CURE8=1` is at the end of `carried_in` in `migrate/carried.rs`, and in `settle`: a value written over several claims
is as new as the newest of what they stand for, not as what the newest of them stands for. Seed 10880 (3 devices,
`REVIEW_AFFIRM=1`) is wrong without it. With this and `REVIEW_CURE7=1`, seeds 11000 to 11999 on 3 and 4 devices go wrong in
pulls of devices that had moved alone (#2767).
