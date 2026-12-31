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
