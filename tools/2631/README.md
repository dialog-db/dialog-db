# Programs for the review of #2631 (saves with the remote away)

Two patches, each with the same program as a test module of `dialog-repository`.

- `on-2631.patch`: on 5558cf845750ca5a36dcd93ee33d89c591caf581.
- `on-integration.patch`: on f63ff79e242a1a541170da156b10141b6bd899ab, without
  #2631. It has only the random schedules, and what of the helpers they need.

Apply one, then:

    export RUST_MIN_STACK=134217728
    cargo test -p dialog-repository --features helpers --lib -- review:: --nocapture

- `r1`: a handle that has looked steps to a sibling's older head, and a value is
  taken out there. "still there: (0, 0)" is right.
- `r2`: a chain that asserts and takes out again, amended or not.
- `r3`: a field of one value, edited offline.
- `r4`: the handle of a branch after another branch pulled from it.
- `r5`: the round trips of a sync, with and without saves made offline.
- `r6`: random schedules on five branches of two devices, against the same steps
  with the remote always there. `REVIEW_SEEDS=60..660` says which.
  `REVIEW_NO_SETTLE=1` turns the settling off, to see that they notice.
- `r7`: the block a note needs is absent, or the remote has other bytes for it.
- `r8`: `REVIEW_SEED=n` shrinks one schedule of `r6` and shows each head. It
  compares by whether a step answered an error, so it still counts a stopped
  save that landed as left out.

Since the look at c758a6bb1 it has `r9` to `r13`:

- `r11`, `r12` a part of the tree is gone from the remote, and the other device writes too: which pulls fail.
- `r9`, `r10`, `r13` two branches merge while no branch that tracks the remote is open: what a dropped note costs.
- `REVIEW_BEHIND=1` with `r6`: the part of the tree a save did not look for is absent at the remote, or other
  bytes, for a while: it comes and goes during the schedule, and is there at the end.

`on-60eb5b455.patch`, on 60eb5b4558e77f48d5142f576a33b177be2368e2: `review_random` runs the branch's own
schedules on the seeds of `REVIEW_SEEDS=from..to`, with values spelled apart and alike, the remote whole and
behind. `REVIEW_HASH=1` names the settled value by its hash alone, to see that they notice. Set `TMPDIR` to a
folder of its own and delete that after: each store stays there, about 2 MB, and 400 seeds take many GB.

`on-1dfb9884d.patch`, on 1dfb9884d590c209c073623af163012e47d6e089 (joined with #2681 and #2707): `REVIEW_OLD=1` mixes
migrations into the schedules: one device pushes heads as an earlier release mints them, and the others migrate when that
makes it due, also with a note open. `REVIEW_NOGUARD=1` leaves out the refusal in `PushMigration::end`. About one seed in
27 stops over a mistake of the program: it signed a head that another device had written. Its own look at the remote
("THE PROBE") or the next pull then refuses that head as damaged.
