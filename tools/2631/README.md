# Programs for the review of #2631 (saves with the remote away)

Two patches, each with the same program as a test module of `dialog-repository`.

- `on-2631.patch`: on c758a6bb1b2541e9d8ca747bee7ef9164351c8d1.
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

`on-2631.patch` applies to fcf6f7423. Since the look at c758a6bb1 it has `r9` to `r13`:

- `r11`, `r12` a part of the tree is gone from the remote, and the other device writes too: which pulls fail.
- `r9`, `r10`, `r13` two branches merge while no branch that tracks the remote is open: what a dropped note costs.
