# Programs behind the measurements of #1419

Sketches, to be built from and not to be merged. Both write the replaced value
where a one-valued write replaces another. Neither reads it: the merge is as
before, so the example in the issue still loses `c`.

`ZZWAY` chooses what a write records:

- `0`, or not set: as today.
- `1`, way A: a `Record::Retract` of the replaced value beside the write.
- `2`, way B: a hash of the replaced value in the 32 bytes of `Datum` that no
  history or coverage record uses. v0.5.0 calls them `cause`, integration
  `reserved`.

The hash is of the value's debug form, which is only good for a measurement.
Where a write replaces several values, only the elected one is named.

- `integration.patch` applies to d77287bcf. `zz_cost` measures the
  pushes and the store; from `rust/dialog-repository`:
  `ZZWAY=1 ZZLEN=2000 ZZEDITS=1000 cargo test --lib zz_cost -- --nocapture`.
  With `ZZHEAD=1` the text changes at its start.
- `v0.5.0.patch` applies to the tag `v0.5.0`. `zz_compat` makes two branches in
  the empty directory `ZZDIR` with `ZZOP=write`. `ZZOP=read` opens, commits and
  pulls both ways, and is v0.5.0's own code with `ZZWAY=0`. `ZZOP=count` prints
  how many records have the slot filled.

A new field in `Datum` in place of the slot was tried too: v0.5.0 does not open
such a store, even where the field is never filled.
