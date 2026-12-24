# Programs behind #1370

- `model70.py`, `zz_model70.rs`: random programs of effects, pulls and commits, compared with a model. Copy `zz_model70.rs` to `rust/dialog-notation/tests/zz_model.rs`, build it with `cargo test --no-run -p dialog-notation --test zz_model`, then in an empty folder: `SETTLE=1 ALONE=.7 LIST=4 python3 model70.py <the test binary> <seed> <programs> 0 1`. The numbers reported are seeds 800 to 803, 150 programs each. `SETTLE=1` keeps out #1445. A commit on the branch alone is covered; a layer that cannot be read is not.
- `derived.rs`: round trips and blocks for a head on a derived relation. Append it to `rust/dialog-soak/tests/effect_commit.rs` and run `cargo test --test effect_commit zz_derived -- --nocapture` in `rust/dialog-soak`.
- `clock.patch`: prints each block a remote read fetches, with the simulated time, when `SHOW` is set. Reads at one time are one round trip.
