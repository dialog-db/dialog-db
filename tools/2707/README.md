# Programs for the review of #2707, on 2ac130cc0

`review_2707.rs` goes to `rust/dialog-repository/tests/`; it is the branch's own `migrate_and_push.rs` with the
`review_*` tests at its end. Run it with

    RUST_MIN_STACK=134217728 cargo test -p dialog-repository --features helpers --test review_2707 review_ -- --nocapture

- `review_s0`: the other device moved first and somebody acted there; this one moves after, undisturbed.
- `review_s1`: this one stopped at each cell write; the other moved, somebody acted there; this one goes on, by the
  call or (`alone`) by `migrate()`.
- `review_s2`: two processes of one device and another device at once, which goes on when drawn at random.

`on-2707.patch` and `over-a-remote.rs` (to `src/repository/branch/migrate_once_tests/joined/review.rs`): `t3`, the
trips of the call beside pull, migrate and push; `t4`, stopped at each write over a remote.
