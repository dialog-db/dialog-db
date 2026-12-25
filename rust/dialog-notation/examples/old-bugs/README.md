# Programs of old issues, run on `feat/notation-integration`

Not for landing. They print what is answered and assert nothing of it.

- The scripts here, each a block `# <issue>`:
  `cargo run -p dialog-notation --features integration-tests --example probe -- rust/dialog-notation/examples/old-bugs/one.txt 1124`.
  What a line of a script does is said at the head of `examples/probe.rs`.
- The programs of the engine, `t<issue>`:
  `cargo test -p dialog-repository --features helpers,integration-tests --lib old_bugs -- --nocapture`.
  Beside them, `zz_triage_tests` (#824), `review_unread` and `review_blocks_late`
  (#1637), `zz_many_bodies` (#1566) and
  `it_reads_the_newest_claim_across_branches_of_two_formats` (#1282), taken from
  the branches those issues name.
- `rust/dialog-notation/tests/zz_triage.rs` (#678, #919, #941), brought to the
  present `apply`: `cargo test -p dialog-notation --test suite zz_triage -- --nocapture`.
- Do not use `--all-features` with `dialog-repository`: it turns on
  `web-integration-tests`, which leaves out most of its tests.
