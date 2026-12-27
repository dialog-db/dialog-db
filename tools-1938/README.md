Not for merging. Counts the round trips of random recursions that make a count,
several readings of one tree each (#1938).

The generator is `typed_recursion_tests/zz_turns.rs`, run with
`cargo test -p dialog-repository --lib zz_random -- --nocapture` and:

- `ZZ_COLD=1 ZZ_FILLER=3000 ZZ_NAMES=3 ZZ_SAME=0|1` as in the pull request
- `ZZ_FROM`, `ZZ_TO`: bodies. 109, 12, 19 and 111 vary from reading to reading.
- `ZZ_MODES`: one reading each. 1, 2, 3 are integration's order of lookups,
  16 the order of #1938 without its hints, 17 and up with them.
- `ZZ_OUT`: a file of JSON lines, with the blocks of each round
- `ZZ_ASK=1`: say each lookup and whether it waits

`python3 tools-1938/summary.py DIR` sums up a directory of `<from>_<same>.jsonl`.
