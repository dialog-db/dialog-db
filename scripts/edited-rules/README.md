# Edits of rules that read each other (#2581)

Three checks at the end of `rust/dialog-notation/tests/one_text.rs`. They print.

    ZZ_SIXTEEN=$PWD/scripts/edited-rules/sixteen.json \
      cargo test -p dialog-notation --test suite zz_ -- --nocapture

- `zz_time`: how long the check of an edit takes with 10 to 160 rules that read
  the edited one, each by itself or in a chain (`ZZT` lines).
- `zz_checks`: 300 random walks (`ZZ_RUNS`) of 8 documents over three relations,
  by a program that saw them all, one that knows nothing, and one started again
  (`ZZK` lines: seed, documents taken, what the first says, what the last says,
  the text). `zz_saves` saves such walks for real (`ZZ_SAVES`).
- `zz_sixteen`: the 16 texts that were taken before #2624 and are refused with
  it, asked with the rule saved again before them and without.
