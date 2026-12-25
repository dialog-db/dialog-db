# Random rules over keyed lists

1. Copy `zz_keys.rs` and `zz_trips.rs` to `rust/dialog-notation/tests/` and name both in `tests/suite.rs`, the second for native only. `zz_trips` needs the dev-dependencies of #1688.
2. `python3 keys.py gen SEED PROGRAMS ORDERS FILE`, then run `zz_keys::zz_keys` with `PROGRAMS=FILE` and `--nocapture`: each rule's answers and rows read, at first and after each of 8 writes.
3. `python3 keys.py judge SEED PROGRAMS ORDERS OUTPUT` holds the answers against the facts. A last argument `x` on both splits the lists over three layers.
4. `WINDOWS=windows` with `zz_trips::zz_trips` prints trips, requests and blocks, cold and warm, over 1 and 3 layers.

`ph3` holds the two rules of the review that read more than before, by hand, in up to 12 orders (`ph3.names`; `r0` to `r11` are the first rule, `r100` on the second).
