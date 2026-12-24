# The programs behind the measurements of #1383

Both run over the simulated network of `dialog-remote-fs` with a paused clock.
Set `RUST_MIN_STACK=33554432`.

- `cargo test -p dialog-soak --test first_page_cost -- --nocapture` reads the
  first 1 to 2,000 rows on a replica that holds nothing, and prints a line
  `P|rows|kind|share|ahead or demand|trips … requests …`. `ZZ_C` is the number of
  connections, `ZZ_N` the number of entities.
- `cargo test -p dialog-soak --test cold_programs -- --nocapture` runs 60 cold
  reads and commits, and says STALLED for one that never ends. `ZZ_C` as above,
  `ZZ_REP` the runs of each.
- `python3 tools/first_page_compare.py` compares `page-old.log` with
  `page-new.log`, the lines of two builds.

`COST_ONLY` names cells to run, separated by commas (`10|t|16th|ahead`), and
`COST_REP` how often. A busy machine moves the trips of a cell on both sides,
so compare builds in turns, and under the same load.
