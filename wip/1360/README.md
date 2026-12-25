# The programs behind the tables of #1360

Not for merging, and not tidied. This is `perf/moved-window` with two test
programs and what they need: a delay for each fetch in
`dialog-repository/src/helpers.rs`, and two dev-dependencies.

**Round trips.** `trips.sh OUT [SIZE] [EVERY]` draws a window over a list on a
replica that fetches what it reads, over a link with a simulated clock.
Before each of 40 polls the window moves and a peer edits every message, or
every `EVERY`th. Each line has the trips and the blocks of one poll. A trip is
a fetch that waits for the answer of another one. Run it here and on the base,
with these same changes on it, then

    compare.py OUT_OF_THE_BASE OUT_OF_HERE

The movements: `one` between two places 1 row apart, `back` 100 apart, `tri`
round three, `walk` on by 3 each time, `rand` at random, `stray` two places and
then a new one.

**Time and rows.** `zz_jump` in `paging_tests.rs` walks a window of 50 down a
list and jumps back to the start:

    cargo test --release -p dialog-repository --lib paging_tests::zz_jump -- --nocapture

`SIZE` is the number of messages (10,000), `FAR` how far it walks. With
`EACH=1` the query does not name the window's entity: a poll over the keyed
list then takes longer the longer the list is, for the same rows. That is so
on integration alone.
