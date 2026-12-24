What telling an author which retracted facts were not stored costs (#1137).

Two scratch scenarios of `dialog-perf`: `tmp-take` retracts 100 facts, half of
them stored, on an open replica; `tmp-cold` retracts one from a replica that
holds nothing locally (an even size retracts a stored fact, an odd one a fact
that is not). With `TELL` set in the environment the commit tells which were
stored; without it, it does not.

    cargo build --release -p dialog-perf --bin perf
    ./target/release/perf sweep --out-dir plain --only tmp-take
    TELL=1 ./target/release/perf sweep --out-dir told --only tmp-take

Compare `counters` of the two reports. The change measured is an early form of
what landed with #1433.
