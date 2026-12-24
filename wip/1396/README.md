# Trip measurements for #1396

Not for merging. `rust/dialog-soak/tests/sweep.rs` reads a cold replica and prints a line for each read:
`ROW,entities,value,cardinality,how/fields,demand|ahead,rows,...,blocks,trips,warm microseconds`, or `STALL,...` for one that stops.

Run it on two commits and compare, from the repository root:

    ASK=1 FIELDS=2 TOTALS="1000 3000 10000" KINDS="mod natural text" HOW="concept rule first ten subscribe commit" \
      cargo test --release -p dialog-soak --test sweep -- --nocapture | grep '^ROW\|^STALL' > head.csv
    python3 wip/1396/compare_trips.py base.csv head.csv

`ASK` is the number asked for. `CONNS=6` limits the connections and answers each request after 50 ms, to find reads that stop.
`compare_stops.py` reads `st.csv`, lines of `b|h,connections,run,STALL,...` for the base and the head over several runs.
