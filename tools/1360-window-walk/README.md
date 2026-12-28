# Random walk of a live query's window (review of #2224)

`zz_window.rs` goes to `rust/dialog-repository/src/repository/branch/`, with
`#[cfg(test)] mod zz_window;` in `branch.rs`. It builds at c97c091bf and at its
base 25cbe3460. Not for the integration branch.

Rows, each poll against a fresh read:

    ZZ_OUT=w.jsonl ZZ_FROM=1000 ZZ_TO=1200 cargo test -p dialog-repository \
      --features integration-tests --lib zz_window::zz_window
    python3 rows.py w.jsonl

Trips of each poll on a replica that fetches what it reads:

    ZZ_TRIPS=head.jsonl ZZ_FROM=0 ZZ_TO=42 cargo test ... zz_window::zz_trips
    # the same on the base, into base.jsonl
    python3 trips.py <folder of the two>

The two rules that wait longer: cases `4/false/2` and `4/true/2`
(`ZZ_FROM=4 ZZ_TO=5 ZZ_TURNS=40`), `10/false/1` and `10/true/1`
(`ZZ_FROM=10 ZZ_TO=11 ZZ_TURNS=40`). A case is seed / fetched ahead / rule;
the rule stands in the line of turn 0. Sum `trips` over the turns after 0:
128 for 109, 116 for 109, 119 for 103, 115 for 103.
