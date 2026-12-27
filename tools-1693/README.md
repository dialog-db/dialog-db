# Random programs for #1693 (not to merge)

Written to review #1950. Each program is spelled three ways: `E`, entries of
one collection; `R`, the same rules over relations of their own, one for each
key; `P`, as `E` with the keys renamed and the premises shuffled. The three
have to answer alike. Four live queries on `E` are polled after every write and
compared with the same queries opened anew. Every second seed has rules with a
variable key, every third an absence, a third of them a many-valued collection.

## Run

The probes are not wired in, so that they go on any base. From the root of the
repository:

    cp tools-1693/zz_*.rs rust/dialog-notation/tests/
    printf '#[path = "zz_loops.rs"]\nmod zz_loops;\n#[path = "zz_trips.rs"]\nmod zz_trips;\n' >> rust/dialog-notation/tests/suite.rs
    export RUST_MIN_STACK=33554432 T=$PWD/tools-1693

    # programs of seeds 1000 to 1800
    python3 $T/generate.py 1000 1800 > /tmp/p
    ZL=/tmp/p cargo test -p dialog-notation --test suite zz_loops -- --nocapture > /tmp/o
    python3 $T/compare.py 1000 /tmp/o

    # the same rules in one document, in two orders, and the relations with
    # one rule left out, for programs that set one aside
    python3 $T/orders.py gen 2000 2400 > /tmp/p
    ZL=/tmp/p cargo test -p dialog-notation --test suite zz_loops -- --nocapture > /tmp/o
    python3 $T/orders.py compare 2000 /tmp/o

    # round trips of a replica holding no block, 20,000 facts; about ten
    # minutes for a file of rules in a debug build. ZB=1 turns reading ahead off.
    python3 $T/trip_rules.py /tmp
    ZR=/tmp/r.two ZT=/tmp/q.t cargo test -p dialog-notation --test suite zz_trips -- --nocapture

## Read the output

`compare.py` prints `<seed> <what differs> <tags>`; `LIVE` is a live query that
differs from a new one. Tags: `own`, a rule reads the entry it concludes; `var`,
a variable key; `q` and three digits, whether `E`, `R` and `P` set a rule aside.

- `E/P`, `E/whole`, `P/whole` and `LIVE` are always a bug.
- `E/R` is a bug where the tag has neither `own` nor `var`, or ends in `q000`.
  Otherwise it can be the verdict that differs: a rule that reads the entry it concludes is exempt
  as an entry and not as a relation, and a rule with a variable key is five
  rules as relations. Read those by hand.

## What #1950 gave at e51dc062e

No bug in the answers over seeds 0 to 900 and 1000 to 1800. Its base, d3837ccf0, answers wrongly
for seeds 1047, 1146, 1224, 1329, 1361, 1611 and 1799, which makes them a check
that a port still cures #1693.
