# The count of round trips for #1419

`cargo test -p dialog-soak --test retraction_merge -- --nocapture` merges a
retraction naming a commit that wrote other values of 1, 10 and 100 cells, on
the primary and a layer, on demand and ahead, and prints trips by dependence
and blocks. Run it at two commits and compare the outputs with
`cmp.py` (or `cmp2.py`). This version has both sides retract the value.
