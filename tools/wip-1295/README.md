What a change of how concepts are typed does to the identities of rules and
to the answers of orders (#1295, #1120, #1355). Scratch, used for #1344.

`zz_c`, `zz_r` and `zz_t` in `rust/dialog-notation/tests` print one line for
each rule or question, starting with `$`. Run them on two revisions and
compare the lines:

    python3 tools/wip-1295/corpus.py /tmp/corpus
    CORPUS=/tmp/corpus cargo test -p dialog-notation --test zz_c -- --nocapture | grep '^\$'
    cargo test -p dialog-notation --test zz_r --test zz_t -- --nocapture | grep '^\$'

`zz_c` prints the identity of every rule of every document of the
repository's tests, `zz_r` and `zz_t` those of hand-written sets. With
`IDLOG=<file>` set, this branch's `check` also appends every rule it compiles
and its identity to that file, so a run of the whole suite gives them all.

`probe_reads.rs` and `unlike_probe.rs`, copied into the same `tests`
directory, answer each set of definitions in every order and print where two
orders differ (`@`, `PROBE`). `variant-a.patch` and `variant-b.patch` are the
two designs compared before #1344.
