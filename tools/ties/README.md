# Review of #2456: random rules of two or three writes

`rust/dialog-query/tests/zz_ties.rs`:

    SEEDS=1000000 LIST=out.txt cargo test -p dialog-query --test zz_ties it_makes -- --nocapture
    cargo test -p dialog-query --test zz_ties it_says -- --nocapture
    STORED=rules.txt cargo test -p dialog-query --test zz_ties it_reads -- --nocapture

The bodies have optional reads, `==` between variables and with constants,
`coalesce`, `math/sum`, `type` and `unless`. A rule that is taken and cannot
make a head is shrunk and printed. `LIST` writes which seeds are taken, so that
two versions can be compared: `seeds-before.txt` is integration, and
`seeds-after.txt` is 093a3955b. `stored.txt` has what the rules of
`wip/2391-stores` decode to, which is the same on both.
