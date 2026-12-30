# 3,000 random programs, stored by 0.5.1 and read by 0.6

The comparison behind #2562. Each program has facts and a few rules that
conclude entries of one dictionary.

- `programs.json.stored.gz`: the programs, with the facts 0.5.1 stored for each
  rule it took. It took all rules of 1,116.
- `rows-0.5.1.txt.gz`: what 0.5.1 answered. The first column after the number
  has a `.` for a rule taken, `s` for one refused at the commit and `c` for one
  refused when compiled.
- `rows-integration-646161997.txt.gz`: what integration answered on 29 December,
  before #2570.
- `lost.txt`: the programs of #2562 that lose a row a rule derived.
- `on_0.5.1.rs`, `on_0.6.rs`: the tests that stored them and read them.
- `compare.py BEFORE AFTER`: each row that 0.5.1 and BEFORE give and AFTER does
  not. AFTER and BEFORE are logs of `on_0.6.rs`, or one of the files here.

To read them on a version of 0.6 (before #2156, put `upgrade_rules().perform(&env).await?` for `migrate().perform(&env).await?.rules`):

    gunzip -c programs.json.stored.gz > /tmp/prog.json.stored
    cp on_0.6.rs rust/dialog-repository/src/repository/branch/zz_random_tests.rs
    printf '\n#[cfg(test)]\nmod zz_random_tests;\n' >> rust/dialog-repository/src/repository/branch.rs
    ZZ_PROG=/tmp/prog.json cargo test -p dialog-repository --lib -- zz_random_stored --nocapture > after.log

It asks one key at a time (`a`, `b`, `c`), never the whole collection, and the
rules are installed in one order. It says rows, not which rule is set aside. A
row can also be gone because two values of one age compete, and either may show:
16 of the 43 programs that lose a right row are of that kind and are not in
`lost.txt`.
