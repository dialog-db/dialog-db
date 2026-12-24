# Two versions of the notation, held against each other

Used on #1540 and kept for #1141. Not for merging.

- `corpus.json.gz`: 19,572 texts of the repository, the fenced blocks of its documents and the string literals of its Rust files, each with where it is from. Many are no notation, which is meant: what is refused has to stay refused.
- `read_corpus.rs` reads, prints and checks each text, and writes its trees, refusals and the entities of its rules to `$ZZ/corp/$ZZOUT.jsonl`.
- `read_broken.rs` breaks the texts with neither `@` nor a comma, three ways each from a fixed seed (53,934 texts), and writes what the reader says to `$ZZ/corp/$ZZOUT-broken.jsonl`.
- `compare.py` compares the files of `ZZOUT=r8` with those of `ZZOUT=r8b`.
- `chain_of_refusals.rs` times `check` and `check_forms` on a chain of concepts whose first one is refused. On 890e3395 `check_forms` takes 2.8 s for 100 and 48.9 s for 400.

## To run

Put the corpus at `$ZZ/corp/corpus.json`. In a checkout of each version, copy the `.rs` files into `rust/dialog-notation/tests` and name them in `Cargo.toml` as `[[test]]`s, since `autotests` is off (before #1496 they need no naming). Then:

    ZZ=<dir> ZZOUT=r8 cargo test -p dialog-notation --test read_corpus --test read_broken
    ZZ=<dir> python3 compare.py

Two texts differ from run to run, `check.rs#56` and `check.rs#74`: the debug print of a `select` holds a hash map.

`unless_by_rows.rs` was used on #1508 and serves #1509: 18 bodies with an `unless`, a tied constant against the constant written in place, at 1, 15, 16 and 17 rows, in every form and live. On 55297bab2 3,360 of 25,920 answers are wrong.
