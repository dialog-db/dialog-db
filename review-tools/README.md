# Programs from the review of #1229 (#1212)

Nothing here is part of a build. They go to
`rust/dialog-repository/src/repository/branch/`, with `#[cfg(test)] mod <name>;`
in `branch.rs`, except `rv.rs`: that is a module of `typed_recursion_tests.rs`
and lies in its directory, and needs `stored_earlier` in
`typed_recursion_tests/caused.rs` to be `pub(super)`. Build with
`cargo test -p dialog-repository --lib --no-run`.

- `rv.rs`: rules installed in random orders by several replicas, against a model
  of which ones are refused, set aside, and what the rest answers:
  `SEED=1 PROGRAMS=60 rv::random`. `python3 filt.py <log>` drops the lines that
  differ in the name of a number type only.
- `ef.rs`: an effect fires on exactly the rows that came to hold:
  `SEED=0 PROGRAMS=100 ef::random`, with `FS=1` on disk and `LAYER=1` in a layer.
  `ef::chain` times a cycle through many relations.
- `ch.rs`: how long a loop through many relations takes to read: `ch::loops`.
- `rt.rs`: round trips of commits and reads: `rt::trips`.

They were written on heads between 6be7d6418 and a24947dfe and may need a name
changed on a later one.
