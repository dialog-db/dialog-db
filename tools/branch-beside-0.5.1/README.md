# May 0.6 convert a space on a branch of its own while 0.5.1 goes on using it?

A trial, not for landing. `rust/dialog-remote-fs/tests/zz_branch.rs` is one program
for both releases; `zz_branch-0.5.1.rs` is the same for `v0.5.1`, where `Cardinality`
is `Pick`. Both need `dialog-query` among the crate's dev-dependencies. Build each with
`cargo test -p dialog-remote-fs --test zz_branch --no-run`, name the two programs
`b5.bin` and `b6.bin`, and pass one store between them:

    ./play.sh DIR "b5:make b6:branch b5:sync"            # 0.5.1 can't open the space
    CURE=1 ./play.sh DIR "b5:make b6:branch b5:sync"     # it can

After each step it lists the files that changed. `CURE` is the trial in `registry.rs`
and `commit.rs`: a commit to the registry keeps the format level of the head before it.
The trial does it with a global flag; a real change would not.
