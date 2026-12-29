The program of the review of #2448 at 973b9dcda.

`zz_damage.rs` damages each file that holds a block or a blob, one at a time, in seven shapes, and
says what the replica answers, writes and sends then. It goes to
`dialog-repository/src/stack/separate_stores_tests/power_cut_tests/`, with `mod zz_damage;` at the
end of `power_cut_tests.rs`. Run the library tests of `dialog-repository` named `zz_each_file` with
`--nocapture` and `RUST_MIN_STACK=67108864`; the rows are the lines with `ZZ`.

`zz_each_file_to_a_second_remote` says nothing: the second remote is one more address of the first,
so its push sends nothing.
