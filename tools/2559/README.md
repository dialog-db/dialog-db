# What 0.5.1 stores of a collection's pick, and what the upgrade makes of it

1. On `v0.5.1`, copy `write_forms.rs` to `rust/dialog-query/examples/zz_forms.rs` and run
   `cargo run -p dialog-query --example zz_forms > stored.jsonl`.
2. On the checkout under review, copy `read_forms.rs` to the same path and run
   `cargo run -p dialog-query --example zz_forms < stored.jsonl`.

The first writes 2,646 rules: what `the` names (a relation, a dictionary, a
sequence, one listed, several) by `as` (none, a type, a list) by pick by layer
by place (a premise, with its key, a head, `unless`, a trigger, what an effect
asserts or retracts). 0.5.1 takes 1,568 of them. The second says of each whether
the upgrade's rewrite reads it, under which identity, or why not.

It says nothing of what a rule answers.
