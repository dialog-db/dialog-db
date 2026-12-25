# Round trips of whole syncs of a stack

Not for merging: the program that told a sync with a lost trip from one
without.

    RUST_MIN_STACK=67108864 cargo test -p dialog-soak --lib zz_syncs -- --nocapture | grep SYN

`syncs.rs` builds a space with notes and rules in a primary and its durable
layers, joins a cold replica, and counts five syncs in a row, the push
included. One line a sync:

    SYN <fetch-ahead>|<notes>-<layers>|<rules>|<writes a side>|<both sides wrote>|<held first>|<step>|<trips>|<requests>|<bytes>

`ops.rs` (`zz_ops`) counts a cold open, a commit, a push and one sync of each
kind, by layers and unrelated rules.
