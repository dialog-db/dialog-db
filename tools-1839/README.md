Probe of #1839 at b7588b3b9. As `wip/tools-1839`, which is of 8036a84c0, with `SKIPPED` added:
a rule that needs a command, woken while none is given, in random commits that end before the mark,
against the same commits run through. 150 programs of six commits for each of five kinds of rule.
A sixth kind (an effect that fires on a relation it reads under `unless`) is refused as a rule.

    cargo test -p dialog-repository --lib -- tests::owed::probe zz_ --nocapture --test-threads 1
