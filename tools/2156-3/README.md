# The third review of #2156, at 599aabfaf

The programs are those of `tools/2156-2` (its README says how to run them), with two corrected:
`zz_second.rs` here (a branch that waits still waits after it pulls a migrated one, so it migrates
first) and `joined/zz_third.rs` there (a head is not always minted when another is set aside).

- `mutate.py <checkout>` gives each guard of this head a switch; `ZZ_OUT=<n>` takes guard n out.
- `mutant.py <binary> <n>` runs the tests of the migration with it out.
- `guards.txt` is what came of it. 37, 46, 47 and 53 are held by tests that run leaves out:
  `it_keeps_a_rule_0_5_stored_beside_another_body`, `it_fires_a_moved_rule_for_what_a_layer_received…`,
  `it_keeps_a_rule_installed_where_another_rules_moved_body…`,
  `it_installs_no_uninstalled_rule_from_a_body_without…`. 33 is held in `dialog-peer` by
  `it_moves_the_persona_in_the_migration_of_the_state`. 58 makes its test wait for ever; I ended it.
