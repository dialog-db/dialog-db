# A key that says it is no text (#2712, #2720)

None is to be merged.

- `zz_refuse.rs`: put it in `rust/dialog-repository/tests`, and run it with
  `--features helpers --test zz_refuse -- --nocapture`. `zz_each` does each
  action on a fresh branch that holds such a rule or effect, and says which
  panics.
- `zz_key.rs`: a key of each type in every spelling, compiled, written out and
  read back. In `rust/dialog-query/tests`, with `crate::` as `dialog_query::`.
- The random rules are `first-compile/zz_heads.rs`, `SEED=1 COUNT=600000`.
- `pulled.patch`: the same on replicas that pulled the rule, views too. It is
  for `rust/dialog-notation/tests/synced_views.rs`, test `zz_a_peers_typed_key`.
