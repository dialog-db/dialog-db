# Probes for #1082 and #1308, not to be merged

They are `.rs.txt` so that nothing builds them. To run one, copy it beside
`rust/dialog-repository/src/repository/branch/session.rs` as a test module
(the two `*_probe_1082` files into `rust/dialog-repository/tests/`) and name
the test. None of them was built again when they were put here.

- `zz_cost`: blocks and bytes read from `dialog.rule/derives` for one relation,
  over the count of rules (#1305, #1308). Prints `COST | …`.
- `zz_layouts`: the three layouts for the type of a derived relation (#1308).
- `zz_write`, `zz_read`: the same on the filesystem, over `ZZ_DIR`. `cc.sh`
  and `cg.sh` are how they were run under callgrind, with this machine's paths.
- `keyed_probe_1082`, `kinds_probe_1082`: what a keyed collection and each kind
  of read answer beside a rule for one entry's relation.
