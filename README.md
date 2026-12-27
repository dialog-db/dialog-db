# Tonk's `core`, `issue` and `tasks` in the 0.6 notation

Work for #2085, not for landing. The source is tonk's
`rust/tonk-core/assets/library/{core,issue,tasks}.yaml` at 1d7b904, without
their views, events and elements.

- `library/`: the port. The three files are checked and applied as one document,
  `core.clj` first.
  `views.clj` is read after them.
- `facts/`: programs over it. `+` writes, `>` prints rows, `live` keeps a select.
- `one.py`: puts the library and a file of facts into one script for `probe.rs`.
- `probe.rs`: goes into `rust/dialog-notation/examples/`, with the features
  and dev-dependencies it names.
- `log.rs`: another example, the command log with providers
  (`--example log -- FILE`, the library as one line).
- `presence.rs`: another example, `space/presence` over two replicas
  (`--example presence -- 12 40`).

```
python3 one.py all library/core.clj library/issue.clj library/tasks.clj -- facts/core.txt > all.txt
cargo run -p dialog-notation --all-features --example probe -- all.txt all
```

Run on integration at 09607a660 (native, volatile storage). Three lines of
`facts/commands.txt` are refused on purpose or by a mistake in the probe line:
the write under `dialog.command/failed`, the one under `dialog.x/y`, and the
`raw` line after them.

## The comparison with the YAML

`compare/cmp.py` writes one set of facts for every concept of `core.yaml`, once
as YAML (`cmp0.yaml`, `cmp1.yaml`) and once in the notation (`cmp0.txt`,
`cmp1.txt`), with the queries (`cmpq.txt`): an entity with every field, one for
each field left out, and one for each field written twice. `cmp2.py` compares the
rows: the YAML's from `tonk query NAME --json`, kept in
`compare/yaml-out/rows.json`, with those `probe` prints. `names.json` ties the
names of the two.

`compare/rules*.yaml` and `facts/rules.txt` are the same facts and commands for
the rules, compared by eye.

The YAML side was read by tonk's `wip/dialog-0.6-trial` at 5d6ef2e. `; GAP:` in
the files marks what has no spelling or is known to answer otherwise.

`draw.rs` draws the views of a file of forms, one a line; `compare/drawgen.py`
writes its facts and draws, and `compare/drawcmp.py` compares the elements with
those of `tonk render`, run by a wrapper `$TONK_DIR/tk/t.sh`.
