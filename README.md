# Tonk's `core`, `issue` and `tasks` in the 0.6 notation

Work for #2085, not for landing. The source is tonk's
`rust/tonk-core/assets/library/{core,issue,tasks}.yaml` at 1d7b904, without
their views, events and elements.

- `library/`: the port. The three files are checked and applied as one document,
  `core.clj` first.
- `facts/`: programs over it. `+` writes, `>` prints rows, `live` keeps a select.
- `one.py`: puts the library and a file of facts into one script for `probe.rs`.
- `probe.rs`: goes into `rust/dialog-notation/examples/`, with the features
  and dev-dependencies it names.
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

Not done yet: the same facts read through the YAML definitions, so nothing here
says the port answers as tonk does. `; GAP:` in the files marks what has no
spelling or is known to answer otherwise.
