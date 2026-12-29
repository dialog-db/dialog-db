# Tonk's library in the 0.6 notation

Work for #2085, not for landing. The source is tonk's
`rust/tonk-core/assets/library/` at 1d7b904, every file.

- `library/`: the port. The three files are checked and applied as one document,
  `core.clj` first.
  `views.clj` is read after them. Each of the others is read after `core.clj`
  alone. `"@include ./x/y.js"` is the text of that file of tonk's library, put in
  by `compare/embed.py FILE.clj DIR`. `table.clj` and `notebook.clj` are
  `rust/dialog-notation/tests/fixtures/` with tonk's own names.
- `facts/`: programs over it. `+` writes, `>` prints rows, `live` keeps a select.
- `one.py`: puts the library and a file of facts into one script for `probe.rs`.
- `listed.txt`: the hyphenated attributes tonk's own elements take, an element and
  its attributes a line. A page gives them to its policy (`Html::listing`);
  without them the check refuses the views that write them.
- `probe.rs`: goes, with `listed.txt`, into `rust/dialog-notation/examples/`, with the features
  and dev-dependencies it names.
- `log.rs`: another example, the command log with providers
  (`--example log -- FILE`, the library as one line).
- `presence.rs`: another example, `space/presence` over two replicas
  (`--example presence -- 12 40`).

```
python3 one.py all library/core.clj library/issue.clj library/tasks.clj -- facts/core.txt > all.txt
cargo run -p dialog-notation --all-features --example probe -- all.txt all
```

Run on the branch of #2342 at c24a0a85a (native, volatile storage). Three lines of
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
names of the two. `layered.py` writes each fact where the library reads it, in
the session or the channel, so the library is compared as it stands.

`compare/rules*.yaml` and `facts/rules.txt` are the same facts and commands for
the rules, compared by eye.

The YAML side was read by tonk's `wip/dialog-0.6-trial` at 5d6ef2e. `; GAP:` in
the files marks what has no spelling or is known to answer otherwise.

`draw.rs` draws the views of a file of forms, one a line; `compare/drawgen.py`
writes its facts and draws, and `compare/drawcmp.py` compares the elements with
those of `tonk render`, run by a wrapper `$TONK_DIR/tk/t.sh`.

`compare/elcmp.py` compares the methods, getters, setters and defaults of an
element with the YAML's, text by text. `compare/gen.py` writes one list of
`table` and `notebook` commands both ways. The YAML's have to be sent a document
at a time: in one document they are one commit, and a rule sees none of the
others.

## profile

`profile.clj` (concepts, commands, rules, routes), `profile-views.clj` with
`profile-views.css`, and `profile-elements.clj` with one file for each text of an
element under `profile/`. `core-elements.clj` and `core/` hold core's five
elements in the same form. An include, `"@include ./…"`, stands for the file's
text (`compare/embed.py`).

`compare/draftp.py` and `handp.py` drafted the first, `viewp.py` the views and
`elemp.py` the elements; `cmpp.py`, `cmpp2.py` and `drawp.py` compare rows and
pages with tonk's own CLI. They are how this was made, not a converter to keep.

## The languages

`tonk-code/build.mjs` is tonk's rust/tonk-code/scripts/build.mjs, changed to
write the notation: `library/language/*.clj` and the part of `code-editor.clj`
between its two GENERATED lines. The JavaScript beside them is tonk's, not
copied here; the script writes the same bytes.
