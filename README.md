# Tonk's library in the 0.6 notation

Work for #2085, not for landing. The source is tonk's
`rust/tonk-core/assets/library/` at 1d7b904, every file.

- `library/`: the port. The three files are checked and applied as one document,
  `core.clj` first.
  `views.clj` is read after them. Each of the others is read after `core.clj`
  alone. `"@include ./x/y.js"` is the text of that file, put in by
  `compare/embed.py FILE.clj library TONKS_LIBRARY`: this directory's where it
  has one, tonk's otherwise. `table.clj` and `notebook.clj` are
  `rust/dialog-notation/tests/fixtures/` with tonk's own names.
- `facts/`: programs over it. `+` writes, `>` prints rows, `live` keeps a select.
- `one.py`: puts the library and a file of facts into one script for `probe.rs`.
- `listed.txt`: the hyphenated attributes tonk's own elements take, an element and
  its attributes a line. A page gives them to its policy (`Html::listing`);
  without them the check refuses the views that write them.
  Those with no attribute are there too: with `Html::owning(["tonk-", "ui-", "wa-"])`
  an element that is neither listed nor named so is a person's own.
- `probe.rs`: goes, with `listed.txt`, into `rust/dialog-notation/examples/`, with the features
  and dev-dependencies it names.
- `log.rs`: another example, the command log with providers
  (`--example log -- FILE`, the library as one line).
- `channel.rs`: another example, the command log of the port beside the YAML's
  on one branch, and what each concept of the channel holds in the turn, copied
  into the session by a rule on each side. `compare/channel.py YAML OUT.json
  OUT.clj` writes what it reads (`--example channel -- library/core.clj OUT.json
  OUT.clj`).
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

`compare/viewnames.py` holds every view to the name tonk finds it by: the full name
of the concept it shows, its slash a dot, then `.view/` and the facet. Three of the
domains (a person's label, table, notebook) show no concept of one name.

`compare/pages.py` holds what a page names to what the library has: every route's
concept has the view `ui`, and so has what `id:tonk/space` first points to, a space's
home; and every `tonk-display` whose concept and facet are constants names a view
that is there.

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

## Where the files go in tonk

All of `library/` goes to `rust/tonk-core/assets/library/`, each file under the
same path, the `.clj` files in place of the `.yaml` of the same name. Trunk copies
that directory whole and serves it at `/library/`.

- **Styles.** No view carries one. `views.css` and `profile-views.css` are linked in
  `rust/tonk-ui/index.html` after `gooey/tonk-look.css`, with
  `data-tonk-guest-css` as the others there have, so that a space's page gets them
  too (`tonk-portal/src/bridge.rs`). `gooey/in-browser/hub.css`, which the page
  does not link today, goes before `profile-views.css`; the two INCLUDE lines in
  that file stand for these two and go.
  A style came with its view and is now on every page: the hub's variables
  (`--page`, `--ink`, …) are therefore under `:root:has(.tonk-hub)`, since
  `tonk-ui/styles.css` has most of the names too. `hub.css` has rules for
  `::view-transition` that no class narrows.
- **Elements.** They stay facts of the library, `tonk:element/…`, their texts put
  in from `core/`, `profile/`, `tree-inspector/` and the rest as the library is
  loaded, which is what `!include/text` does in the YAML.
- **Twenty scripts differ from tonk's.** `tree-inspector/send.js` and
  `version-control/detail.js` send their events from the row of the entity they
  mean (#2107). `compare/browser/rows.cjs TONKS_LIBRARY` runs both in a browser.
  `account-settings/refresh.js`, `hub-collection/connected.js`,
  `hub-collection/transfers.js` and `hub-discover/list-retry.js` find or make a
  `tonk-display` by its `model`, which is the concept's name here
  (`xyz.tonk.account/linking`), so they ask for that name, as the styles do.
  Twelve send a command by its name and record, `window.tonk.invoke(':space/create',
  {…})`, where tonk's build a `transient` concept by hand: those that create, rename,
  remove, publish, sync, invite, expel, resend and grant, and the palette's `run.js`
  and `update.js`. `space-links/load.js` and `views.js` list the pages of a space from
  `dialog.rule/derives`, which names each view a rule derives. The statuses they read
  are declared beside their commands in `profile.clj`.
- **Commands of the worker's that the YAML never declared** are here:
  `:agent/grant-access`, `:tonk/enable-sync`, `:space/new-agent-invite`,
  `:tonk/send-email-invitation` and `:tonk/personal-invite`.
- **Three elements are new facts**: `agent-invite-controls`, `agent-prompt` and
  `blob-media` (`core-elements.clj`). The YAML defines them in scripts inside the
  views, under names starting with `tonk-`, which the page never looks up.

## The languages

`tonk-code/build.mjs` is tonk's rust/tonk-code/scripts/build.mjs, changed to
write the notation: `library/language/*.clj` and the part of `code-editor.clj`
between its two GENERATED lines. The JavaScript beside them is tonk's, not
copied here; the script writes the same bytes.
