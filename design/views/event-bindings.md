# Event bindings: what a page sends back

**Phase: Deciding.** The maintainer decided the form of the mapping
(§1). The coordinator's rulings are recorded below as theirs, and the
maintainer can overturn each one; the last section lists what is open. The closed set of reads is built
(`readable` in `view/markup.rs`); the rest is not.

The maintainer's direction: "View template should contain mapping from
event to fields of the concept it needs to build which it can then build
and dispatch. Check how tonk does it, I expect something similar."

## Problem

A view binds events with `:on/<kind> (command field: term …)`. Before
this work, each binding reached the page whole, as a `Posted { kind,
command, fields }` on `HtmlNode::Element.events`. Each field was given
as a `Given`:

- `Value(v)`: a row value.
- `Written(text)`: a literal, printed as notation text
  (`Input::Value(v)` becomes `v.to_string()`, in `tree.rs` and in
  `dialog_html::local`). An unbound row variable also becomes
  `Written("")`.
- `Path(steps)`: a property chain the page reads off the DOM event.

No message goes from the page back to the keeper. The embedder turns a
DOM event into a command and sends it wherever it likes. With
`WireHost`, the page is another program; with `BrowserHost`, the
bindings go to the embedder's callback in the same program.

What follows from that:

1. **The page holds the command and the row's values, and is trusted to
   send them back.** Over a wire, the keeper cannot tell whether a
   command it receives is one it issued, or whether the values are the
   ones it drew.
2. **Nothing ties a post to a node still on screen.**
3. **Values round-trip through text.** A number literal arrives as
   `"3"`. An absent row value and an empty-string literal are the same
   `""`.
4. **A path read anything reachable from the event.** That included
   `.view.localStorage.token` (the page's window) and
   `.target.ownerDocument.cookie`. Either could be posted as a command
   field, written and synced, so a shared view's author could harvest
   what each viewer's page holds. **Fixed:** a path is now one of a
   closed set, checked when the view is defined (below). Tonk's own
   property source reads segments verbatim and has the same hole.

## How tonk does it

Tonk (main, `rust/tonk-template/src/event.rs`,
`rust/tonk-display/src/events.rs`) declares events apart from
templates. An `event!:` declaration is named and reusable: `on/click`,
`on/click-once`, `on/submit`, `on/change`, `on/toggle`, and ones of a
library's own. It carries:

- the platform event `type`;
- `prevent-default` and `stop-propagation`;
- a `where:` map from each command field's name to a source:
  - `{field}`: a field of the enclosing row, `{this}` its subject;
  - `.a.b.c`: a property of the live event;
  - a quoted literal;
  - a bare entity reference.

A template then writes only `on:click=command`. Lowering checks
completeness: a required command field with no source is a diagnostic,
and so is an unknown field.

Tonk's reasons:
- The command stays domain-shaped, with no DOM paths in it.
- The platform difference has one home: a terminal declares its own
  `on/activate` against the same command.
- Completeness is checked once.

## Approach

### 1. Where the mapping is written: a named event declaration (decided)

**Decided by the maintainer, 2026-12-02:** "I think reusable events
concepts make sense to me". The notation gains a named event
declaration, as tonk's `event!:` is. A template binds an event by
naming the declaration and the command.

**The form.** An event is declared like a concept: a head that names it
and the display it is for, then what it reads.

```clojure
; Submitting the add-item form: the title is the form's named control.
(event (on/add-item display: :html type: "submit" prevent-default: true)
  (reads title: .currentTarget.elements.title.value))

; The terminal's own, against the same command.
(event (on/add-item display: :tui type: "activate")
  (reads title: .value))
```

- **The head.**
  - The event's name, `on/<name>`.
  - `display:`, the renderer it is for.
  - `type:`, the platform event. It defaults to `<name>`.
  - `prevent-default:` and `stop-propagation:`, each `false` unless
    said.
- **`(reads field: path …)`** maps command fields to what the platform
  gives. It holds paths only, read under the display's policy (§2).
- **Resolution.** A declaration is stored and resolved like the others,
  by its name and the display of the template that names it. Two
  declarations of one name for two displays are two declarations: the
  renderer's display picks exactly one, so it is never a union. A name
  with no declaration for the template's display is refused at
  definition.

**The binding.** A template keeps today's spelling, with the attribute
naming the event and the value naming the command:

```clojure
[:form {:on/add-item (todo/add list: ?l)} …]
```

The binding's terms give only what the row and the view know: row
variables and literals. The declaration's `reads` give what the event
knows. A field that has a source in both places is refused. Together
they must give every required field of the command and no unknown one,
the check `expand/query.rs` `events` already makes, extended by the
declaration's `reads`. An optional command field may have no source: as
in tonk, the command is built without it.

This split is a departure from tonk. Tonk's `where:` also maps `{field}`
to a field of the enclosing row, which only works because tonk's rows
have fixed field names. A notation row's variables are named by each
view's author, so a reusable declaration cannot name them. The view
names them at the binding.

**Does the inline form stay?** Recommended: no. The coordinator leans
the same way: one way, the named one. The inline form
`:on/click (cmd field: .detail.x)` would be sugar for an anonymous
declaration of the template's display. It does not cost nothing:
- **DOM paths come back into templates**, so a template is no longer
  domain-shaped. That is the property named declarations exist for.
- **The closed set is checked in two places**, in templates and in
  declarations.
- **A reader has two forms to learn for one thing.**

What the named form costs: a library binds `on/click` without writing
an `(event (on/click display: :html))` of its own. So the displays ship
plain declarations in a prelude: `on/click`, `on/change`, `on/input`,
`on/submit` (`prevent-default: true`), and `on/toggle`, each with no
`reads`. A binding with no event data names one of those.

**The closed set inside a declaration.** A declaration's paths are read
under the policy of its `display:`. HTML's is the set in §2. A terminal
declares its own, and the terminal's renderer gives its policy, as it
gives the markup's (`view::policy`). The check moves from the template
(`readable` in `markup.rs`, built) to the declaration, unchanged.

**What changes in the fixtures.** In the notebook view, `:on/blockedit
(block/edit subject: ?n source: .detail.source notebook:
.detail.notebook)` becomes a declaration and a binding:
- the declaration: `(event (on/blockedit display: :html)
  (reads source: .detail.source notebook: .detail.notebook))`;
- the binding: `:on/blockedit (block/edit subject: ?n)`.

**On the wire (§4)** nothing changes. A `Binding` carries the
declaration's `type`, options and reads. The keeper builds the command
from the binding's row values and literals, and from the declaration's
reads filled by `Fired`.

### 2. What a path may read: a closed set (built)

A field reads one of:
- `.target.value`, `.currentTarget.value`;
- `.target.checked`, `.currentTarget.checked`;
- `.key`;
- `.timeStamp`: tonk uses it as a per-event nonce, so two identical
  clicks mint distinct entities;
- `.submitter.value`: which button submitted a form;
- `.currentTarget.elements.<name>.value`: a form's named control;
- `.detail` and any path under it: a custom element's event.

Any other path is refused at definition, naming the set. The set covers
every read in tonk's libraries (the coordinator's count on tonk main:
`.detail.*` about 30, `.timeStamp` 6, `.currentTarget.value` 3,
`.currentTarget.elements.<name>.value` 2, `.submitter.value` 1). The
exception is `.currentTarget.dataset.<name>` (6 uses), refused with
what to write instead:
- where the view wrote `data-<name>`, say the row's variable it wrote
  there (`subject: ?n`);
- where the element sets it itself, have the element carry the value in
  its event's `detail`. The notebook fixture's draft notebook is that
  case.

A bare `.`, the event itself, is refused.

### 3. Completeness at definition (checked today)

`expand/query.rs` `events` refuses, when the view is defined:
- a binding whose command is not declared;
- one that gives a different set of fields than the command declares.

Every field is required, and none other is taken. Tonk's check is the
same, except that it knows optional command fields.

Not checked today: a literal's or a read's type against the field's
declared type. A literal can be checked at definition. An event read
can only be checked when it arrives (§5).

### 4. Who builds the command: the keeper (the one place we differ from tonk)

In tonk the page builds the assertion from the declaration and posts
it. Here the view is kept in a worker and the page only applies ops. So
the keeper builds, and the page only reads:

1. **Keeper to page.** An element's `events` become `Vec<Binding {
   kind, binding: u32, reads: Vec<Read>, prevent_default, stop_propagation
   }>`. `binding` is an id per node and event slot. `reads` holds the
   §2 set as values:
   - `Value`, `Checked`, `Key`, `Time`;
   - `Submitter`;
   - `Control(name)`;
   - `Detail(steps)`.

   No command name, field name, row value or notation reaches the page
   through an event.
2. **Page to keeper.** One message, `Fired { binding, data }`. `data` is
   in the order of `reads`, as JSON scalars.
3. **Keeper.** `HtmlMount` keeps, for each id of a placed node, the
   binding as it stands. `HtmlMount::fired` builds the `Command`:
   - row values as they are now;
   - literals as `Value`s, so a number stays a number and an entity an
     entity;
   - an absent row value left out, never `""`;
   - event data as it came.
4. **One code path.** `BrowserHost`'s listener reads the `reads` and
   queues a `Fired`. The embedder drains that queue as it drains a
   wire, and calls `fired` on each.

Why we differ: over a wire, a page that builds the command must be
given the command and the row's values, and must be trusted to send
them back unaltered. Problems 1 to 3 are that trust. The maintainer can
overrule this knowingly. If the page builds, the closed set (§2) still
holds, and problems 1 to 3 come back.

### 5. Rulings recorded (the coordinator's)

- **Ids are kept across a `Set`** and updated in place; only a `Remove`
  ends one. A click that races a re-render is then not refused.
  - The cost: the command is built from the row as it is when the
    click lands, which may differ from what the person saw.
  - A test pins this so it is deliberate.
- **Two refusals:**
  - `Stale`: an id a `Remove` ended. This is the ordinary race of a
    click and a frame, and an embedder may drop it quietly.
  - `Unknown`: an id never issued.

  Neither is ever applied.
- **Typing event data by the field's declared type** is a step in
  `dialog-notation`. The embedder calls it on the `Command` that
  `fired` returns, beside whatever evaluates the command. A value that
  does not convert is refused, naming the field; a non-numeric string
  for a number field is refused, not taken as zero.
- **The applier:** a wasm entry built from `BrowserHost`, behind a
  `page` feature. Its gzipped size is measured before anything depends
  on it, against the weight of a plain JS applier of the same rules.
- **Wire version 3**, with a CHANGELOG entry and its compatibility
  bullet. A v2 applier refuses a v3 stream whole, by the version check.

### What it does not close

`Value`, `Key`, `Control` and `Detail` are what the page says. In the
notebook fixture, `notebook: .detail.notebook` lets the custom element
choose the entity that `block/place` acts on. Binding ids stop a page
from inventing a command or swapping a row's values. They do not make
event data true. That stays the command's own authority check, as for
any input. `.detail` is open under it because it is the custom
element's word, as trusted as the page's scripts.

## Alternatives

- **B. Binding ids, with author paths left open.** This leaves
  problem 4 open.
- **C. The page keeps `Posted`, and the keeper signs each one.** The
  page still learns command names and row values.
- **D. Type `Given` only.** This fixes problem 3 alone.
- **E. Tonk's split: the page builds from the mapping.** This leaves
  problems 1 to 3 open over a wire.

| | page learns command and row values | forged or stale post refused | types kept | path exfiltration closed |
|---|---|---|---|---|
| proposed (v3) | no | yes | yes | yes (built) |
| B | no | yes | yes | no |
| C | yes | forged yes, stale only with generations | only with D | no |
| D | yes | no | yes | no |
| E | yes | no | yes | with §2 |

The mapping's form is no longer among the alternatives: the maintainer decided it (§1).

## Tests, in order

1. Built: a path outside the set (`.view.localStorage.token`,
   `.target.ownerDocument.cookie`, a bare `.`, a dataset read) is
   refused at definition (`it_refuses_an_event_path_that_reaches_past_the_event`).
2. A `Fired` for an id a `Remove` dropped is refused as `Stale`, and one
   never issued as `Unknown`. Nothing is built either way.
3. A `Set` keeps a node's ids. A row value the command uses that
   changes between draw and click is carried new: the cost of kept ids,
   pinned.
4. A literal survives as its `Value`: a number stays a number, an
   entity an entity.
5. An absent row value is absent from the command, not `""`.
6. One click through `BrowserHost` and through `WireHost` builds the
   identical `Command`.
7. Policy: no v3 op's events carry a command name or a row value. Row
   values still reach the page in the attributes and text the view
   shows, by design, and the test says so.
8. Typing: a read that does not convert to the field's declared type is
   refused, naming the field.
9. Event options: `prevent-default` and `stop-propagation` reach the
   listener from the declaration.
10. A binding naming an event with no declaration for its display is
    refused. So is one that gives a field both the binding and the
    declaration give, or that leaves a required field without a source.
    An optional field with no source is left out of the command.

## Left for the maintainer

1. The event declaration's syntax (§1), and whether the inline form goes
   (recommended).
2. The keeper builds (recommended) or the page builds, as tonk does.
3. The rulings above: kept ids, two refusals, where typing lives, the
   applier's form and its size budget, wire version 3.
