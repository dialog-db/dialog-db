# Event bindings: what a page sends back

**Phase: Proposing.** The contract below is the coordinator's and the
tonk port worker's proposal, with changes argued where they are made.
Nothing is decided: the last section lists what is the maintainer's.

## Problem

A view binds events with `:on/<kind> (command field: term …)`. Today
each binding reaches the page whole, as a `Posted { kind, command,
fields }` on `HtmlNode::Element.events`. Each field is given as a
`Given`:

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
2. **Nothing ties a post to a node still on screen.** A click on a row
   that a frame already removed is applied like any other.
3. **Values round-trip through text.** A number literal arrives as
   `"3"` and an entity as its text, so the keeper has to parse them
   back. An absent row value and an empty-string literal are the same
   `""`.
4. **A path reads anything reachable from the event.** Nothing checks
   the steps when the view is defined (`markup.rs` `event`), and the
   `ui` policy looks only at the event's kind.
   `.view.localStorage.token` is `window.localStorage.token`.
   `.target.ownerDocument.cookie` is the page's cookie. Either one can
   be posted as a command field, written to the branch, and synced to
   whoever reads it. An author of a shared view can harvest what each
   viewer's page holds. The first test below pins this as it stands
   today.

## Approach: binding ids and a closed set of reads (wire version 3)

1. **Keeper to page.** An element's `events` become `Vec<Binding {
   kind, binding: u32, reads: Vec<Read>, prevent_default: bool }>`. The
   keeper issues `binding`, one id per node and event slot. `reads` is
   what the page reads off the event, from a closed set:
   - `Value`: the current target's `value`.
   - `Checked`: the current target's `checked`.
   - `Key`: the event's `key`.
   - `Form`: the current target's form's controls, as a map from name
     to string.
   - `Detail(steps)`: a path into `event.detail`, for a custom
     element's event.

   No command name, field name, row value or notation reaches the page
   through an event.
2. **Page to keeper.** One message, `Fired { binding, data }`. `data` is
   in the order of `reads`: JSON scalars, or a map for `Form`.
3. **Keeper.** It keeps, for each id of a node still placed, the
   binding as it stands: command, fields, and the row values given. On
   `Fired` it builds the command:
   - row values as they are now;
   - literals as `Value`s, so a number stays a number and an entity an
     entity;
   - an absent row value left out of the command, never as `""`;
   - event data as the page read it.

   An unknown or stale id is refused with an error the embedder can
   show. A refused post is never applied to another node.
4. **One code path.** The table and the build step live in
   `HtmlMount`, not in a host. Both hosts are given the same `Binding`s.
   `HtmlMount::fired(Fired) -> Result<Command, Refusal>` builds the
   command for either host. `BrowserHost`'s listener reads the `reads`
   and queues a `Fired`. The embedder drains that queue exactly as it
   drains `Fired` messages off a wire, and calls `fired` on each.

### Where this note departs from the proposal

- **Authors keep writing paths.** The definition maps each path to a
   `Read` and refuses any other:
   - `.target.value` and `.currentTarget.value` become `Value`;
   - `.target.checked` and `.currentTarget.checked` become `Checked`;
   - `.key` becomes `Key`;
   - `.detail…` becomes `Detail(steps)`;
   - `.currentTarget.form` becomes `Form`.

   No template changes unless it reads outside the set.

   The fixture `notebook-views.clj` reads
   `.currentTarget.dataset.subject` three times. That only reads back
   `?n`, which the view itself wrote into `data-subject`, so it becomes
   `subject: ?n`. The refusal says so.
- **Ids are kept across a `Set`.** A `Set` updates the entry and keeps
   the id; only a `Remove` ends one.
   - With ids replaced on every `Set`, which re-renders a row whenever
     any of its values move, a click that races a frame is refused for
     a change it did not depend on.
   - Kept ids build the command from the row as it is when the click
     lands. That can differ from what the person saw. Commands mostly
     name entities, which a re-render does not change, so this is the
     smaller cost. It is still the maintainer's call (below).
- **Two refusals, not one.**
   - `Stale`: an id a `Remove` ended. This is the ordinary race of a
     click and a frame, and an embedder may drop it quietly.
   - `Unknown`: an id never issued, which is a bug or a forged message.

   Neither is ever applied.
- **Event data is typed by the keeper, not by `HtmlMount`.**
   `HtmlMount` does not know a command field's declared type. Its
   `Command` holds row values and literals as `Value`s and event data as
   it came. Converting by the declared type needs the concept
   declarations, which `dialog-notation` has. Where that step lives is
   open (below).
- **`prevent_default` has no source.** The notation has no syntax for
   it. The smallest rule is `true` for `submit` and `false` for every
   other kind.

### What it does not close

`Value`, `Key`, `Form` and `Detail` are what the page says. In the
notebook fixture, `notebook: .detail.notebook` lets the custom element
choose the entity that `block/place` acts on. Binding ids stop a page
from inventing a command or swapping a row's values. They do not make
event data true. That stays the command's own authority check, as for
any input.

## Alternatives

- **B. Binding ids, with author paths left open.** No template changes.
  But reads stay unbounded, so item 4 stays open, and the page's
  applier has to walk arbitrary properties.
- **C. The page keeps `Posted`, and the keeper signs each one** (a MAC
  over the binding and the node), verifying it on return. The keeper
  holds no table. But the page still learns command names and row
  values. Item 3 stays unless `Given` is typed too, and a signed post
  for a removed row stays valid unless it is bound to a generation.
- **D. Type `Given` only:** `Literal(Value)` and `Absent`. This fixes
  item 3 and nothing else.

| | page learns command and row values | forged or stale post refused | types kept | path exfiltration closed | template change | keeper state |
|---|---|---|---|---|---|---|
| proposed (v3) | no | yes | yes | yes | paths outside the set | a table per placed node |
| B | no | yes | yes | no | none | a table per placed node |
| C | yes | forged yes, stale only with generations | only with D | no | none | a key |
| D | yes | no | yes | no | none | none |

Recommended: the proposed contract, with the departures above. It is
the only option that closes items 1 to 4 together.

## Should `dialog-html` ship the page-side applier?

Yes. The applier holds:
- the id-to-node table;
- `Create`, `Set`, `Place` and `Remove`;
- the property rules for form controls (focused or not, `checked` and
  `selected`);
- `moveBefore` with the focus and selection it gives back;
- listeners that read `reads` and post `Fired`;
- the version check.

The tonk port re-implemented these rules. They are subtle: CI's
Chromium 144 failure came from exactly the `moveBefore` and selection
rule.

Its form:
- **A wasm entry built from `BrowserHost`** (a `page` feature), driven
  by `WireOp`s instead of by `HtmlMount`. The rules then exist once,
  and the browser suite tests the code the page runs.
- **A plain JS module** of a few hundred lines would be smaller to
  load, but it holds a second copy of every rule. The same browser
  suite would then have to run against both copies.

Size is not measured yet. wasm-bindgen with the `web-sys` APIs these
use is likely tens of KB gzipped, against a few KB for JS. I recommend
the wasm entry, measured before the choice is final. JS only if the
measured size is over a budget the maintainer sets.

## Tests, first

Each one fails before the change.

- A path outside the closed set (`.view.localStorage.x`,
  `.target.ownerDocument.cookie`) is refused at definition. Today it is
  taken.
- A `Fired` for an id a `Remove` dropped is refused as `Stale`. An id
  never issued is refused as `Unknown`. Nothing is built either way.
- A `Set` keeps a node's ids, and the command is built from the row's
  new values.
- A literal survives as its `Value`: a number stays a number, an entity
  an entity.
- An absent row value is absent from the command, not `""`.
- One click through `BrowserHost` and through `WireHost` builds the
  identical `Command`.
- Policy: no v3 op's events carry a command name or a row value. Row
  values still reach the page in the attributes and text the view
  shows. That is drawing, by design, and the test says so.

## Left for the maintainer

1. The closed set, and refusing every other path. This breaks templates
   that read outside it, and the wire goes to version 3.
2. Ids across a `Set`: kept (recommended) or replaced.
3. Where `prevent_default` comes from.
4. Where event data is typed by the command field's declared type.
5. The applier's form: wasm or JS, and its size budget.
6. Compatibility. A v2 applier refuses a v3 stream whole, by the
   version check. The CHANGELOG entry needs a compatibility bullet.
