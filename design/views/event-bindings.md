# Event bindings: what a page sends back

**Phase: Deciding.** The maintainer decided the form of the mapping
(§1): inline. The event key's spelling (§1a) is his lean, not final. The coordinator's rulings are recorded below as theirs, and the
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

### 1. Where the mapping is written: inline, in the template (decided)

The maintainer, in order, on 2026-12-02 (via the coordinator):

1. "I think reusable events concepts make sense to me." This note then
   designed a named event declaration.
2. Having seen the inline form and two named variants side by side: "I
   think inline version reads better to me although I would not go with
   :on/edit :on/change and instead use whichever spelling hiccup uses. I
   don't like :post though, if anything I'd call it :assert."

So the second stands. The binding is written inline on the element,
paths included, and checked against the closed set (§2) when the view is
defined, as built. A binding with options wraps the command under
`:assert`:

```clojure
[:form {EVENT-KEY {:assert (todo/add list: ?l title: .currentTarget.elements.title.value)
                   :prevent-default true}}
  …]
[:button {EVENT-KEY (todo/toggle todo: ?t)} "Done"]
```

The bare command form stays wherever there are no options. `EVENT-KEY`
is the spelling of §1a.

**Named, reusable declarations are not built.** They remain a possible
later sugar. A named declaration would be notation that expands into
the inline binding, so it would change neither the analysis nor the
wire. If it comes, its open question is which side names the event's
data:
- N1: the declaration maps reads onto command fields;
- N2: the declaration names what the event gives, and the binding maps
  those names to fields.

N1 makes every command bound to one declaration share field names. N2
needs a spelling for an event's name inside a binding, and the same
names in every display's declaration.

### 1a. The event key's spelling (the maintainer's lean, not final)

"Whichever spelling hiccup uses" covers three conventions:
- **Plain Hiccup** writes attributes as given: `:onclick "alert(1)"` is
  the HTML handler attribute, a string of script.
- **Reagent** writes `:on-click` with a function.
- **Replicant** writes `:on {:click data}`, the handler given as data a
  dispatcher interprets. That is what ours is.

**The candidate: `:onclick`.** The maintainer's lean (2026-12-02, not
final): there is no reason for `:on-click` over `:onclick`. The policy
need not refuse every `on…` name, only take the form we define. And
nesting under `:on` buys nothing.
- The event's name is what follows `on`: `:onclick` binds `click`, and
  `:onchange` binds `change`.
- The value must be a binding written in the template: a command form,
  or the `{:assert … }` map. It is never a string and never a variable,
  and this is checked at definition. A string value is refused as a
  handler, as today.
- The page applier never sets an `on…` attribute. A binding goes to the
  page as a `Binding` alone (§4). A test pins that no op sets an
  attribute whose name starts with `on`.
- A custom event is named the same way, run together:
  `:onblockedit`, `:onchat-scroll`. Its name is everything after `on`,
  hyphens included.

**What is given up against `:on-click`.** With `:onclick`, the
recognised spelling *is* the HTML handler attribute. A bug that let a
binding through as an attribute, a reader or applier path that forgot
to take it out, would put the binding's printed text into `onclick`,
which the page runs as script. With `:on-click`, the same bug writes an
inert attribute, since no browser reads `on-click`. The safeguards are
the two refusals above: no string or variable values at definition,
and no `on…` attribute ever set by the applier. They have to hold,
because the spelling no longer fails safe.

**`:on {:click …}`:** one key per element, with the events nested
under it. The reader takes one map, and the policy has one name to
special-case. The cost is a nesting level in every template. It buys
nothing over `:onclick` once the two refusals hold.

**The collision with the handler rule.** The attribute policy refuses
any name whose first segment starts with `on` (`named` in
`policy.rs`). Under `:onclick` or `:on-click`, the reader must take an
event binding out before the attribute policy sees the element's
attributes. The refusal of `on…` names written with a string stays, and
a test pins it.

Nothing in the reader changes until the maintainer picks. Today's
`:on/<kind>` stays meanwhile.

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
  `dialog-notation` (built: `view::typed`). The types a plan carries are
  the command's declaration when the view was defined. A command
  declared again since is not written under the old type: asserting the
  command checks each value against the declaration as it is now, and
  refuses one of another type with nothing written
  (`it_refuses_a_command_typed_by_a_declaration_since_replaced`). That
  holds only for a command asserted through the notation, which is how
  an embedder writes one. A command missing a required field is refused
  where it is asserted, and nothing is written
  (`it_refuses_a_command_missing_a_required_field`). Its message names
  the command's entity, not the missing field. The embedder calls it on the `Command` that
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
2. Built (`tests/events.rs` unless said):
   - a `Fired` for an id a `Remove` dropped is refused as `Stale`, and
     one never issued as `Unknown`, with nothing built either way;
   - a `Set` keeps a node's ids, and a row value that changes between
     draw and click is carried new, the cost of kept ids pinned;
   - a literal survives as its `Value`;
   - an absent row value is left out, not `""`;
   - one click through `BrowserHost` and through `WireHost` builds the
     identical `Command` (`tests/browser.rs`);
   - no v3 op's events carry a command name or a row value.
3. Built (`view::command`, `tests/view.rs`):
   - a read that does not convert to its field's declared type is
     refused, naming the field ("three", "3x", "2.5", "-1" for a
     `:natural`);
   - a literal of another type is refused at definition;
   - a command typed by a declaration since replaced is refused where
     it is asserted, with nothing written;
   - so is a command missing a required field.
4. To build once §1a is picked:
   - the chosen event key binds and a string under it is refused;
   - no op sets an `on…` attribute;
   - `prevent-default` and `stop-propagation` reach the listener from
     the `{:assert …}` form.

## Left for the maintainer

1. The event key's spelling (§1a): `:onclick` (his lean),
   `:on-click`, or `:on {:click …}`.
2. The keeper builds (recommended) or the page builds, as tonk does.
3. The rulings above: kept ids, two refusals, where typing lives, the
   applier's form and its size budget, wire version 3.
