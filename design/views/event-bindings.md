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

### 1. Where the mapping is written: inline, in the handler (decided, built)

**Decided by the maintainer, 2026-12-02**
(`thr_efgcrzvpyg/human.md`, 07:11 and 07:32), after both sketches were
put side by side:

- 07:11: "I think inline version reads better to me although I would
  not go with :on/edit :on/change and instead use whichever spelling
  hiccup uses. I don't like :post though if anything I'd call it
  :assert".
- 07:32: "I don't get why it has to be :on-click vs :onclick policy does
  not has to just refuse anything there but rather only support form we
  define."

So an author writes the handler where the event is, in the agreed
spelling:

```clojure
[:input {:onchange (:todo/rename! {:item ?todo :title .target.value})}]
[:form {:onsubmit {:assert (:todo/add! {:title .currentTarget.elements.title.value})
                   :prevent-default true}}
  [:input {:name "title"}] [:button "Add"]]
```

- **The event key** is spelled as HTML and hiccup spell it: `:onclick`,
  `:onchange`, `:onsubmit`, `:oninput`. Not `:on/click`, not
  `:on-click`. The policy refuses everything under an `on…` name but the
  form below: a string there (`:onclick "alert(1)"`) and any other value
  are refused where the view is defined.
- **The value** is a send of a declared command, `(:todo/rename! {…})`,
  or an options map whose command is under `:assert`, with
  `:prevent-default` and `:stop-propagation`, each `false` unless said.
  Options with no `:assert` post nothing and say at least one flag
  `true`, `:ondragover {:prevent-default true}` (Milestone 1.5 of
  `design/notation-integration.md`, built 2026-12-13); `{}` is refused.
- **A field's value** is one of:
  - a row variable, `?todo`, the row's value as it is when the event
    fires;
  - a literal, kept as its value;
  - a path into the event from the closed set (§2), `.target.value`. Any
    other path is refused at definition, naming the set.
- **Completeness** stays a check at definition (§3): the handler gives
  every field the command declares and no other.

**On the wire (§4)** nothing changes. A `Binding` carries the event's
kind, its options and its reads. The keeper builds the command from the
binding's row values and literals, and from the reads filled by
`Fired`. The page never sees the command.

**Built** on the plan path: an analyzer
`with_view_plans` lowers an agreed `view` to a plan, and the template's
handlers become its bindings (`src/phase/ask/view.rs`,
`src/view/markup.rs`). `Command::text` in `dialog-html` writes the
command a `Fired` builds as the send a person would type, and the
keeper checks it as any send. Pinned by `tests/view_plans.rs` (a path
out of the set, a missing or extra field, a string under `:onclick`,
each refused) and `dialog-html/tests/plans.rs`, and driven end to end by
`tests/layered_todo.rs`. On the value path, where a view's rules compute
its markup as a value, a handler that reads its event or gives options
is left out and binds nothing (`design/views/direction.md`, "Debt: two
rendering paths").

The named declaration this section used to describe is stopped; see
[Alternatives](#alternatives).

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
- **Typing event data by the field's declared type** is the send's
  own check. As built, the keeper writes the `Command` that `fired`
  returns as a send (`Command::text`: text as text, a whole number as an
  integer, any other as a float, a boolean as a boolean) and checks it
  through the analyzer as a typed send, so the command's claim types
  each field there. A value that does not convert is refused, naming
  the field; a number not finite, or an object, is refused before
  (`SendError::Unreadable`). The layered todo notebook adds a todo at a
  whole and at a fractional `.timeStamp` alike
  (`it_adds_a_todo_at_a_whole_or_a_fractional_time`).
- **The applier:** a wasm entry built from `BrowserHost`, behind a
  `page` feature. Its gzipped size is measured before anything depends
  on it, against the weight of a plain JS applier of the same rules.
- **Wire version 3**, with a CHANGELOG entry and its compatibility
  bullet. A v2 applier refuses a v3 stream whole, by the version check.
- **Wire version 4** (2026-12-13): a binding says whether the page sends
  its event back, `posts`. A v3 applier refuses a v4 stream whole, and a
  v4 applier a v3 one (`browser.rs`,
  `it_refuses_a_stream_of_another_version_and_begins_with_an_empty_root`).

### What it does not close

`Value`, `Key`, `Control` and `Detail` are what the page says. In the
notebook fixture, `notebook: .detail.notebook` lets the custom element
choose the entity that `block/place` acts on. Binding ids stop a page
from inventing a command or swapping a row's values. They do not make
event data true. That stays the command's own authority check, as for
any input. `.detail` is open under it because it is the custom
element's word, as trusted as the page's scripts.

## Alternatives

- **A named event declaration** (`(event (on/add-item display: :html
  type: "submit" prevent-default: true) (reads title: …))`, bound as
  `:on/add-item (todo/add list: ?l)`). This section recorded it as
  decided on the strength of "I think reusable events concepts make
  sense to me". It was not: the maintainer asked for both sketches and
  then chose the inline form (2026-12-02, 07:11 and 07:32, quoted in
  §1). **Stopped.** It may come back later, at most as a shorthand that
  expands to the inline form.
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

The mapping's form is decided (§1): the inline handler.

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
9. Built: event options, `:prevent-default` and `:stop-propagation`,
   reach the binding from the handler, and the applier calls each only
   where the binding says; a handler that posts nothing binds with
   `posts: false`, and the page sends nothing back
   (`an_events_options_reach_its_binding_from_the_notation`,
   `it_prevents_the_default_and_sends_nothing_for_a_binding_that_posts_nothing`)
   (`it_stops_an_event_going_further_where_the_binding_says`,
   `it_sends_back_what_a_bound_event_reads_as_datums`).
10. Built: a handler that leaves out a field its command declares, or
    gives one it does not, is refused at definition, and so is a string
    under an `on…` key (`tests/view_plans.rs`).

## Left for the maintainer

1. The keeper builds (recommended, and built) or the page builds, as
   tonk does.
2. The rulings above: kept ids, two refusals, where typing lives, the
   applier's form and its size budget, wire version 3.
