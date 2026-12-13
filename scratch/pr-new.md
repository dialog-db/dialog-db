Milestone 1 of the notation integration: the layered todo notebook runs in a browser and is kept incrementally. Handlers read what is typed with the inline event form. The interaction table is an automated acceptance test that also checks each step's ops. It also adds `max` head election (design A3), which the notebook uses to elect each field.

## What it does

**The notebook** (`rust/dialog-notation/tests/fixtures/layered-todo.clj`) is the whole app, written in notation:

- **Layers.** Base is `memory:`. A layer created at run time is `memory:<name>`, a real durable memory layer declared with `dialog.layer/type`. Label and rank are facts in the primary. Visibility and the edit destination are facts in `session:`, so a restart opens with every layer shown and Base selected.
- **The sidebar** (`:todo/sidebar`) shows every layer, with:
  - a visibility checkbox;
  - an "Edit here" button, pressed on the edit destination;
  - Up and Down buttons that trade adjacent ranks;
  - a form that creates the layer of the name typed. A layer that already exists, including Base, is not created again.
- **The todo list** (`:todo/list`) has a form that adds a todo to the edit destination. Each row has:
  - a done checkbox;
  - the title, renamed by typing over it;
  - the layer the title came from.

  Title and done are each elected apart, by `max` rank over the visible layers.
- **The page** (`:todo/page`) composes the sidebar and the list.

**Handlers read the event inline**, as the maintainer decided on 2026-12-02:

```clojure
[:input {:class "title" :value ?title
         :onchange (:todo/rename! {:item ?todo :title .target.value})}]
[:form {:onsubmit {:assert (:todo/add! {:title .currentTarget.elements.title.value :at .timeStamp})
                   :prevent-default true}} …]
```

A new todo is minted in a rule, `({:title ?title :at ?at} entity/from ?todo)`, from the title and the event's `.timeStamp`. A whole timestamp and a fractional one are both accepted.

**Incremental rendering.** The host (`examples/layered_todo/host.rs`) is generic and knows no todos or layers. It works as `design/views/direction.md` decided:

- A view whose markup repeats is sugar for a rule whose head holds the markup, kept as a shape (`design/views/differential-subscriptions.md`). The select of `:todo/page` compiles to `Step::Subscribed`.
- `Subscription::leveled` keeps the shape, the mount layer turns each frame into key-path edits, `Places::shaped` says where each part stands, and `HtmlMount` applies them to a `WireHost`.
- A change produces only the ops of what changed, against the nodes already on the page. `Begin` is sent only to a new page or one of another stream.
- The page asks for the ops after the last one it applied. A per-process nonce means a page from before a restart is sent the new stream from its `Begin`.
- A refused event gets a 409 carrying the full stream, which puts the page's controls back.
- An event whose element is gone is refused as `Stale`.
- A `Fired` becomes a command through `HtmlMount::fired`. `Command::text` turns it into a send, which the keeper checks and stages like any other. The page never sees a command.

**Values as shapes, views as sugar** (stages 1-4 of `design/views/differential-subscriptions.md` §6; the earlier view-specific bridge is deleted):

- A rule whose value holds repeats, nested and side by side, compiles to `Step::Shaped`: each repeat a level of the leveled subscriptions, rows told apart by `key:` and ordered by `by:`. Nothing of it is stored; staging it says `Did::Shaped`.
- A select of its value is the fold of a new subscription's first frame (`Step::Subscribed`), checked against the subscription in `tests/conformance.rs`.
- A row's order is apart from its identity: a change of order alone is an `Edit::Move` of the same row.
- A `view` whose markup repeats, or places a shaped view's markup, is rewritten to a rule with the markup in its head (`phase/view.rs`, the prelude's `syntax/view`). A view that places another is a call: the callee's markup and premises are put in where it stands.
- Handlers are bound with `:prevent-default` and `:stop-propagation`; a missing or extra field, a path outside the closed set, a string under `:onclick`, and a command the document does not declare are each refused where the view is defined.
- `with_view_plans`, `phase/ask/view.rs` and the `:dialog.view/rows` fold are deleted.

**`layer/memory`.** `({:name ?name} layer/memory ?layer)` gives `memory:<name>` only for a name a durable layer can have, a branch name (`dialog_effects::branch::invalid_name`). Why a formula, and not `(:id …)` or `entity/from` minting the layer's entity from the typed label with the label kept as a fact:

- A durable layer must be named `memory:<name>`; the stack refuses any other name. An entity `entity/from` derives is `id:…`, so it cannot be a durable layer.
- The first version was a general `entity/parse`. Its filesystem test showed the risk: `../x` parsed as an entity, the rule declared `memory:../x`, and the notebook then failed to open (`Placement of dialog.layer/type of memory:../x names no layer`).
- So the formula accepts exactly what a durable layer can be named. It is pinned in dialog-query on: empty, `.`, `..`, `../x`, `a/b`, `a\b`, `.hidden`, a space, `:`, non-ASCII, and over 255 bytes.
- The notebook test types `""`, `my draft`, `../x`, `a/b`, `..` and `a:b`, on the volatile and on the filesystem provider. Nothing is written: no op, no rank, no declaration, the revision unchanged, nothing beside the notebook's directory, and the notebook opens again.

**`max` head election (A3).** `(concept (?t :todo/visible-title {:rank (max ?rank) :layer ?l :title ?title}) …)` elects, per subject, the whole record with the greatest rank, across definitions. Ties go to the ordinary election. Two `max` fields are refused. A subscription that restricts a ranked read keeps its ranking (9bebd1ade).

## Ops per interaction

These are the counts from `tests/layered_todo.rs`, the same on the volatile and on the filesystem provider. None of them sends a `Begin`.

| interaction | Create | Set | Place | Remove |
|---|---|---|---|---|
| add a todo (typed) | 7 | 0 | 7 | 0 |
| check / uncheck a todo | 0 | 2 | 0 | 0 |
| rename a todo (typed) | 0 | 3 (the title, plus the source label when the layer changes) | 0 | 0 |
| rename a title a higher layer hides | 0 | 0 | 0 | 0 |
| create a layer (typed) | 10 | 0 | 10 | 0 |
| create a layer that exists, or a name no layer can have | 0 | 0 | 0 | 0 |
| select a layer | 0 | 4 | 0 | 0 |
| hide a layer that decides one title | 0 | 5 | 0 | 0 |
| hide a layer holding a todo no other layer has | 0 | 5 | 0 | 1 |
| show it again | 7 | 2 | 7 | 0 |
| lower / raise a layer | 0 | 5 | 2 | 0 |
| raise the top layer, lower the bottom one | 0 | 0 | 0 | 0 |

The test checks every step's ops against the nodes it may touch:

- checking or renaming stays inside that todo's row;
- hiding stays inside the layer's sidebar row and the rows of the todos it decides;
- adding creates nodes only inside the new row;
- lowering or raising stays inside the two swapped sidebar rows and the rows whose elected value changed: the sidebar repeats `key: ?layer by: ?rank`, so a trade of ranks places the same row again, and each layer keeps its row's nodes.

**Still beside the general path (stage 5):** `Step::View`, `Plan`, `dialog_html::markup::Markup`, `:html/render` and `Watched::poll`'s `Maintainer`. A view with no repeat is still a value and may be drawn whole by `Markup`. Stage 5 deletes these before the integration branch merges to `main`.

## Tests

- `tests/layered_todo.rs` runs every M1 interaction-table row through a replica of the page that applies the host's ops. Every step fires a rendered binding with what a browser reads; add, rename and create-layer read typed text. It runs on the volatile and on the filesystem provider, and in the browser for the volatile one. Beyond the table:
  - B1: `it_creates_a_layer_once` sends `draft` twice and `""`.
  - Names no layer can have: `it_creates_no_layer_of_a_name_no_layer_can_have`, plus the same on a filesystem stack.
  - B5: `it_refuses_an_event_it_builds_nothing_from_and_writes_nothing`. It matches `HostError::Event(Refused::Stale)`, `HostError::Stream` and `HostError::Event(Refused::Shape { reads: 0, sent: 1 })`, and checks the revision, the `session:` facts and the stream are unchanged.
  - `it_sends_a_page_the_ops_since_what_it_applied`.
  - `it_adds_a_todo_at_a_whole_or_a_fractional_time`.
  - B4: the filesystem reopen test closes with draft hidden and edits going to review. On reopen every layer is shown, edits go to Base, a rename lands in Base, and the layers still take writes.
- Shapes and views: `tests/conformance.rs` (value against a fresh subscription and against the select, incremental page against a fresh page), `tests/view_shapes.rs`, `tests/lists.rs`, `tests/views.rs` and `dialog-html/tests/pages.rs`.
- `dialog-html/tests/browser.rs`: `it_stops_an_event_going_further_where_the_binding_says`, plus the applier contract tests (non-finite numbers are `Unreadable`).
- `dialog-query`: `it_names_the_memory_layer_of_a_name_a_layer_can_have`, `it_names_no_layer_of_a_name_a_layer_cannot_have`, `it_serializes_memory_layer_formula`, and the ranked-restrict tests.
- `tests/star.rs` covers `max`, and `tests/gaps.rs` pins three known notation gaps as ignored tests (below).

**Browser run.** Headless Chrome, driven over CDP:

1. Added Milk and Bread by typing into the form.
2. Renamed Milk to "Oat milk" by typing: 1 `Set`.
3. Started typing "Bread rolls" in Bread's title with the caret at 5, then checked Oat milk: 2 `Set`s. Focus, value and caret were kept, and the input was the same node.
4. Created draft and review by typing, then typed `../x`: nothing happened.
5. Selected draft and renamed to "Tea" there; the source label changed to draft.
6. Hid and showed draft, lowered and raised review (12 `Set`s each), and hid review.
7. Restarted the server on the same directory. The page came back with every layer shown and Base selected, and a typed rename went to Base.

No step sent a `Begin` after the page loaded.

## How to run it

```sh
cargo run -p dialog-notation --example layered_todo
# open http://127.0.0.1:8796/
```

Everything is a control on the page. The "Send notation" field is a debugging aid and nothing on the page needs it.

## Not done, and gaps found

- **Stage 5**, above. `Live::watch` is not extended to shapes; `Subscription::leveled` is the API that keeps one. The edit-notation printer is not built.
- **Drag and drop** needs a custom element's `.detail`, so reordering stays Up/Down.
- **A form's input keeps what was typed** after a todo is added; the view does not own the input's value.
- **C1:** a derived keyed collection reads back empty in another rule's body. The sidebar no longer needs one: `:sidebar/at` is gone, and its rows are ordered by `by: ?rank`.
- **C2:** `unless` over a concept's record is refused at install. `unless` over one attribute works.
- **C3:** A1 is not applied: a concept with two plain definitions answers both records.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

