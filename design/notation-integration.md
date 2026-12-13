# Dialog notation — cardinality, election, and layers

Design draft for the notation integration branch. Examples describe observable behavior for the compiler, a one-shot read, and a subscription. They are conformance cases, including behavior still to implement. Rules marked **proposed** or **open** need a design decision. Each example is an independent document unless it explicitly combines definitions. Facts in the fixtures use short names for entity IDs.

Authors define derived relations with `concept`, markup with `view`, and writes with `assert`. A host can subscribe to the result of selecting a relation. The historical `(query …)` definition is retired. The compiler still accepts it for older fixtures; migrating those fixtures includes moving their folds into concepts. See the [decision journal](layer-resolution/journal.md).

## Delivery target — a layered todo notebook

The next application demonstration is a running todo list with a live layer sidebar. It exercises notation commands, rules, concepts, subscribed views and the Dialog repository together. The subsequent Tonk library migration and palette installation remain release gates. Use the same todo app and interaction script for milestones 1 and 2 so that changing the election policy accounts for the visible differences. Milestone 3 exercises the view system with a Sapling-style chat.

### Trying the current notebook

Run `cargo run -p dialog-notation --example layered_todo` from the workspace root and open <http://127.0.0.1:8796/>. The server prints the directory the notebook is kept in: `TODO_DIR`, or `dialog-layered-todo` under the system's temporary directory. Layers and todos survive a restart; `TODO_FRESH=1` starts clean, and `TODO_PORT` picks another port. The notebook starts with Base alone, selected for edits.

Everything on the page is the [notebook](../rust/dialog-notation/tests/fixtures/layered-todo.clj)'s views, drawn by `dialog-html`. The layer sidebar has a visibility checkbox, an “Edit here” button that is pressed on the edit destination, and Up and Down buttons on each layer, and below them a form that creates the layer `memory:<name>` of the name typed. The todo list has a form that adds a todo to the edit destination, and on each row a done checkbox, the title, which is renamed by typing over it, and the title's source. Each handler reads what it needs off its event inline (`design/views/event-bindings.md`, §1): `.target.value`, `.currentTarget.elements.title.value`, `.timeStamp`. Reordering is by Up and Down. Dragging is milestone 1.5, below, which finds that the page's own drag events carry what a move needs, without a custom element. The page's command field, under “Send notation”, is a debugging aid and nothing on the page needs it.

The host is generic: `examples/layered_todo/host.rs` keeps the view the document selects standing on a stack, as `design/views/direction.md` decided: the engine folds its rows (`Live::watch`), the mount layer turns each frame into edits by key path, and `HtmlMount` applies them to `dialog-html`'s wire host. A change is the ops of what it changed, against the nodes already on the page: a `Set`, a `Create` of a new row, a `Place`, a `Remove`. A page holds the ops it applied and asks for those after them; a new page, or one of an earlier stream, is sent the stream from its `Begin`. The page applies the ops with `dialog-html`'s applier (`dialog_html::wire::APPLIER`), so what a person is typing into keeps its focus and caret. An event the page sends back is turned into its command by the keeper, from the row's values and what the page read. Created layers are `memory:<name>` named layers, declared with `dialog.layer/type`; label and rank are facts in the primary, visibility and the edit destination facts in `session:`, so a restart opens with every layer shown and Base selected. `cargo test -p dialog-notation --test layered_todo` runs the interaction table below through the same host and a replica of the page, on the volatile and the filesystem provider, the reopen row included, and checks each step's ops touch only what it changed.

### Milestone 1 — top visible layer wins

Create durable named memory layers at runtime. Keep the sidebar catalog (layer identity, display name, order and optional tint) accessible even while a content layer is hidden. Treat selection as the application's edit destination, represented as ordinary data. A command resolves that destination and its rule writes to exactly that layer. Toggling visibility changes the inputs to this view and preserves the layer's contents and identity. A visible lower layer can be selected for editing while an upper layer remains visible.

The todo concept joins candidate facts with visible layer IDs and their ranks. For each todo field, elect the candidate from the highest visible layer that supplies it, and carry the source ID with the winning value. A title-only edit can inherit status from below. A source label or tint on the title makes the winner inspectable; a single tint for the entire row can misattribute an inherited field. A separate concept drives the sidebar so that hiding content leaves its control reachable. Both views update through subscriptions. The host can render markup and perform the storage capability for creating a layer. Duplicating visibility filtering, election or write routing in UI code would defeat this test.

| Interaction in one live notebook | Expected observation |
|---|---|
| Start with Base holding T = “Milk”, status open. Create Draft above Base and select Draft. | The sidebar shows both. A read of Draft alone has no title for T until an edit is made. |
| Rename T to “Oat milk” and add U = “Bread”. | The list shows T once, with Draft’s title and Base’s status. U appears. A Base-only read still gives “Milk” and has no U. |
| Create Review above Draft, select it and rename T to “Tea”. | The title and source change to “Tea” from Review. U remains visible from Draft. |
| Hide Review, then hide Draft, then show Review while Draft stays hidden. | T reads “Oat milk” → “Milk” → “Tea”. U disappears with Draft. Hidden layers remain in the sidebar. Showing Draft again restores U and leaves “Tea” on top. |
| With all three visible, select Base and rename T to “Coffee”. | A direct Base read gives “Coffee”. The composed title remains “Tea”. Hiding Review and Draft reveals “Coffee”. Selection alone changes no visible title. |
| Reopen the notebook and show the layers again. | The three durable contents and their identities survive. No document edit, rule reinstall or reconstruction of the layer list in the host is needed. |

Use stable todo IDs across layers. Layers can be reordered (Up and Down swap two adjacent ranks); edit selection and visibility stay local to the user. These are prototype defaults. Hiding a layer is a non-destructive view operation; physically detaching a storage layer remains a separate L12 subscription case.

### Milestone 1.5 — reorder layers by dragging

Specification only; nothing here is built. It follows milestone 1 and comes before milestone 2.

**Purpose.** Prove that the view system can handle a complicated sequence of events (start, over, drop, cancel) with no host JavaScript, keeping the temporary state as data in the `session:` layer. The page draws the dragged row and the slot under the pointer from session facts, as it draws everything else. A drop sends one command, and that command's rule moves the layer.

**Fallback.** If a gap below proves large, the drag moves into a web component, following Sapling's PDD019 and PDD021. That component owns the gesture in its own script and posts one custom event at the drop, which carries `.detail.item` and `.detail.after` or `.detail.before`. Those reads are already open (`readable` in `rust/dialog-notation/src/view/markup.rs`). The view still sends the one `move` command. The fallback is not taken for convenience. Pivot to it only when one of these holds:

- a commit per transient write (rows 5 and 6) is too slow for the page to follow the pointer;
- clearing the transient state on a page reload (row 6) needs host code specific to dragging;
- the drag needs pointer coordinates or pointer capture, as touch does (row 2).

**Gaps.** What a drag needs, checked against the branch at `c6a990526`:

| Need | State | Evidence |
|---|---|---|
| 1. Binding `dragstart`, `dragenter`, `dragover`, `dragleave`, `drop`, `dragend` | **Works today**, by reading the code; no test binds a drag kind | An event's kind is free-form (`event` in `view/markup.rs`, "a kind is free-form, as a custom DOM event's is"). The applier listens for any `binding.kind` (`bind` in `rust/dialog-html/src/applier.js`). The HTML policy lets `draggable` through: it is not hyphenated and does not start with `on` (`safe` in `rust/dialog-html/src/policy.rs`). |
| 2. Pointer events in place of native drag (touch, a custom drag image) | **Large** | The pointer kinds bind, but no read gives coordinates: `.clientX` and the like are outside the closed read set (`READS` in `view/markup.rs`, `read` in `applier.js`). A node the page moves loses its pointer capture (`rust/dialog-html/src/browser.rs` lists pointer capture among the state a move does not give back). Native drag needs neither, so this is a pivot trigger and not part of the milestone. |
| 3. `preventDefault` on `dragover`, without which `drop` does not fire | **Small addition** | `{:assert (cmd …) :prevent-default true}` exists and the applier honours it. But an options map must hold an `:assert` (`view/markup.rs`, "an event's options hold the command it posts under `:assert`"), so preventing the default on `dragover` today posts a command every time `dragover` fires, which is many times a second. The addition is an options map that posts nothing, `{:prevent-default true}`, in the map form the notation already has. |
| 4. Knowing what is dragged and where it lands (`dataTransfer`, the target row) | **Works today, without `dataTransfer` or `.detail`** | `.dataTransfer` is not readable, and nothing needs it. On `dragstart`, a row posts `(:layer/drag! {:layer ?l})`, its own variable, and that command's rule writes `:layer/dragging` into `session:`. On `drop`, a row posts `(:layer/drop! {:onto ?m})`, its own variable, and that rule reads the dragged layer back from `session:`. A row's variables carry identity, as `readable`'s refusal of `.dataset` already says. Line 15's earlier claim that dragging needs a custom element's `.detail` was **not true** for native drag. It holds only for the fallback. |
| 5. Session writes while the pointer moves | **Works; cost not measured** | Each posted event is one commit through the stack (`send` and `commit` in `examples/layered_todo/host.rs`). Its ops are the `Set`s of what changed. The hovered slot is said on `dragenter` and `dragleave`, not `dragover`, so a drag commits once per row crossed. A drag across n rows is about n+2 commits: the start, n enters, and the drop or end. The latency per commit and the op counts are to be measured with item G's counts before the milestone is done. |
| 6. Clearing transient state on drop, cancel and page reload | **Drop and cancel work today; reload is a small addition** | `dragend` fires on the source after a drop and after a cancel (Escape, or a drop outside every target). It posts `(:layer/drag-end!)`, whose rule retracts `:layer/dragging` and the hovered slot; the `drop` rule retracts them as well. A page reload during a drag fires no `dragend`. `session:` lasts as long as the host's stack, not as long as the page: that is why a restart opens with Base selected. So the marker outlives the reload. The smallest fix within the design is for the host to retract a page's drag state when it sends that page the stream from `Begin` (`host.rs`). Another option is for the next `dragstart` rule to replace the marker, which is unstarred and so holds one value. |
| 7. The move itself | **Works today** (item D done, 2026-12-13) | Milestone 1's sidebar orders layers through a positional relation, `(cfg:sidebar :sidebar/layer* {?at ?layer})`, and its todo list through another, `:todo/item*` (`tests/fixtures/layered-todo.clj`). Lowering and raising make the new position with `dialog/position` between the neighbours, retract every old entry of the layer and assert the new one, in one commit: one `move` of the row (`conformance.rs`, `it_moves_one_row_when_a_layer_is_lowered`). The `drop` rule does the same between the target and its neighbour. |

| 8. The host's put-back after an event that changed nothing it shows | **Works today, by reading the code**; no test fires a drag kind | After a commit, `fire` in `examples/layered_todo/host.rs` restores the element the event was bound on when no op of the commit touched it. `restore` in `rust/dialog-html/src/lib.rs` sets only an `input`, `textarea` or `select` and returns `None` for any other element, writing no op. A drag binds on a row's own element, an `li` or a `div` with `draggable`, so a `dragenter` or `dragleave` that changes nothing the row shows sends nothing back. The `Set`s a drag does send, the styling of the dragged row and of the slot under the pointer, change attributes of nodes the page keeps in place, which does not end a native drag. Moving the dragged node would; the only `Place` is the drop's, after the drag ends. To pin with the milestone: a browser test that the drag survives its own styling `Set`s. |

**Acceptance criteria.**

- A drop sends one `move` command, which lands in one commit: it retracts the old entry, asserts the new one, and retracts the transient facts. The page receives one `Place` for the row and no `Remove` or `Create`. The row keeps its focus and caret (`moveBefore` where the page has it, `browser.rs`).
- Two replicas drag the same layer to different slots at once. After sync, both show the same single order. If the layer is left at two positions, it shows once, at its lesser position, under the calls row on a member that sits under two keys.
- A drop onto the dragged row itself, or onto the slot the row already holds, writes nothing: no commit and no ops. The rule's body refuses those cases with `unless`; the host does not.
- After a cancel, and after a reload in the middle of a drag, `session:` holds no transient fact and the page shows no drag styling.

### Milestone 2 — edits across visible layers succeed by observation

Reuse the same app, three layers, views and command path. Upper-layer rank ceases to determine title precedence in this milestone. Start with visible Review title “Tea”. With Review still visible, edit Base to “Coffee”. The composed title must become “Coffee” from Base. Verify that Review alone still gives “Tea”.

Then hide Base, edit Review to “Juice”, and show Base again. The requested demonstration should still show “Coffee”; “Juice” remains available in Review. Record the two edit contexts. The second edit must not acquire a supersession edge to “Coffee” solely because the primary serialized both publications. If both candidates remain maximal, ordinary deterministic tie-breaking alone cannot promise that “Coffee” wins for every pair of values. Before selecting a storage design, specify which conflict policy guarantees this outcome (or whether exposing the conflict meets the product requirement). Test reversed replica delivery and cold reopen. A later edit made with both candidates in scope must be able to resolve them.

This refines L14: a primary publication can carry canonical evidence about a write, but publication order alone cannot capture the user's edit scope. Also test editing a layer that holds the previously hidden candidate after it is shown again. Pin whether an edit observes every eligible candidate or only the rendered winner. Stale rendered views and concurrent remote edits must not be silently treated as observed.

### Milestone 3 — Sapling-style chat with a live virtual window

Open a channel with 10,000 messages in the notebook. Read recent messages, scroll back into history and forward again, switch channels, and post through the form. Channel selection, the ordered log, window state, which entries are shown, their markup, and the commands that change them must be expressed through notation views, concepts and rules. The user should be able to inspect the concept for visible entries independently of rendering the page.

Use a durable keyed message log per channel and page-scoped window bounds in an explicit session layer. A scroll event provides viewport observations; rules move the window and a concept derives the entries whose keys lie in its half-open interval. The line view renders one message and the page repeats lines in log-key order. A generic renderer may report measurements, apply markup deltas and preserve a pixel anchor. Chat-specific JavaScript fetching the next page, choosing its rows or splicing the DOM would bypass the capability this milestone is meant to prove. The spelling for navigating N keys from an anchor in either direction remains open.

| Acceptance case | Required observation |
|---|---|
| Open and post | A rendered channel handler opens its transcript. Posting through the rendered form writes a durable message. Insert fixtures out of key order; lines appear in log-key order. An empty channel renders and its first post appears live. |
| Scroll either direction | A session-only change to the page’s window updates the subscribed view. At rest a 50-message window draws its entries, plus any explicitly bounded overscan. Adjacent windows agree on their shared keys. Scrolling away never deletes messages from the log. |
| Keep the viewport stable | With variable-height messages, load older rows above a visible message. That keyed message stays at its apparent position as measurements arrive. Spacers before and after the drawn rows represent undrawn content; the scrollable extent adapts as more history becomes known. |
| Stay live and isolate pages | Edit a message inside the window and observe its line update. While reading history, a new tail message must not pull the reader away. Two pages on one channel can scroll independently; scrolling changes neither durable history nor another page’s window. Switching channels must not leak lines from the previous channel. |
| Measure the actual read | Compare 50-key windows in logs of 512 and 10,000 messages, on opening, shifting and reversing direction. Count storage rows scanned, query recomputations and rendered nodes. Bounds obtained from session facts must constrain the underlying channel scan through the visible-entries concept. Reject a full-log scan followed by client slicing. Check whether adding projected head fields repeats the body scan. |

Recover the real chat document and handler tests from #996 and integrate its repeated-list companion with #992. First prove a session-bound range change reaches a standing rendered page. Then compare spacer estimates and grow-before-slide behavior with the same variable-height scroll trace, recording anchor displacement, peak mounted rows, storage reads and the number of window updates. The earlier notes asked for this comparison; they left the strategy open. They also called out threads, whose data model and independent window remain open.

Historical sources: [window and scroll sketch](https://github.com/dialog-db/dialog-db/blob/04683e3f4ea40acc6e8d7ab1adae606fc3481e2f/design/window-bounds/sketch.md), [scan design](https://github.com/dialog-db/dialog-db/blob/04683e3f4ea40acc6e8d7ab1adae606fc3481e2f/design/window-bounds/direction.md), [chat fixture and known gaps](https://github.com/dialog-db/dialog-db/pull/996), [folded view lists](https://github.com/dialog-db/dialog-db/pull/992).

### Integration order and completion evidence

1. Seed a notation fixture beside the existing todo and layer tests. Make the three-layer script an acceptance test driven by notebook commands. First gate: runtime-created layer, one qualified rule write, one live rendered title and a direct read proving Base was preserved.
2. On the integration branch combine runtime named-layer creation and visibility invalidation with command/handler dispatch. Use a route fact for selection. Review #1012 and #1004 for reusable behavior. The host-storage boundary for creating a fresh durable named layer from a command needs an explicit adapter or existing capability.
3. Implement the composed todo concept and sidebar view. Prove a rank read from sidebar data can elect a whole candidate including its source. #1009’s literal ranked list is a reference result for three fixed layers; it does not establish that runtime catalog edits work. Exercise the subscribed list and handlers using the page/list work in #982 and #992. Gate on the entire M1 table, including hide/show and reopen, plus L11’s fixed-layer performance checks.
4. Keep M1 runnable while investigating M2. First run the L14 unequal-depth and hash-reversal cases and the hidden-layer edit above. Choose observation and conflict semantics before changing stored history. Gate M2 on the same UI interaction script plus disconnected edits, repeated sync, and stable results on reopen. Use the successful notebook as the Tonk integration fixture.
5. Deliver M3 on the same integration branch. Gate it on the rendered chat interaction trace and measured range scans above.

The [layered todo fixture](../rust/dialog-notation/tests/fixtures/layered-todo.clj) is the M1 notebook. `tests/layered_todo.rs` drives the whole M1 table through its rendered controls, on volatile and filesystem storage, with a reorder case and the reopen row without reinstalling; `cargo test -p dialog-notation --test layers edits_a_todo` keeps the first gate's narrower script. Each field of a todo is elected by `max` rank over the visible layers (A3), independently of the edit destination.

## 1. What a relation name promises

For a given subject an unstarred claim or concept returns zero or one distinct value or record. A starred name admits zero or more. The star belongs to the relation name, including at its uses. A record field can itself hold a set and the enclosing relation can still be single-valued. An assertion through a starred claim adds a value. An assertion through an unstarred claim supersedes according to the write semantics of its one destination layer. Reads may cover more layers than the write. Concepts infer their output shape from the head.

Check each concept body for multiplicity that can reach the head. Then combine candidates from alternative definitions as in §3. These are two different opportunities for choice. The check must work on an empty database as well as a populated one.

### C1. Several witnesses, one record

```clojure
(concept (?doc :doc/review {:needed true})
  (?doc :doc/tag* ?tag))
```

**Accept without a diagnostic.** For document D with tags legal and finance there are two witnesses to exactly one record. Replacing the single, otherwise unused occurrence of `?tag` with `_` has the same answer. If D is initially unbound this premise must still discover D and every other tagged document.

| Change to D | Current result for D | Logical delta |
|---|---|---|
| Start with no tags | empty | none |
| Add legal | `{:needed true}` | insert record |
| Add finance | same record | none |
| Remove legal | same record | none |
| Remove finance | empty | remove record |

An implementation may use an existence probe and stop at its first witness **for a bound subject**. If that witness disappears it must check for remaining support before withdrawing the answer. Tracking witness counts and rechecking the affected subject are both valid. A query with a free subject must discover every matching subject. A subscription must also discover the first witness for a previously unseen subject. These rules concern logical deltas; they do not constrain polling or callback batching.

### C2. Several witnesses, several records

```clojure
(concept (?doc :doc/review {:tag ?tag})
  (?doc :doc/tag* ?tag))
```

**Reject at compile time**, even if D currently has one tag. Point to the value in the head and the premise that binds it. Expected diagnostic content, with illustrative wording:

> `:doc/review` can derive multiple records for one `?doc`. The premise `:doc/tag*` can bind several values to `?tag`, and each value appears in the head. Use `:doc/review*` to return each record, `(distinct ?tag)` to collect the tags, or `(last ?tag)` to elect one.

Each repair changes the result intentionally. With legal older than finance the expected forms and answers are:

| Head relation and value | Premise | Answer for D |
|---|---|---|
| `:doc/review* {:tag ?tag}` | `(?doc :doc/tag* ?tag)` | two records, one per tag |
| `:doc/review {:tags ?tag}` | `(?doc :doc/tag* (distinct ?tag))` | one record containing the set of both tags |
| `:doc/review {:tag ?tag}` | `(?doc :doc/tag* (last ?tag))` | one record containing finance |

Group each fold or election by the relevant bound subject. Adding a tag to another document cannot change D’s answer. A fold or pick can also occur in the head. Empty-input behavior needs a separate case (§5).

### C3. A variable absent from the head can still matter

```clojure
(concept (?doc :doc/review {:needed true})
  (?doc :doc/tag* ?tag)
  (?tag :tag/requires-review true))
```

**Accept.** For D with legal and finance, only finance requires review. D qualifies even if legal is encountered first. Removing finance withdraws the answer. Treat the joined condition as the existence test. Replacing the two occurrences of `?tag` independently with wildcards would change the result. The same caution applies when a binding feeds a filter, negation, aggregate, elector, or another projected value indirectly.

### C4. Reading a single-valued relation backwards

```clojure
(concept (?person :person/document {:doc ?doc})
  (?doc :doc/owner ?person))
```

**Reject.** Each document has at most one owner, but two documents may have the same owner. The head is keyed by person. Changing the concept to `:person/document*` admits both rows. Conversely, a forward chain of unstarred reads from a known head subject preserves the bound of one.

## 2. Layer domains, narrowing, and placement

A declaration with one exact layer fixes the destination. A declaration with a variant type admits the listed layers. A read can narrow that domain at the application. Every write must resolve to one exact eligible layer per firing. Ambient selection and `:active` have been retired.

```clojure
(claim (entity :todo/status [:todo :done] :in [:memory :session]) :app.todo/status)
```

| Case | Application or setup | Expected behavior |
|---|---|---|
| L1 | `(?todo :todo/status ?s)` | Elect the newest eligible claim across both layers, using the existing tiebreaker. Reversing the variants leaves the answer unchanged. |
| L2 | Same fixture with a separately declared starred relation | Return all eligible values. With distinct values in the two layers, both are visible. |
| L3 | `(?todo :todo/status ?s :in :session)` | Narrow first. An older session value remains visible even if memory contains a newer one. |
| L4 | Read or write with literal layer outside the declaration | **Proposed:** reject a statically impossible layer and name the allowed variants. |
| L5 | Assert through the two-layer declaration without a destination | Reject. A narrowed destination of `:session` writes only there. The same placement rule applies to retraction. |
| L6 | Explicit layer elector over the variants | Rank by the listed order. With `max`, the rightmost eligible layer with a candidate wins; `min` picks the leftmost. The elected record comes from that layer. |
| L7 | Subscribe while only memory holds a value. Later create session with a newer value, then retract it. | Bare unstarred read emits memory → session → memory. Starred read gains then loses the session value. A layer outside the eligible set contributes nothing. |

### L0. What a layer is, and when it exists

A layer's name says what kind of layer it is. Nothing else decides it.

| Name | Kind | Exists when | Read before it exists | Write before it exists |
|---|---|---|---|---|
| `memory:` | The primary, durable | Always | n/a | n/a |
| `memory:<name>` | A durable named layer | It is declared in the primary. A declaration made while a stack is live builds the layer at once | Reads as empty | Refused: the whole dispatch fails with `UnboundLayer` and writes nothing |
| `session:`, `session:<name>` | A local session layer | Its first write, or when the host opens it from Rust | Reads as empty | Creates it |
| `channel:`, `channel:<name>` | A one-tick channel | Its first write, or when the host opens it from Rust | Reads as empty | Creates it |
| Any other scheme | No layer | Never | Reads nothing | A rule naming it as a constant is refused at install; named at run time it takes no write |

- **Discovery.** When a session layer or a channel comes to exist, by a write or from Rust, the stack records it as a fact in its own `session:` layer: `(session:<name> dialog.layer/type session:)`, and likewise `channel:`. A query can therefore enumerate the layers that exist. The record lives exactly as long as the layer does, because both are held by the stack's session store: closing the stack discards both, and a backup that keeps the layer keeps the record. There is no operation that removes a session layer or a channel from a live stack today; if one is added, it retracts the record in the same step. A declared memory layer is already discoverable through its declaration in the primary.
- **No selection.** There is no `active:` alias and no selected layer. `control:` is renamed `channel:`; `Branch::upgrade_rules` renames it in stored rules.
- **Another writer's move is seen.** When another stack or another handle moves a durable layer (writes into it, so the primary's pointer to it changes), a stack's next read and its subscriptions' next poll use the new pointer. The stack does not wait for a dispatch of its own.
- **An application's layers are its own data.** The todo notebook keeps its catalog (label, rank, visibility) as ordinary facts and declares a memory layer for each entry, so the layers persist.

**Proposed by the maintainer, 2026-12-11; not yet built: a memory layer is a branch of a named repository.** A memory layer names a repository, by its DID, and a branch in it. A stack is opened on one such branch, its primary. Whether a layer travels with the primary is then derived, not a second kind of layer:

| | The layer's repository is the primary's | It is another repository |
|---|---|---|
| Who receives it | The primary's upstreams | Only that repository's own upstreams |
| May the primary record where the layer stands | Yes, as today: one commit names every such layer's tree | No. The pointer would disclose the layer to the primary's readers; the stack records it locally |
| A write into it from facts read elsewhere | Not a disclosure | A disclosure, checked as #1021 describes |

This address already exists: an upstream is either a branch on this replica or a branch of a repository held at a peer (`Upstream::Local`, `Upstream::Remote` in `repository/branch/upstream.rs`), with the tree last synced. So a mount needs no new record. A layer is a local branch, the stack reads several local branches as one, and each branch pulls from and pushes to its own upstreams with the machinery a branch already has. What must stay distinct is the relation: a branch merges what it pulls from its upstream, and a stack reads a layer beside its primary without merging it. If Private Notes were listed as an upstream of the shared primary itself, a pull would merge it in and the next push would publish it.

The todo notebook's layers are branches of the notebook's own repository, so milestone 1 is unchanged. Private Notes inside Shared Workspace is a branch of another repository. What this leaves to settle: how the notation names a layer of another repository (a local name the stack maps to the repository and branch, so a shared rule does not spell one person's DID); whether access is granted per repository, which is what makes "same repository, same readers" true; and how edits are ordered across layers that no single commit ties together (milestone 2).

Implementation source: #1012 for the model, plus two behaviours of #1004 kept for memory layers (a declaration on a live stack is built; a moved durable pointer is observed). The session and channel declarations of #1004 and the `active:` alias of #994 are removed.

### L8. A layer obtained from data

```clojure
(?todo :todo/status ?status :in ?layer)
(?todo :todo/workspace-layer ?layer)
```

When the second premise identifies one layer for a todo, read its status there. Swapping premise order must leave the answer unchanged. If the routing fact changes from A to B, the subscription must follow B even when the winning values in A and B have different ages. Changes confined to A subsequently cannot change that todo’s answer while B is selected. The destination is ordinary query data in this example; different todos can resolve to different layers in one evaluation.

### L9. Discover a layer with every argument free

Claims and concepts accept reads with any subset of arguments bound, including none. This applies to the layer variable. A planner can use a binding from a join to seek directly. Evaluating the same join by enumeration and filtering must give the same rows. A future resolver may declare required inputs as a separate operation.

**Interpretation of the explicit layer coordinate, decided 2026-12-13** (§3, "What a read elects"). With an unrestricted claim, put older `:todo` for T in A and newer `:done` for T in B. The two reads have different election groups:

| Read | Expected rows |
|---|---|
| `(?todo :todo/status ?s)` | (T, done), elected across eligible layers |
| `(?todo :todo/status ?s :in ?layer)` | (T, todo, A) and (T, done, B), elected per subject and layer |
| Same explicit coordinate with A supplied by a caller or join | (T, todo, A), exactly the enumerated rows filtered to A |

For a finite declaration restrict the explicit coordinate to the declared variants. Two layers holding identical statuses remain distinguishable through their layer coordinates. In a concept that projects the layer, the subject alone can have several output records:

```clojure
(concept (?todo :todo/status-by-layer* {:in ?layer :status ?s})
  (?todo :todo/status ?s :in ?layer))
```

Query this concept with both subject and record free. Expect both records above. A qualified write may use a layer obtained by a relational read, including enumeration, provided each firing has one concrete eligible destination. A layer variable appearing only in a write head has no source for its value and is rejected.

### L10. Layer discovery under subscription

Start the all-free L9 subscription before A or B exists. Introduce A with its first matching fact in the same commit. Expect the A row immediately. Add B with matching content; expect the B row too. Remove B from visibility while its content still exists; expect its row to disappear and the bare L9 read to reveal A. Include a case where a layer already containing matching facts becomes visible without a content edit. Initial evaluation and subsequent changes must agree with a fresh read at every commit boundary, including a layer appearing during subscription setup.

### L11. Cost of static subscriptions

A fixed-layer read must retain its existing performance. A finite variant list can depend on those names even before they exist. Only reads over an open layer domain need discovery of arbitrary newly visible names. One implementation option is to index subscriptions by exact layer name and keep a separate index for subscriptions over an open domain. A change in visibility can then find the relevant subscribers directly.

Compare against the current fixed-layer path on identical data for initial evaluation, idle polls, ordinary commits, and changes to unrelated layers, with and without open-domain subscribers installed. Include an initially absent fixed layer and create it after subscription. Check instructions and allocations using the repository’s existing performance gates and count reevaluations: unrelated layer churn must cause zero reevaluations of the fixed-layer subscription. Repeat with increasing numbers of unrelated visible layers to detect accidental catalog scans.

On the integration branch at `988046f63`, a stack layout change increments one generation. The branch subscription checks its demand cover for irrelevant changes only when that generation matches the previous poll. Creating Draft can therefore re-evaluate a subscription fixed to Base even if its rows remain identical. L11 needs to assert the evaluation count as well as the delivered rows. To pass it, the engine needs enough information about changed layer names to intersect them with each subscription's recorded layer demand. An open-domain read still depends on catalog membership.

### L12. Subscription results under fact edits and visibility changes

A subscription depends on the facts **and** on which layer contents the query can see. At each settle, its current result equals a fresh evaluation against the same visible snapshot. A fixed set can discard an unrelated visibility change as soon as the changed name is known. An open read must consider newly visible contents. A join that obtains names from facts depends on both the query producing the names and the data at those names. This distinction governs how much work can be skipped. It never imposes an input requirement on a claim or concept.

**Fixture.** Use an unstarred title claim. Four subscriptions read the same document D. **A** narrows to A. **AB** reads across a fixed declaration permitting A and B. **All** reads across the unrestricted domain. **Route** joins a route for D, stored in a fixed control-data layer R, with a title read qualified by the resulting layer variable (L8). Initially A holds “a”, B holds newer “b”, C is absent, and D routes to B. R has no title facts. Each row starts independently from this snapshot unless indicated. Adding a layer means making it visible; removing one means making it invisible while its underlying data may persist.

Cells show the new title for D. An equals sign means the previous result holds with no logical delta. An empty-set sign means withdraw D’s row. Replacing a title produces a retraction of the old projected row and an assertion of the new one.

| Independently committed event | A | AB | All | Route |
|---|---|---|---|---|
| Initial results | a | b | b | b |
| Assert newer title “a2” in A | a2 | a2 | a2 | = |
| Assert newer title “b2” in B | = | b2 | b2 | b2 |
| Retract “a” in A | ∅ | = | = | = |
| Retract “b” in B | = | a | a | ∅ |
| Add empty C | = | = | = | = |
| Make populated C visible with newest title “c” | = | = | c | = |
| Starting with populated C visible, retract “c” while keeping C visible | = | = | b | = |
| Starting with populated C visible, remove C without retracting “c” | = | = | b | = |
| Remove B without retracting “b” | = | a | a | ∅ |
| Starting with B absent and D still routed to B, attach populated B | = | b | b | b |
| Retract route D→B | = | = | = | ∅ |
| In one commit replace route D→B with D→A | = | = | = | a |
| Replace route D→B with D→C while C is missing | = | = | = | ∅ |
| Starting with D routed to missing C, assert “c” as C’s first write | = | = | c | c |
| While D routes to B, assert or retract an unrelated attribute in B | = | = | = | = |

**Cross-checks that a single elected title would hide:**

- Run the fixture with a starred title. AB starts with {a, b}. Retracting “a” withdraws it even while newer “b” remains. With the *same* title x in both layers, withdrawing A or its fact leaves x supported by B. An explicit layer coordinate drops (x, A) and retains (x, B).
- Keep B visible and switch D from B to A. A later B-only title edit cannot change D. If a second document still routes to B, its B edits must continue to be observed. Retracting the last route must still leave the route premise subscribed so the next assignment is discovered.
- Extend Route to derive the route from an unrestricted premise. Now even discovery of routing layers may matter. Its cost can approach All. For an unstarred title a losing fact can be invisible today and become the winner after a later retraction.
- Update a route and its target in the same commit. After settling, deliver the final joined answer. For multiple commits coalesced before a settle, compare with the final visible snapshot. Removing and reattaching the same name with different contents must use the new contents even when both stores have the same local sequence number.
- Assert or retract through another handle, sync a changed durable pointer, and repeat the first-write case during initial subscription setup. Use the supported scheduling contract of each entry point and record who schedules the poll. A scheduled poll must see the correct visibility and contents together.

### L13. Implementation plan and evidence

**Starting point checked at main c8d43f62.** The stack already shares an evaluation among readers, coalesces poll requests, and polls the registered evaluations on settle. External writes can require the embedder to schedule a poll. The branch evaluator already maintains a demand cover (index ranges read, including empty scans), compares memory sequences and durable heads, and can skip irrelevant edits, maintain affected entities, or recompute. A durable head moving uses a fresh evaluation. These mechanisms make a useful starting point. Source inspection alone does not establish that each L12 event is recognized. [Stack scheduling and delivery](https://github.com/dialog-db/dialog-db/blob/c8d43f62/rust/dialog-repository/src/stack/subscribe.rs) · [Branch subscription evaluator](https://github.com/dialog-db/dialog-db/blob/c8d43f62/rust/dialog-repository/src/repository/branch/subscription.rs)

1. **Establish a baseline.** Run L12 first through the repository subscription API with one-shot reads as the oracle, then through notation as lowering becomes available. Separately assert expected rows from the table so a shared bug in both paths fails. Record poll scheduling, evaluations skipped, incremental maintenance, full recomputes, scanned rows, allocations and instructions. Distinguish “delivered nothing” from “performed no query work.”
2. **Track visibility and source identity alongside existing data dependencies.** A layer change must identify the affected name, including creation, disappearance, replacement and durable repointing. Exact/finite reads retain dependencies on absent names; open reads retain a dependency on visible membership. Publish membership and content consistently and retain enough change information across coalesced polls. If history is unavailable, rebuild from a current snapshot. Review #1001’s probes and #1004’s demand-cover and pointer work against #1012’s layer lifecycle. Reuse compatible pieces; the older declaration and selection rules need separate review. [Probes](https://github.com/dialog-db/dialog-db/pull/1001) · [Resolution dependencies](https://github.com/dialog-db/dialog-db/pull/1004) · [Layer lifecycle](https://github.com/dialog-db/dialog-db/pull/1012)
3. **Start with correct invalidation.** For fixed subscriptions reject disjoint names before touching their data. For open subscriptions, treat attaching a populated layer as a batch of additions and detaching it as a batch of removals. Update the affected subjects and joins incrementally. Compare the full-evaluation counter before and after each catalog event, including coalesced events. A membership change alone must never require rebuilding the entire answer. Scope ordinary fact edits by existing data demand. A scheduled poll can be cheap; global reevaluation on every layer event would fail L11. A per-name subscriber index is an optimization candidate if early rejection at poll time is too expensive.
4. **Maintain query-selected dependencies.** Keep demand for the route-producing premise even when it currently returns nothing. Record the selected (subject, layer) dependencies, including selected-but-absent layers. On a route change, remove obsolete support and evaluate new targets against the same snapshot before delivering. Shared dependencies can be conservatively retained or reference-counted. Start with a correct rebuild of affected joins and use existing incremental maintenance where verified.
5. **Prove cost and correctness together.** Run L11’s fixed-path benchmarks against the baseline, varying unrelated layer count and event rate. Also vary selected-name count, route churn and number of documents per route. For open reads measure the cost of adding an empty layer versus attaching a large populated one. Gate static-path changes on the existing performance policy. Optimize broader queries from measured work; a full rebuild is a fallback, never a required observable outcome.

### L14. What “newer” means across layers

The earlier examples specify the order the read should observe. Their use of “newer” does not establish that the current write path can produce that order. Proposed minimum guarantee: if a write is made against a snapshot containing titles A and B and is intended to succeed the observed title, its new claim must outrank both under an unqualified `last` read of that snapshot plus the write. Only the exact destination layer is mutated. Concurrent writes from incomparable snapshots still need the regular deterministic election. A write made later by wall clock has no such guarantee about an unseen candidate.

| Case | Required observation for the proposed guarantee |
|---|---|
| Equal-edition durable titles | Edit the elected title in its own layer. Its untouched rival cannot reappear in response to that edit. Repeat with two session layers and values chosen to reverse the value-hash order. |
| Unequal durable histories | A has the title at edition 40, B at 2. Read both and write the replacement to B. The bare read sees the replacement; A alone still shows its original. |
| Unrelated commit | Advance B’s pointer by editing a different entity. The relative standing of its old title stays unchanged. |
| Real concurrency | Two disconnected replicas edit after the same read. After sync both elect the same title; an edit observing both then wins. Verify both pull orders and a cold reopen. |
| Session boundary | A session edit observing a durable title wins locally. A subsequent durable edit observing the session edit also wins locally. A cold replica can order the durable edit using durable evidence alone. Discarding a session removes its support. |
| Replay and publication | Replaying an unchanged logical write during layer reconciliation preserves its election standing. A failed publish exposes neither an updated pointer nor a new visible standing. Reads staged in the transaction agree with the successful commit. |

**Design to evaluate.** For durable layers under one primary, assign newly asserted claims a common logical standing derived from the primary publication that made the write visible. Keep the layer-local revision for storage history. Bind the standing immutably to the particular assertion or originating revision and persist it with the atomic primary publication. Check multi-layer writes in one dispatch, amendments, retries, and reconciliation before choosing a representation. A current pointer’s standing alone is insufficient. Independent or imported histories require an explicit rule for which observations a subsequent write incorporates. Watermarks can summarize recorded observations. A DAG walk can recover only edges actually recorded. Keep observation used for election separate from supersession that retracts data.

For session participation, prototype an immutable local write stamp that advances past observed durable and session stamps. A durable write that must win after observing a session needs a verifiable durable standing sufficient for independent replay, without depending on retrieving an ephemeral parent. Verify how the primary can allocate or validate such a stamp within the edition rules. Compare this with a local overlay policy if durable retention of the observation is undesirable. No mechanism is selected yet.

## 3. Alternative definitions and ranked variants

Each valid body can contribute one candidate per subject to an unstarred concept. Elect a whole candidate across definitions. With a ranked sentinel use its variant rank first. For equal rank, or in the absence of a sentinel, use Dialog’s regular election and tiebreaker. Losing candidates still matter when the winner is retracted. A starred concept can expose the distinct records.

### A4. One name defined two ways

**Open, for the maintainer (2026-12-13).** One relation name can arrive
with two meanings, and two replicas can each write one; they meet only
after a merge, where nothing can be refused.

| Case | Example |
|---|---|
| A claim and a concept of one name | `(claim (:todo/summary text) …)` here, `(concept (?t :todo/summary {:title ?x}) …)` there |
| A stored relation and a view (a shape) | a rule stores `:todo/summary`; a view keeps it as a shape |
| Two types | `(claim (:todo/summary text) …)` here, `(claim (:todo/summary integer) …)` there |
| Two definitions, one name, same type | A1: already defined (both are sources, one elected) |

Local authorship can still be refused at check, where the author can
act: that is where `ShapeError::Stored` and the type clashes live. The
merged state needs a defined, working meaning.

| Option | Reads | Typed reads | Views | Subscriptions open before the merge |
|---|---|---|---|---|
| Co-exist: every definition is a source of the relation, as A1 makes two concepts | a read sees facts of every source; unstarred elects one whole candidate by A1 | a typed read keeps the candidates of its type and skips the others, as a scan skips a value of another type | a shape over a name that is also stored reads the shape's premises and the stored facts as two sources | keep running; a new source appears as new candidates |
| Deterministic winner: one definition wins by a total order (the newer installation by standing, then the rule identity) | only the winner's | the winner's type | the winner | the loser's subscriptions see their relation change meaning; they keep running but answer the winner's rows |

Recommendation: co-exist, consistent with A1/A2 ("one relation, several
sources, one elected value a subject") and with "data never breaks a
working system": nothing that ran stops running, and a typed read keeps
its type. The check reports the conflict to a local author ("`:todo/summary`
is also a concept on this branch"), never refuses what arrived. Not
built until he chooses; today the merged state is pinned by a test of two
peers (`check_state.rs`, `it_breaks_neither_a_shape_nor_a_rule_it_did_not_know_reads_it`):
both still open and read.

### What a read elects, and what it determines

**Decided, 2026-12-13.** The maintainer's statement of 2026-12-13: a relation without `*` has one winner per subject, decided across layers by last, then the regular tie-break, as ordinary facts are; an author picks another strategy explicitly. This settles L9's interpretation. One row per read form: what the read elects one value over, how a tie breaks, and so whether, for a view's row, the value is **determined** by the variables already fixed (and so not part of the row's identity: a change of it is a `set` in place) or is identity (a second value is a second row). Whatever the table says, data never makes a subscription fail. `design/views/differential-subscriptions.md` §3.1 applies this table and does not restate it. Each test is in `rust/dialog-notation/tests/`.

| Read form | Elects one value over | Tie-break | Determines its value? | Test |
|---|---|---|---|---|
| Unstarred claim, bare, `(?t :todo/status ?s)` | the subject, across every layer the read sees | last, then the regular tie-break. Today a durable layer's claims stand by that layer's own edition: there is no common standing across layers until L14's mechanism is chosen, so claims at equal editions in two layers fall to the tie-break. **Open, for the maintainer with L14:** two replicas that each write the same values into two layers of their own, independently, can elect different winners until they sync those layers, since each version (and so each tie-break) differs; once one pulls the other's layers they elect alike | yes, from `?t` | `election.rs` `an_unstarred_claim_read_bare_elects_one_value_across_layers`; two replicas: `an_unstarred_claim_written_by_two_replicas_elects_one_value_on_both`; `two_layers_at_equal_editions_break_their_tie_alike_on_two_replicas` (two replicas that declared the layers in opposite orders, each writing one and receiving the other, elect alike) |
| Unstarred claim, `:in ?layer` with the layer free | refused at check, `Error::EveryLayer`, whatever order the premises are in (the layer counts as bound only where a premise produces it: a fact read naming it elsewhere than as its layer, a formula's output from produced inputs, or an equality whose other side is produced. A read's own `:in`, a starred read's included, a type premise, an equality between two free layers, an `unless` and the head produce nothing. A starred read in the same free layer is no binding: the engine answers `(?t :todo/tag* _ :in ?layer) (?t :todo/status ?s :in ?layer)` with the status of every layer holding a tag, one row a layer, which is the unbuilt "every layer's value", so it is refused, `election.rs` `only_a_premise_producing_the_layer_binds_it`). The caller binds it where the layer is a field of the command a rule fires on: `(induce {:when #{(_ :grocery/toggle {:item ?item :layer ?layer}) (?layer claim/one {:the :demo.grocery/done :of ?item …})} …})` is accepted, the command's premise binding `?layer` to the layer the program sends (`layers.rs` `it_writes_back_into_the_layer_it_read_*`). A concept or rule whose layer is only a head field is refused even where every caller would pass the layer, `(concept (?t :todo/per-layer* {:status ?s :layer ?layer}) (?t :todo/status ?s :in ?layer))`: the check sees the definition, not its callers, and a caller that leaves the field free would read every layer. A read without `*` is single-valued (the maintainer, 2026-12-13). An unstarred claim cannot be read starred today (`:todo/status*` is `Error::Misnamed`); every layer's value is read through a starred relation declared for it, and a spelling for "every layer's value of an unstarred claim" is a proposal for the maintainer below | — | — | `election.rs` `an_unstarred_claim_read_in_a_free_layer_is_refused`; `determined.rs` `it_refuses_a_read_in_a_layer_nothing_binds`; `layers.rs` `it_writes_back_into_the_layer_it_read_on_a_volatile_stack` (the command binds the layer) |
| Unstarred claim, `:in ?layer` bound by another premise (L8) | the subject in that one layer | last within the layer, then the regular tie-break | yes, once the routing read fixes `?layer` | `election.rs` `an_unstarred_claim_read_in_a_bound_layer_elects_that_layers_value` |
| A concept field `(max ?rank)` (A3) | the subject, across every candidate of every definition | greatest by Dialog's scalar order, then the ordinary cardinality-one election | yes, the whole record | `election.rs` `a_field_elected_by_its_greatest_value_is_one_record_a_subject`; view: `conformance.rs` `it_sets_an_elected_title_in_place_when_it_is_renamed_or_its_layer_hidden` |
| `:in (max ?layer)` | not built: it needs layers to carry a variant to rank by | — | refused at check, `Error::Unbuilt` | `election.rs` `a_field_elected_by_its_greatest_value_is_one_record_a_subject`; `accepted.rs` |
| Starred claim, `(?b :board/tag* ?g)` | nothing: a collection of every value | — | no: the value is identity; a root that shows it is refused, `Undetermined` | `election.rs` `a_starred_claim_is_a_collection_of_every_value` |
| Claim of a record or a scalar declared `:cardinality :many` without a star | refused at check, `Error::Cardinality`, naming the starred name: many is said with the star alone. A command's claim, which the notation writes many with no star, is exempt, as is one written out in full in the `control` layer | — | — | `star.rs` (record and scalar refused, command declared); `election.rs` `a_starred_claim_of_a_record_keeps_every_value`; `determined.rs` `it_refuses_a_root_showing_a_starred_record` |
| Unstarred concept, one definition | the subject: its claim is cardinality one | last, then the regular tie-break | yes, every field | `election.rs` `an_unstarred_concept_of_one_definition_is_one_record_a_subject` |
| Unstarred concept, several definitions (A1/A2) | the subject, across the candidates of every definition, elected whole | ranked first (A2, not built: a sentinel is refused at check, `Error::Unbuilt`, `determined.rs` `it_refuses_a_ranked_sentinel_it_does_not_elect_by`), then the regular election: last, then the tie-break (A1) | yes, every field | `election.rs` `an_unstarred_concept_of_two_definitions_elects_one_whole_record`; `determined.rs` `it_elects_one_card_across_two_definitions_of_an_unstarred_concept`, `it_refuses_a_ranked_sentinel_it_does_not_elect_by` |
| Starred concept | nothing: a collection of every record | — | no: the record is identity | `election.rs` `a_starred_concept_is_a_collection_of_every_record`; a starred concept whose head holds a tree, with no repeat inside, is a tree a match, read by select; no shape is kept for it, so it is not subscribed (`a_view_holds_one_page_and_a_tree_head_follows_the_star`) |
| Keyed collection entry, `(?l :list/item {?k ?t})` | nothing: a collection of entries; the key orders the row | a member under two keys stands once, at its least key, on every replica | no: `?t` is identity, `?k` its order; a key change alone is a `move`, a key added below the member's least key too | `determined.rs` `it_stands_a_member_under_two_keys_at_its_least`, `it_stands_a_member_written_under_two_keys_at_its_least`; `conformance.rs` `it_moves_a_row_whose_key_changes_alone` |
| Positional relation entry, starred, `(?l :list/item* {?at ?t})` | nothing: an ordered bag; several members may stand at one position and none overrides another | members at one position stand in the order of the member | no: `?t` is identity, `?at` its order; a change of position alone is a `move` | `positional.rs` `it_stands_both_members_written_at_one_position`, `it_moves_a_member_to_a_new_position` |
| Positional relation, unstarred, `(claim (:list/slot {position entity}) :app.list.slot)` | refused at check, `Error::UnstarredPosition`, naming the starred name: a position holds every member written at it, as the engine keeps a sequence | — | — | `positional.rs` `it_refuses_a_positional_relation_without_a_star` |
| Formula, `(?x boolean/not ?y)`, a record formula, `coalesce` | — | — | its output, once every input is determined; never its inputs. A head field of a relation holding one value a subject that one definition leaves undetermined, the two-score board `(?b :board/score* ?x) ({:of ?x :with 1} math/sum ?s)` showing `?s`, is refused at check for every deduction's head, concept, rule or view alike; an `induce`'s head is not asked this, since it writes, and several writes of one cell in one commit are settled by the commit's own election, the same on every replica (`ShapeError::Undetermined`, naming only what these heads accept and run: a concept electing by `(max ?s)`, read in its place; a read of a relation holding one value; a spread of rows, `[... #{?s}]`): no implicit winner within a definition. `(min ?s)`, `(distinct ?s)`, `(count ?s)` and `(list ?s by: ?k)` are not accepted in a concept's, a rule's or a view's head today, so the message does not name them | `determined.rs` `it_refuses_a_root_showing_a_formula_over_an_undetermined_input`, `it_refuses_a_concept_head_one_definition_gives_several_candidates`; `election.rs` `the_remedies_an_undetermined_head_names_are_accepted_and_run`, `it_tells_rows_apart_by_the_input_of_a_formula_they_show`, `it_keeps_a_row_for_each_score_a_formula_sums` |
| Equality, `(?b = ?a)` | — | — | either side, from the other | `determined.rs` `it_determines_one_side_of_an_equality_from_the_other` |
| Blank subject, `(_ :todo/title ?t)` | every subject's value: one a subject, but no subject is fixed | — | no; root refused, `Undetermined` | `determined.rs` `it_refuses_a_root_showing_a_read_of_a_blank_subject` |
| Optional read, `(?t :todo/note (option ?n))` | as the read it wraps, or nothing | as the read it wraps | as the read it wraps: one value or none | `election.rs` `an_optional_read_of_one_value_a_subject_is_determined` |

The check-time refusals among these rows are rows of `accepted.rs` too. A `view`'s relation holds one page a subject: a starred view is refused, `Error::StarredView`; a tree a subject holds several of is a concept or rule whose head holds the tree, on the same shape machinery (`election.rs` `a_view_holds_one_page_and_a_tree_head_follows_the_star`).

**Proposal for the maintainer: every layer's value of an unstarred claim.** Today the star belongs to the declaration, so the only way to read one value a layer is a second, starred claim of the same attribute, which is a second declaration of one attribute. The smallest addition: let a read name a layer variable with `*` on the read alone, `(?t :todo/status* ?s :in ?layer)`, meaning "this relation's value in every layer, one row a layer", accepted only together with `:in ?layer`. Not built; flagged.

### A1. No sentinel

```clojure
(concept (?d :doc/card {:title ?t}) (?d :doc/imported-title ?t))
(concept (?d :doc/card {:title ?t}) (?d :doc/edited-title ?t))
```

**Built, 2026-12-13** (`tests/determined.rs`): a concept's claim is cardinality one unless starred, and the engine's ordinary election picks the whole candidate. **Accept both definitions.** If imported yields an older A and edited a newer B, read one card with B. Reverse installation order and obtain B again. At equal standing the result must agree with the ordinary tiebreaker for the candidates. Retract the winning support and read A. Run the same case with definitions supplied by separate documents.

### A2. Ranked sentinel in the head

```clojure
(concept (?d :doc/card {:state ([:draft :published] ?state) :title ?t})
  (?d :doc/local-card {:state ?state :title ?t}))
(concept (?d :doc/card {:state ([:draft :published] ?state) :title ?t})
  (?d :doc/shared-card {:state ?state :title ?t}))
```

**Not built.** A sentinel in a concept head is refused at check until it is. Fixture: local yields newer draft “Working”, shared yields older published “Release”. For a highest-ranked sentinel, expect exactly the published record with title “Release”. With two published candidates use the ordinary election. Retracting the shared candidate reveals the draft. Installing the definitions in reverse order or receiving the same evidence from replicas in opposite order gives the same result. If both candidates project the same record, removing just one support keeps that record visible.

### A3. Maximum field in a concept head

```clojure
(concept (?todo :todo/visible-title {:rank (max ?rank) :layer ?layer :title ?title})
  (?layer :layer/visible true :layer/rank ?rank)
  (?todo :todo/title ?title :in ?layer))
```

Each body match supplies a candidate record. Group candidates by subject across definitions of the relation and use Dialog’s scalar `max` ordering on the designated field. Return the entire winning record, including its rank. At equal maximum ranks apply ordinary cardinality-one election to the tied records. With no candidates the subject has no answer. The resulting concept is single-valued and needs no `*`. A many-valued input relation retains its star. The rank variable needs no binding from the caller.

For Milk with Base at 0 and Draft at 1, emit Draft’s title and layer together. A different todo with a title only on Base still emits its Base record. Hiding Draft, retracting its title, or removing its last supporting definition reveals the next eligible title. Hiding every candidate withdraws the row. Completion is elected separately over layers that supply a completion value, including false. A filter on the elected title tests the winner after election. A record head with two `max` fields has no specified ordering between them and is refused.

## 4. Conformance procedure

For each accepted read case, compare the current subscription result with a fresh one-shot read after each committed change. For rejected documents, run the compiler before supplying facts and check that the diagnostic points to the offending source. For repairs, run the amended document and verify the specific resulting shape. Exercise election with reversed installation and delivery order. For L7 through L10, install the subscription before the newly relevant layer exists. These are proposed integration gates; this draft has not been executed against a compiler.

## 5. Second-pass findings and open decisions

| Boundary | Case that distinguishes implementations | Recommendation or decision needed |
|---|---|---|
| Unrestricted vs. finite syntax | A todo routes to a named session created tomorrow, after the document was compiled. | Support both lookup and discovery of names unavailable at compile time. Choose either omission or an explicit unrestricted marker. If literal `[...]` is chosen for an open domain, distinguish it from the empty variant list `[]`. |
| Dynamic routing can multiply rows | Change L8’s routing premise to a starred relation, with two eligible layers supplying different statuses for D. | Each individual lookup still elects one value in its bound layer. C2 applies if both values reach an unstarred head. Add a pick, fold, or starred head. |
| Runtime layers outside a finite domain | A routing premise supplies A on one firing and an excluded B on another. | Specify intersection for reads and the failure policy for writes. Prove membership statically where possible. Never redirect B to a fallback. |
| Provenance and duplicate values | A starred status is identical in two layers. Retract it from one. | Pin the projected value as still present. Specify duplicate/provenance behavior when the layer itself is requested. |
| Witnesses and standing | C1 has two witnesses of different standing and competes with another definition under A1. Removing the newest witness can change the elected card although existence stays true. | An early-exit optimization must preserve any standing used downstream. Decide whether canonicalizing a dead variable to a wildcard preserves stored rule identity as well as answers. |
| Folds on empty input | An independently bound D has zero tags; another document is discoverable only through its tags. | Specify whether the first gets an empty set under premise-level `distinct`. An aggregate cannot invent a subject in the second case. Pin empty-input behavior for `last` separately. |
| Recursion through a fold or pick | A card’s winning status contributes to the facts that determine that same winner. | Define which dependency cycles are accepted. Initially diagnose unsupported cycles and allow stratified uses. |
| Agreement between definitions | Two documents rank the same sentinel field in opposite orders, or name different sentinel fields. | Validate the election contract across installed definitions. Specify replacement and rollback so a rejected definition cannot change existing answers. |
| Election ties for derived records | Two constant candidates have no supporting fact standing, or derive from exactly the same input facts. | Verify that regular election orders whole derived candidates deterministically here too. Pin an actual fixture before specifying a new tie rule. |
| Subscription changes in one commit | The last old witness is removed and a replacement added in the same commit. | Compare results at commit boundaries. A continuously supported record should have no logical remove/insert pair. |
| Read scope vs. supersession | A session write narrows a multi-layer claim while the visible winner lives in memory. | Test that the memory claim survives. Specify which concurrent claims within the target layer the replacing write supersedes against the existing storage contract. |

Source context: [design journal](https://github.com/dialog-db/dialog-db/blob/design/layer-resolution/design/layer-resolution/journal.md), [layer election implementation](https://github.com/dialog-db/dialog-db/pull/1009), and [star implementation](https://github.com/dialog-db/dialog-db/pull/1020). Later maintainer clarifications in this design discussion govern the examples above.

## 6. Calls made on the maintainer's behalf

Each of these was decided by the supervising session so that work could proceed. Any of them can be overruled; the alternative and its cost are stated so that overruling is cheap.

| Date | Call | Alternative not taken | Why |
|---|---|---|---|
| 2026-12-11 | The discovery record of a session layer or channel is a `dialog.layer/type` fact in the stack's own `session:` layer, living as long as the layer does (L0). | A separate relation, or a record in the primary. | The maintainer asked for records in `session:`. Reusing the attribute a memory declaration uses lets one query list every layer. A record in the primary would sync a local layer's existence to other replicas. |
| 2026-12-11 | In the engine, a write or rule head that names no layer goes to the branch the stack is opened on (`memory:`), the same place it goes on a bare branch. In the notation, a write must still resolve to one layer (L5). | Refuse a layerless write in the engine as well. | Maintainer's suggestion, 2026-12-11. A stack is a branch with layers added, so the branch is the one home that needs no name; a stored rule then means the same with and without a stack, and no stored rule changes identity on upgrade. Cost: the unnamed destination is the durable, synced one, so a forgotten layer in Rust code publishes; the confidentiality check on writes (#1021) is what catches that, not this default. |
| 2026-12-11 | A rule head that names an undeclared `memory:<name>` fails the dispatch (L0). | Drop that head and commit the rest (#1004, part D). | A dropped head hides a routing mistake: the todo notebook would lose an edit without a trace. Section 5 already says a write is never redirected. Cost: one bad route fails the whole command. |
| 2026-12-11 | The retired `(query ...)` definition is removed, with its compatibility code; fixtures that use it move to `concept` and `select`. | Keep accepting it for older fixtures. | Maintainer's decision: nobody built on it. |
| 2026-12-11 | `entity/from` has one derivation, the engine's (`dialog_query::formula::entity`, from the seed and the record's own reference). The notation calls it and keeps no chain of its own. | Keep the notation's earlier chain (seed, sorted keys joined, each value). | The two disagreed after the stacks were merged (14 tests). The engine's is a later, deliberate fix: under the joined-keys chain two records whose text keys split the same words differently named one entity. Two derivations would let a sent command and the rule reading it disagree. Nothing released holds entities derived the old way. |
| 2026-12-11 | Retracting a rule withdraws every body stored for it, including one an earlier release stored (#974, on `main`). | Leave the earlier-format body behind, as two notation tests expected. | `main` decided this in #974; the notation tests predate it. |
| 2026-12-11 | Compatibility is owed only to what the v0.5.0 release could store: rule body format 3, the `control:` name, declared session layers and channels. A rule v0.5.0 stored that derived rows there still upgrades and derives the same rows, unless its type admits nothing. Formats 4, 5 and 6 and everything else landed since get no upgrade path. | Carry an upgrade path for every format `main` has held. | Maintainer, 2026-12-11: nothing landed since 0.5 has shipped. Upgrade code and tests for unshipped formats are to be removed, as their own item. |
| 2026-12-11 | The post-0.5 rule-type corpus (111 format-4 bodies recorded from `main` at 625cb31) and its test are deleted (#1024). The format 4 and 5 decoding code stays until a separate cleanup removes it. | Regenerate the corpus from v0.5.0 in format 3. | v0.5.0 reads up to format 3, so no shipped replica holds any of those bodies. Regenerating is a larger job with its own value; it is not owed by this work. |
| 2026-12-11 | A view's event handler is written inline with the HTML spelling: `:onchange (:todo/rename! {:item ?t :title .target.value})`, or `{:assert (cmd …) :prevent-default true}` for options. Event paths come from the closed set `dialog-html` reads. The named `(event …)` declaration is stopped. | The named declaration `design/views/event-bindings.md` recorded as decided. | The maintainer chose the inline form on 2026-12-02 (after first leaning to named declarations) and confirmed it on 2026-12-11; the note was never updated. |
| 2026-12-11 | A change to the data reaches the page as the wire ops for what changed. The page is drawn from nothing only when it loads. | Redraw the whole page per change, as the first milestone 1 draft did. | The maintainer: incremental view maintenance is the point. |
| 2026-12-12 | Milestone 1 is done only on the general design, `design/views/differential-subscriptions.md`. A view is a deductive rule deriving a tree value. Every subscription emits the changes of its result in the result's shape, derived from the change and never by diffing. The view-specific lowering is deleted once the general path carries every fixture. | Finish milestone 1 on the view-specific bridge (`phase/ask/view.rs`, `with_view_plans`) and generalise after. | The maintainer: "I would rather do it now than half ass and rewrite again." Cost: milestone 1 lands later. Bridge patches such as G1–G6 and R2–R5 would be thrown away. |
| 2026-12-12, overturned 2026-12-13 | A keyed repeat names its key and order as options after the row: `(... X key: ?k by: ?o)`, both optional (`differential-subscriptions.md` §1). Overturned by the maintainer: a repeat takes no `key:` or `by:`; identity is natural and order comes from a collection (§3.1 there). | The key as a leading argument, `(... ?k X)`, told apart by arity. | `(... ?list)` is already a one-argument repeat whose row is a variable, so arity makes `(... ?a ?b)` unreadable; `by:` is already a named option. |
| 2026-12-12 | A repeat's value is the ordered sequence of its rows: spliced into a tuple where it is a tuple child, a vector where it is a field's value. Keys appear in change paths, never in the value; a host folding edits keeps identity beside the value. | A map keyed by identity. | A map loses the order `by:` gives, so "select value == fold of the edits" could not hold. A rule that wants the key in the value writes it into the row. |
| 2026-12-12 | A path step for a row is the repeat's slot (its field, or its static index in the tuple, the tag at 0) and then `(... KEY)`. | `(... KEY)` alone after the parent's path. | Ambiguous where a tuple holds two repeats or static children around one, `[:ul [:li "head"] (... A) (... B)]`. `Mount` already tells repeats apart by chain. |
| 2026-12-12, overturned 2026-12-13 | A repeat with no `key:` keeps its implicit identity (every variable it ranges over), and the analyzer warns when its row ranges over an entity and values read from it. Overturned with `key:`: the warning goes. | Make the key required, or default it to the first entity. | A rename under the implicit key is a remove and an add, which drops the focus of the input being typed into. The semantics stay; the warning names the fix. |
| 2026-12-12 | Milestone 1 ends at stage 4 (the todo page on the general path, the bridge and `with_view_plans` deleted). Stage 5 lands on the same integration branch before it merges to `main`. Recursion (stage 6) waits for the maintainer, between adjacency and a recursive call per node. | Ship stage 4 to `main` with `Markup`, `:html/render` and `Watched::poll`'s `Maintainer` still beside it. | The maintainer's rule is one rendering path. The note's earlier claim that a recursive select returns the nested tree contradicted the adjacency shape and is withdrawn. |
| 2026-12-13 | What a read through a relation determines follows the star: an unstarred relation, a concept or a claim of a record as much as an attribute, holds one value a subject (it elects one whole candidate, §3 A1/A2), so its fields are determined by the subject and are not part of a row's identity; a starred one is a collection, and its values are. | Determine a concept by analysing its definitions ("one definition whose premises fix every head field"). | The language already says it: the star is what the author wrote for one or many. An analysis of definitions would make a row's identity change when a second definition is added. If a fixture's toggle reads as a remove and an add, the fixture reads a starred relation where it means an unstarred one. |
| 2026-12-13 | Order comes through one abstraction both keyed collections and positional relations satisfy: an entry introduces the row's entity, its key or position orders the row, and a change of it alone is a move. Milestone 1's sidebar and todo list order through positional relations, `{position entity}` (done 2026-12-13: `tests/fixtures/layered-todo.clj`; two replicas creating or reordering layers at once converge to one order, `tests/layered_todo.rs`). | Order the sidebar by an integer rank, or wait for the positional spelling before milestone 1. | The maintainer asked that order lean on positional relations because they converge across replicas; the keyed collection carries milestone 1 meanwhile through the same mechanism. |
| 2026-12-13 | A row's determined variables are computed only from what the engine enforces at read time: a read of a claim of cardinality one, the declared cardinality (a concept's claim is one unless its name is starred, and an explicit `:cardinality :many` is honoured whatever the star; since the worker call below, a document can no longer write `:many` without a star, so this matters only for a command's claim); a formula's output once every input is fixed; either side of an equality. A blank subject, `:in` over a free layer, an order or inequality, and an entry fix nothing. Overrides the 2026-12-13 row above where they differ: the star decides only where no cardinality is declared. | Decide by the star alone, as the row above says. | A row determined by something the engine does not enforce breaks when data disagrees: an unstarred claim declared `:many` holds two values, and its row would have had to fail at poll. Determined must be a promise the engine keeps. |
| 2026-12-13 | Data never makes a subscription fail. The run-time `LowerError::Undetermined` is removed: where data offers a row two values the check could not rule out, a member under two keys of one collection, the row stands once, at its least key. | Refuse at poll (as before), or show the member twice. | A working page must not break on a replica's write, and two replicas that merged the same facts must show the same thing; the least key is deterministic and needs no coordination. The conformance oracle now reports a collapse or a duplicate. |
| 2026-12-13 | A1 is built as cardinality-one concept claims, the engine's ordinary election choosing the whole candidate across definitions. A2's ranked sentinel is not built; its spelling stays refused at check. | Build A2 in this stage. | A1 needs no new machinery once the claim says one; A2 needs a variant order the engine does not have. Refusing it keeps the rule that what is accepted runs. |
| 2026-12-13 | The branch's session store refuses a `dialog.layer/type` no stack can build (`DialogCorpusError::UnbuildableLayer`), as a commit does; a declaration written into any layer but the primary is refused at commit, `CommitError::InvalidPlacement`, since no stack reads it there. A declaration a pull brought is still set aside, and the program retracts it by an ordinary commit. | Make `Branch::overlay` crate-private and plant set-aside declarations through a sync fixture. | The notation's live reads go through the public overlay, so it cannot go private; refusing at the write keeps the store and the commit agreeing on what a stack can build. |
| 2026-12-13, worker call, to confirm | The singular check (no implicit winner within one definition) applies to every deduction's head, concept, rule and view, and not to an `induce`'s: an induce writes, once a match, and two matches writing one unstarred cell in one commit are settled by that commit's election (the greater value hash at one version), the same on every replica, which is the regular election of stored facts the 2026-12-13 row above keeps. | Refuse an induce head whose written value its body leaves undetermined, as a deduction's is. | A deduction's head is read, and an undetermined field is several winners a read would have to choose between; an induce's head is written, once, and what is stored is elected as any two writes are. Refusing it would refuse a rule that copies each of a subject's many values into one cell, whose outcome is defined. |
| 2026-12-13, worker call, to confirm | By the star rule, `:cardinality :many` without a star is not legal for a claim a document writes, a record's as much as a scalar's (`Claim::unstarred_many`, `Error::Cardinality`); the record exemption is removed. A command's claim stays many with no star, as the notation's expansion of `command` writes it; a document writing that claim out in full, `:in :control` or not, is refused (closed 2026-12-13 after review: an exemption by layer let any document write an unstarred many claim into `control`). `grocery.clj`'s item, meant as one record of each item, is unstarred with no cardinality; record claims fixtures marked `:many` while meaning one a subject (views' markup, concepts' records) drop it. | Keep a record many with no star (the earlier exemption), and restore `grocery.clj` to `:many`. | The star is what the author wrote for one or many (the 2026-12-13 rows above); a record exemption made an unstarred read many-valued for records alone. Restoring `:many` would make the grocery view refused (`Undetermined`), so it would have to change instead. |
| 2026-12-13, worker call, overturned 2026-12-13 by the maintainer (row below) | A rule this replica writes whose head asserts `dialog.layer/type` into a layer other than the primary is refused at the commit, `CommitError::InvalidPlacement`, and nothing is written. A head that names its layer by a variable or by `active:` is refused too, since it can land in any layer; a head naming no layer, or `memory:`, writes into the primary and is installed. The same rule arriving from a peer is not refused, and what it derives lands where it puts it (`stack.rs` `it_refuses_a_rule_declaring_a_layer_into_a_layer`, `it_commits_what_fires_a_pulled_rule_declaring_a_layer_into_a_layer`). | Refuse only a constant non-primary layer, and let a variable layer through to land wherever it fires. | What is accepted must run: a declaration in a layer takes no effect, and a variable layer is one the check cannot rule out. Refusing at install is where the author can act; a peer's rule cannot be refused, so the read side tolerates it. |
| 2026-12-13, maintainer | A rule head whose layer is a variable is accepted: the body binds it, which layer it is cannot be known from the rule, and the todo's own rules write that way. At install, a rule this replica writes is refused, `CommitError::InvalidPlacement`, only where its head asserts `dialog.layer/type` into a constant layer other than the primary, what is knowable from the rule alone. A head into a variable layer is installed; a firing that lands the declaration in the primary declares the layer, and one that lands it in another layer is set aside whole and reported under `dialog.rule/set-aside`. No other install check refuses a variable head layer: the engine refuses only a blank layer or a variable the body never binds to an entity (`TypeError::HeadLayer`) (`stack.rs` `it_refuses_a_rule_declaring_a_layer_into_a_layer`, constant layers; `it_accepts_a_rule_declaring_a_layer_into_a_layer_it_binds`). | Refuse a variable layer at install as well (the worker call above). | Refusing it refused rules whose every firing may land in the primary, and the derive step already sets aside the firings that do not. |
| 2026-12-13 | An analyzer that does not know the rules another analyzer on the branch installed, or rules a pull brought, breaks nothing: it is the check's view, and the branch reads every stored rule (`tests/check_state.rs`, two analyzers on one branch). | Load every stored rule into each analyzer on open. | Verified, not assumed; loading is a cost with nothing it fixes today. |
| 2026-12-13 | L9's interpretation of the layer coordinate is decided, with the election table of §3: a relation without `*` has one winner a subject, decided across layers by last and then the regular tie-break; `:in ?layer` free elects one a subject and layer; bound, the one of that layer. Another strategy is the author's to pick explicitly (`(max ?rank)`; `:in (max ?layer)` once layers carry a variant). | Keep it "proposed" and let each consumer interpret it. | The maintainer's statement of 2026-12-13, "so I don't have to relitigate again"; each row now names its test. |
| 2026-12-13 | The election table states the maintainer's rule, last across layers; the engine keeps its present standing, each durable layer's own edition, and the table says so in the bare row. No cross-layer standing is built on this branch. | Build a common standing for durable layers under one primary now (L14's "design to evaluate"). | L14 records that no mechanism is selected and lists six cases any mechanism must pass; choosing one is a storage decision for the maintainer, not a side effect of milestone 1. Determination does not depend on it: one value a subject either way, and the tests pin that an edit in the winner's layer wins and is a `set` in place. |
| 2026-12-13 | No implicit winner within one definition: a head field of a relation holding one value a subject that the body leaves undetermined is refused at check, for every rule head (concept, rule, view), naming `(max ?x)`, `(min ?x)`, `(distinct ?x)` or a repeat (corrected 2026-12-13: only a concept's `(max ?x)`, a single-valued read and a repeat are accepted in these heads, so the message names those alone). Stored data that gives one slot two values still meets the regular election of stored facts, never a failure. | Let the root elect one candidate, or build starred views to hold them all (the coordinator's earlier message). | The maintainer, 2026-12-13: views must not be special, and an author who meant one value says how to pick it. |
| 2026-12-13 | A read of an unstarred relation `:in ?layer` with the layer bound by nothing is refused at check, `Error::EveryLayer`; L9's middle row is withdrawn. | Elect one value a subject and layer (L9 as proposed). | The maintainer, 2026-12-13: a read without `*` is always single-valued. |
| 2026-12-13 | A `view` with a starred head is refused at check, `Error::StarredView`; a tree a subject holds several of is a concept or rule whose head holds the tree. | Mount a starred view as a root level of several trees. | The maintainer, 2026-12-13. `view` then adds only the page's reading of its markup. |
| 2026-12-13, overturned 2026-12-13 | A positional relation is declared `(claim (:list/item* {position entity}) :app.list.item)` and read `(?l :list/item* {?at ?t})`, the maintainer's spelling, the star his. Its key type is `position`; the star decides how many members a position holds, as for every relation: starred an ordered bag, unstarred one elected (overturned by the collection-claim row below: an unstarred positional relation is refused). A position is made by the engine's `dialog/position`, `({:member ?t :after ?lo :before ?hi} dialog/position ?at)`, `""` an open end: first between `""` and `""`, last after the greatest (a concept `(max ?at)` over the relation), between two between theirs; a move retracts the member at its old position and asserts it at the new. A key that is no position is refused at the write, `Error::Unpositioned`. | Refuse the unstarred form; or give `{position entity}` many a position whatever its star. | Coherent and the rule that a relation without `*` holds one value: the legacy cardinality-one positional read, one of two members at a position elected, is exactly it. Refusing it would make the star mean something else for one key type. No new formula: `dialog/position` exists in the engine and is named as the other engine formulas are. |
| 2026-12-13 | A peer's member at a key of a position's shape that no `dialog/position` makes (`Zz`) is read and ordered by its text, deterministically on every replica; it is not reported. | Set it aside and report it. | The engine stores and orders any position-shaped name in byte order, so the read never fails on it and two replicas agree; nothing about it is unusable. Flagged: whether such a member should be reported. |
| 2026-12-13 | The coordinator's 2026-12-12/13 rows that made `(... X)` the decided repetition form and removed implicit repetition (§3.2 of `differential-subscriptions.md`) are reopened: the form is undecided (`differential-subscriptions.md` §3.11 compares the candidates), `(... X)` keeps working meanwhile, and stage 5's "cardinality-many only as written repeats" is on hold. | Keep `(... X)` as decided. | The maintainer never decided `(... X)`; his earlier rule (human.md, 2026-12) borrowed Tonk's repeated parts. |
| 2026-12-13, coordinator call, to confirm | A collection claim names the domain its entries are kept in, `(claim (:todo/item* {position entity}) :app.todo.item)`, since each entry is kept under `<domain>/<key>`, the key or position the attribute's name, as on `main` (`dialog_query::attribute::The::Collection`) and in Tonk (`{domain: "xyz.tonk.notebook", keyed: "sequence"}`). The star says how many values that one attribute holds: a positional relation is always starred (refused unstarred, `Error::UnstarredPosition`); a text- or keyword-keyed collection is unstarred where a key holds one value and starred where it holds many. An attribute-shaped `:the` on a collection is refused, `Error::CollectionAttribute`, and a bare domain on any other claim, `Error::AttributeDomain`. The notation's rewrite of an attribute into a domain (`member_domain`) is removed; what a collection stores is unchanged. A domain may be shared with ordinary attributes and other collections: a keyed read returns an ordinary attribute of the domain whose value fits the entry's type and skips the rest, a positional read returns position names only, and a text key equal to an attribute's name writes that attribute (`tests/collections.rs`). A separate domain is recommended. | Keep the attribute-shaped name and its rewrite; refuse a shared domain. | The maintainer, 2026-12-13: the stored shape is `<domain>/<key>` on main and in Tonk, so the claim says the domain it is; the star keeps its one meaning. On `main` an attribute descriptor's cardinality applies to each entry's cell in the same way. |
| 2026-12-13, maintainer's leaning 2026-12-13, to confirm | A repetition is written as a spread of rows, aligned with the spreads the notation has (`{... ?entries}`, `#{... ?effect}`, `?first ... ?more`): `[:ul ... {?at ROW}]` for the rows of a keyed collection or positional relation, ordered by the key `?at` of the entry that introduces each row (an ordered bag: rows at one position all stand, by identity; a key change alone is a `move`; a member under two keys stands once, at its least), and `[:ul ... #{ROW}]` for a set, in the order of the rows' identity. A field whose value is a spread alone holds its rows as a vector. Identity stays natural. `(... ROW)` is retired and refused at check, `ShapeError::Malformed`; a keyed spread whose key is not the introducing entry's is refused, `ShapeError::Unkeyed` (`differential-subscriptions.md` §3.11; `shaped.rs` `it_refuses_a_repeat_that_is_no_spread`; `view/shape.rs` `it_refuses_a_keyed_spread_whose_key_is_no_entrys`). Supersedes the 2026-12-13 row below that reopened the form; implicit repetition stays on hold. | Keep `(... ROW)`; a spread of a fold `... (list ROW :by ?k)`; a positional form `(at ?pos ROW)`. | `...` keeps one meaning, spreading what follows it; a fold's set semantics would merge equal rows; `(at …)` is a new form in three places where the entry already carries the order. |
| 2026-12-13, worker call, to confirm | A set spread, `... #{ROW}`, over the entries of a keyed collection stands in the order of its rows' identity, not of the entry's key, and the key is still no part of a row's identity (a member under two keys is one row). | Order a set by the entry that introduces its rows where there is one (`differential-subscriptions.md` §3.11's earlier candidate C). | "A set, no author order": with the entry order still applied, `{?k ROW}` and `#{ROW}` would say the same and the author's choice would be lost. |
| 2026-12-13, worker call, to confirm | A row moved to another parent in one frame, a card to another list, is one `move` of the row and its subtree, from the old path to the new (`differential-subscriptions.md` §1 example (i), §3.1, §4; `tests/conformance.rs`, `BOARD_EDITS`). §3.1 and §4 said a remove and an add until identity was global; a row's identity is its own variables, which no parent scopes, so it is, and the doc now says so throughout. | Keep identity scoped to the parent path and send a remove and an add. | The code and the conformance tests already make it a `move`, and §1 shows it; only the two later passages lagged. |
| 2026-12-13, worker call, to confirm | `LowerError::Counted` stays reachable after check, and is left for the legacy track: a legacy query view, `(query … (view …))`, that shows `(is ?n (count ?t))` compiles to a `Plan` with a count, which `Watched::poll` keeps but `Live::once` and `Watched::chains`/`frame` refuse (`view/leveled.rs`, `Leveled::new`). No `view` or shaped rule reaches it. | Refuse a count in a legacy query view at check now, or build counts in `Leveled::new`. | Refusing at check would break what `Watched::poll` runs today, and both go when the legacy track deletes `Plan`, `Maintainer` and the query-view spelling before the integration branch merges. |
| 2026-12-13, worker call, to confirm | A layer's rank in the layered todo is the greater of its positions, `(?layer :layer/rank {:at (max ?at)})`, since a concept's field elects only by `max` (A3; `(min ?at)` there is refused at check). Where concurrent moves left a layer at two positions, the sidebar shows it once at the lesser (row "Data never makes a subscription fail"), but its rank, which raise, lower and the title election read, is the greater, so its next lower can move it up on the page. The next move takes it off both positions. | Let a concept's field elect by `(min ?x)` as well, and rank by the lesser; or show a member under two keys at its greatest key. | A3 names `max` only, and the shape's least-key rule is decided; either alternative changes the spec, so it is the maintainer's. The state lasts until the layer's next move (`tests/layered_todo.rs`, `it_shows_a_layer_moved_to_two_places_at_once_once_at_the_lesser`). |
| 2026-12-13, coordinator call, to confirm | What a commit writes directly is refused at the commit. What a rule derives from it never fails the commit. A firing a commit would refuse is set aside: a head into a layer the stack does not hold, a head layer bound to no entity, a key of no text type or the wrong shape, a derived rule body that is no rule or that declares a layer into a layer, a derived `dialog.layer/type` of a layer no stack can build or written into a layer. The firing is set aside whole. So is a rule whose firings do not settle within the round bound: the rules still deriving in the last round are set aside, and the commit's rules run again without them (a rule the same commit installs itself is refused instead, `CommitError::InductionDivergence`, its writer being there to act). The commit lands, and `session:` says which rule and why under `dialog.rule/set-aside`, readable right after the commit (the rule-quarantine model); a snapshot commit says it in the snapshot's session overlay. A locally authored rule is refused where it is written only when the problem is knowable from the rule alone. | Refuse the commit, as before. | A rule a peer wrote, premised on what every commit stimulates, made every local commit fail (`UnboundLayer`, `InvalidRule`): data a replica did not write must never stop it committing. Tests: `stack.rs` `it_sets_aside_what_a_pulled_rule_derives_into_a_layer_the_stack_does_not_hold`, `it_sets_aside_a_rule_body_a_pulled_rule_derives`; `refuse_tests.rs` `it_sets_aside_a_rule_body_an_inductive_rule_derives`; `induce.rs` `it_sets_aside_a_key_of_the_wrong_shape`, `it_sets_aside_a_key_that_is_not_text`; `retract_assert_tests.rs` `it_sets_aside_a_head_written_in_a_layer_*`; not settling: `stack.rs` `it_sets_aside_a_pulled_rule_whose_firings_do_not_settle`, `self_feeding_tests.rs` `it_sets_aside_past_the_round_bound_*`, `it_refuses_installing_past_the_round_bound_*`; a snapshot: `snapshot/transaction_tests.rs` `it_reports_what_it_sets_aside_in_its_overlay`. |
| 2026-12-13, maintainer | Milestone 1.5, layers reordered by dragging, comes between milestones 1 and 2. Its purpose is to prove that the view system can carry a drag's sequence of events (start, over, drop, cancel) with no host JavaScript, keeping the transient state in `session:`. It uses the page's native drag events, and each row's own variables give the dragged item and the drop target. It falls back to a web component posting one custom event (Sapling PDD019/021) only on a trigger the section names. Until item D lands it is a specification only. | Build the drag as a custom element from the start, as line 15 used to say it needed. | The milestone tests the view system itself, and the gap list shows native drag needs only two small additions: an options map that prevents a default without posting, and clearing the drag state on a page reload. |

### Release gates

No release has been cut since v0.5.0 (2026-11-19): there is no 0.5.1 and no 0.6. Two things were planned ahead of the notation and are still open, so they gate its release:

- A release from `release/0.5` carrying the format-level refusal (#948, merged there, untagged), so that a v0.5 replica refuses what it cannot read.
- #959, by which `main` mints format level 1 (open, conflicting).

The notation ships after both, as the following minor release.

### Which layer a deduced fact is in

Agreed in direction by the maintainer on 2026-12-11; not needed for milestone 1.

Today (#981) a deduced fact is placed in the topmost layer among the facts it cites, and a read naming a layer is refused when a deduction cites two non-primary layers, or when the relation is derived on a cycle of rules. That rests on an order among layers, which this spec says does not exist (L1).

**A deduced fact is in no layer; it has sources.** Two separate things follow from that.

1. **Reads narrow the inputs.** A read narrowed to a set of layers evaluates the rule over those layers, so a deduction is seen exactly when every fact it needs is inside the narrowing. `:in ?layer` with the layer free enumerates single layers, so it returns only what each layer derives by itself. A rule head that spells a layer still places its write there.
2. **A derivation carries the set of layers it read.** This is not used to answer reads. It is the label the cross-layer confidentiality design (#1021) checks when a derived value is written into a layer: the write is a disclosure from every source layer to the destination's readers. The set includes every layer read, not only the layer of the winning fact: a layer read and found empty counts (an `unless` discloses absence), and so does a layer whose candidate lost an election. A single "highest" level is not enough, because layers' audiences are not ordered: notes shared with Alice and notes shared with Bob have no higher one. The set of sources is kept, and what it permits is computed when the write is checked, so a later change of a layer's readers or a delegation from one source applies without re-deriving. The same set answers the integrity question, which layers influenced this write. The first version may record one set per rule evaluation, which the subscription demand cover already gathers; that is sound but coarse, and a per-row set is the refinement if it asks for approval too often.

| Option | A deduction from a Draft title and a Base rank, read `:in :draft` | Cost |
|---|---|---|
| Chosen: narrow the inputs, carry sources as a label | Not returned; returned when the read covers both layers. Writing it into a shared layer is checked against Draft and Base | One evaluation per distinct narrowing. Works on cycles. A source set per evaluation, later per row |
| In every layer it cites | Returned, also under `:in :base` | Reads as if Draft alone holds something it cannot derive alone |
| In one chosen layer (today) | Returned or refused, depending on an order | Needs an order among layers; refused on cycles. A single layer under-reports the sources, so a confidentiality check built on it would miss a disclosure |

Prior art: Datomic applies a rule to one named database, and a rule's results answer rule clauses only, never data patterns. IFDB (Schultz and Liskov, 2013) answers a query from the tuples whose labels the reader may see ("query by label") and labels a result by what was read. Provenance semirings (Green, Karvounarakis and Tannen, 2007) give the per-row form of the source set.
