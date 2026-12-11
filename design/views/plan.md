# Plan: views

> **The principle, 2026-12-01.** The maintainer: "views should be
> fucking rules or queries and saved as everything else, why are you
> trying to make everything non standard bypassing general
> architecture". A view is an ordinary rule or query. It is defined,
> stored, synced, identified, upgraded and evaluated the way every other
> rule or query is. Nothing about views gets its own mechanism where the
> general one can be made to do the job. Where the general mechanism
> cannot do it today, that is a gap in the general mechanism to name and
> close, not a licence for a view-only path. Every decision below is
> held to this; [audit](audit.md) lists where the code departs
> from it.

Ordered steps, each one reviewable change. **[engine]** goes against
main; **[mount]** goes in the notation's view module; **[applier]** is
per target. No step is built yet.

1. **[engine] Per-level changes from a standing nested fold**, on top
   of `feat/nested-fold`. One fold takes any depth. The lowering makes
   as many levels as the template has nested repeats, and an author
   never spells levels. Each level declares its key, the row's
   entity, and its other grouping fields are the row's holes. A change
   is one of:
   - `Asserted`: the parent key path, the key, and the record;
   - `Retracted`: the parent key path and the key, nothing more;
   - `Changed`: the parent key path, the key, and the holes that
     changed, with their new values.

   A retitle is one `Changed`. A move is a `Retracted` and an
   `Asserted` of one key under different parents, in one batch. Tests:
   - `it_reports_one_tag_as_one_change_in_a_large_notebook`;
   - `it_reports_a_move_between_notebooks_as_a_retract_and_an_assert_in_one_batch`;
   - `it_reports_a_retitle_of_a_shared_card_under_each_parent`;
   - `it_reports_a_repeat_nested_under_a_repeat`. The engine worker
     found this one holds: three levels equal a fresh select through an
     author added, a shared author renamed, a move and a removal.
2. **[engine] Generations** (decided, see
   [design-generation](design-generation.md)). A subscription is
   identified by the hash of its query and counts its broadcasts.
   Every batch names `from` and `to`, and the lineage value. A snapshot
   may be sent at any point: to a new consumer, after a failed batch,
   or to compact. It may reset the count to 0. A subscription with no
   consumers left is cancelled. Tests:
   - `it_advances_the_generation_by_one_per_batch`;
   - `it_names_a_subscription_by_the_hash_of_its_query`;
   - `it_gives_a_new_consumer_a_snapshot_with_its_generation`;
   - `it_carries_the_lineage_across_a_reset_to_zero`;
   - `it_cancels_a_subscription_with_no_consumer_left`;
   - `it_reseeds_after_a_failed_batch`, restated from `c2a744b`, which
     asserts a full state where that commit asserted `Reset`.
3. **[mount] Repeats by cardinality**, done on this branch. The rule
   is in `view/plan.rs` (`repeat`, `many`): a variable a layer's own
   conditions read under cardinality many repeats the outermost places
   of that layer that hold it, or that hold what is read of it when it
   is an entity. Tests:
   - `it_repeats_a_span_per_author`;
   - `it_repeats_the_li_per_author_when_its_attribute_names_one`;
   - `it_repeats_disjoint_holes_apart`;
   - `it_never_shows_one_author_for_several`;
   - `it_renders_the_same_for_both_orders_of_the_author_rows`;
   - `it_repeats_a_span_per_author_entity_with_its_own_name`;
   - `it_repeats_a_field_whose_cardinality_is_not_written`;
   - `it_shows_one_title_where_two_are_stored_and_one_is_read`;
   - `it_shows_one_value_of_a_field_read_by_max` and `…_by_min`. A
     field read through `(max ?t)` or `(min ?t)` does not repeat, while
     the same field read plainly does. The selector does not redeclare
     the attribute; the view only knows the read yields one row.
4. **In progress, 2026-12-01** (the view-as-facts spike is shelved:
   `research/view-as-facts.md`). **[mount] Key-path edits from
   per-level changes** (the shape in
   step 1). The mount layer keeps the ordered keys per repetition and
   orders by key or by identity key. It turns `Changed` into sets of
   holes, `Asserted` into inserts, and `Retracted` into removes, except
   that a `Retracted` and an `Asserted` of one key in one batch become a
   move. A repeat whose rows are another entity's records is read as a
   premise query joining the two entities, never as a concept of the
   parent: a concept is a bag of attributes on one entity, and reading
   it so crosses every author with every name. Tests, run through the text-log applier, for examples (a)–(e):
   - `it_keeps_one_entity_under_two_parents_as_two_rows` (from
     `c2a744b`'s scenario);
   - `it_moves_a_card_between_notebooks_in_one_commit`;
   - `it_rebuilds_a_card_moved_over_two_commits`;
   - `it_removes_a_card_that_stays_under_another_notebook`;
   - `it_sets_a_retitle_under_each_parent`;
   - `it_orders_unkeyed_rows_by_identity_key_at_mount_and_on_patch`.
5. **[mount] The receiver checks generations.** A batch whose `from` is
   not the held generation is refused with a specific error. A snapshot
   replaces the state and the generation whenever it arrives. The
   lineage value lets the receiver see a gap across resets. Tests:
   `it_takes_a_snapshot_at_any_point_and_its_generation`, and
   `it_refuses_a_batch_from_another_generation`, which asserts the
   variant with `matches!`.
6. **[applier] Text-log applier**, for the tests in steps 4 and 5.
6a. **[crate] `dialog-html`**, a new workspace crate that embedders
   adopt for HTML rendering, and where browser tests run end to end
   (the maintainer's decision).
   - **Moves into it from `dialog-notation`:** `HtmlNode`, `HtmlHost`,
     `HtmlMount` and `BrowserHost`, with the `js-sys`, `wasm-bindgen`
     and `web-sys` dependencies.
   - **It depends on:** `dialog-notation` for the edit vocabulary and
     the receiver (`edits`), and for `Posted`/`Given` (an element's
     events); `dialog-corpus` for values.
   - **What depends on it:** embedders, and its own tests. Nothing in
     the workspace does.
   - **Testing:** it is cross-target per
     `.claude/rules/cross-target-integration-tests.md`. Its browser
     tests run there, and its native tests use a host that records
     placements.
   - **Done 2026-12-01.** `rust/dialog-html`:
     - `HtmlNode`, `HtmlHost`, `HtmlMount` and `BrowserHost`, with
       `tests/html.rs` (native, a host that keeps a tree) and
       `tests/browser.rs` (`run_in_browser`).
     - It depends on `dialog-notation` with `markup` alone. The
       notation keeps `mount`, `places` and the template types, and
       no longer depends on `js-sys`, `wasm-bindgen` or `web-sys`.
     - `edits.rs` and `edits/wire.rs`, #909's receiver and codec, were
       used by nothing but their own tests once `HtmlMount` took the
       mount's `Edit`s, and were removed in the same change.
7. **[applier] DOM applier that keeps nodes on a move**, in `dialog-html`. It uses
   `moveBefore` when present. Otherwise it uses `insertBefore` and
   restores focus and the selection range afterwards. The test decides
   whether that restore is needed. Browser test:
   `it_moves_an_input_with_typed_text_and_a_selection` keeps the same
   node, its value and its selection, within a parent and across
   parents, in one commit.
8. **[applier] Wire host, done 2026-12-01.** Not a codec of the mount's
   edits: `dialog_html::wire::WireHost` (feature `wire`) says what
   `HtmlMount` does to a host as serde `WireOp`s over numbered nodes, for
   a page to apply; the edits, the generations and the policy stay in
   the worker. A stream begins with its contract's version, and a
   `Remove` names every id it drops. The page applier's contract is in
   the module docs. Test: `it_draws_through_the_wire_the_page_it_draws_directly`
   and `it_refuses_a_stream_of_another_version` (`rust/dialog-html/tests/wire.rs`).

## Step 4, as decided on 2026-12-01

- **(B) first.** The mount layer's input is the per-level change shape,
  defined renderer-neutral in `rust/dialog-notation/src/view/mount.rs`
  (`LevelBatch`, `LevelChange`, `LevelRow`, `LevelSnapshot`, `RowKey`;
  generation and lineage carried through untouched). The view's layers
  feed it through a thin adapter, the only code deleted when the
  engine's producer replaces it. Nothing downstream of the mount
  layer's input knows the adapter's source.
  - Done: the mount core and the text-log applier
    (`rust/dialog-notation/tests/mount.rs`, hand-written batches).
  - Done: where each chain's level stands in the markup, defined once
    for every applier (`rust/dialog-notation/src/view/places.rs`,
    `Places::of(&Plan)`): each repeat is one `(ChainId, level)`, with
    the element of the enclosing row its rows are children of and their
    slot there, one row's markup, and where each hole lands (a text
    child, an attribute, a part of one, an event's field). The chains
    it gives are what `Mount::new` takes. A repeat it cannot place is
    `PlaceError`, not a panic (`rust/dialog-notation/tests/places.rs`).
    Chain names stand in as `<view>#<index>` until the engine names a
    subscription by its query's hash. The checked template tree and
    `view::places` are the crate's `markup` feature, which needs no
    repository, so `dialog-html` and `dialog-tui` take them without it
    (`cargoChecks.notationMarkup` in `nix/rust.nix` builds it so).
- **A view per facet; within it, tags and attributes are open data,
  2026-12-01.** The maintainer: "I imagined than no static set of
  elements and attributes would be predefined but rather rendererr will
  decide how to interpret them", and "I expected that html views and
  tui views would use different facets kind of how in tonk we have `ui`
  for html and I imagined `tui` for console based views. That is to say
  two would probably have different set of components and events". A
  view is written per facet, `ui` for HTML and `tui` for a terminal;
  within a facet, the notation and the mount layer carry its tags and
  attributes and check them against no list, and that facet's renderer
  gives them meaning. How the notation says a facet: decided late on
  2026-12-01, option B ([facets](facets.md)). **Superseded the same
  night:**
  - the choice is an ordinary `display:` head term on an ordinary query;
  - a query is the union of its definitions;
  - `view` is to become a formula requiring `display:`.

  See the top of [facets](facets.md).
- **Order after the adapter, 2026-12-01 (late), superseded:**
  - facets, option B: a `facet:` term on `view` and a template per
    facet; `Plan::of(tree, facet)`; `select` and `watch` take a facet; a
    collected query that lacks the facet is refused at check time;
  - the policy move: the HTML lists leave `view/markup.rs` for the `ui`
    renderer, behind a policy trait the template reader consults
    wherever it reads a template;
  - listing a concept's views by facet waits on definitions as facts.

  Facet names are open, and there is no fallback between facets.
  Whether a `view` with no facet is `ui` is proposed and waits on the
  maintainer. Until the policy move, the template reader refuses
  against fixed sets (`ELEMENTS`, `SCRIPTED`, `URLS` in
  `view/markup.rs`) for every view, and the checker and the plan read
  through it ([claims](claims.md)).
- **The adapter, done 2026-12-01.** `rust/dialog-notation/src/view/levels.rs`
  (`Levels`) reads the instances the view's `Maintainer` keeps and says
  them as frames:
  - every chain's snapshot first, then a batch for each chain whose
    rows changed, generation counting batches;
  - `Watched::frame`, `Watched::snapshot` and `Watched::chains` give
    them, after `Watched::poll`.

  Its module doc states its removal condition. Each frame reads the
  whole view, so a change costs the size of the view: the slack the
  engine's producer removes.

  Tests are in `rust/dialog-notation/tests/levels.rs`: one chain, two
  sibling chains, and the paged window moved. After each frame, a
  receiver given only the snapshot holds the same rows.

  The mount now takes a row retracted by both its parent chain and its
  sibling chain in one frame, as two subscriptions report it, and says
  one remove (`it_takes_a_row_its_parent_chain_and_its_own_both_retract_in_one_frame`).
  - **Facets and the policy move, on hold, 2026-12-01 (night).** The
    maintainer: "I'm not sure I love your facet example either". The
    built commit `2bf5be0` is reverted; see [facets](facets.md).
  - **(c) is superseded, 2026-12-01.** A row drawn by the view it
    names is a join the engine evaluates, not a second subscription
    that notation code opens. `de9443f` (`Drawn`, `Resolver`,
    `Broadcast::Open`/`Close`/`Unresolved`, `ViewError`,
    `Edit::Unresolved`, `Mount::opened`, `names`) is reverted. The
    reason is in the [audit](audit.md). Its one renderer-side fix stays:
    a row moved out of a row removed in the same frame moves before
    that row goes
    (`it_moves_a_row_out_of_a_parent_removed_in_the_same_frame`).
  - **Ownership, 2026-12-01.** The notation worker
    (`feat/notation-poc`) owns the general mechanism: views take the
    ordinary constant substitution, several definitions per name as a
    union, and a query as a terminal rule. This branch takes them by
    merging that branch, and does not edit `expand/query.rs`,
    `select.rs` or `compile.rs` for them.
  - **`HtmlMount` on `mount::Edit` and `Places`, done 2026-12-01.**
    `rust/dialog-notation/src/view/html.rs`:
    - It draws a row from its repeat's markup, holes filled.
    - It places the row under the enclosing row's element at the
      repeat's `at`, before the next row of its repeat, or before what
      follows its slot.
    - `Set` changes the hole's text or the element's attributes in
      place, and a move places the held node.

    Tests: `rust/dialog-notation/tests/html.rs`, on real watched views
    through the mount and a host that keeps a tree:
    - a view drawn and kept;
    - two repeats in their slots before a static element;
    - a card moved between notebooks, with nothing created.
  - **The input moved keeps what was typed, done 2026-12-01.**
    `rust/dialog-notation/tests/browser.rs`, `run_in_browser`, drives
    `BrowserHost` in a page.
    - A card holding an `<input>`, typed into, with a selection and
      focus, is moved to another notebook by one frame.
    - It is the same element under the other section, with its value,
      its selection (2 to 6) and its focus.
    - The focus is checked where the page has `moveBefore`. The local
      run, headless Chromium through `wbg-pool`, has it, and the check
      ran.
    - CI's `test:web` runs it with the other wasm tests.
  - **The page without `moveBefore`, done 2026-12-01.**
    `BrowserHost::without_move_before` takes the path of a page that has
    none: taken out and put back, with the focus and a text field's
    selection given back.
    - The test runs the same move both ways.
    - Without the restore, only the focus is lost, as measured.
    - What cannot be kept that way (an IME composition, playing media,
      an iframe's document, an open popover or modal dialog,
      fullscreen, pointer capture, running animations, inner scroll
      positions, a `contenteditable` selection) is listed, untested, on
      `BrowserHost`.
  - **A view of a union of definitions, 2026-12-01.** `feat/notation-poc`
    is merged at `d7f215e`: a query is the union of its definitions,
    and a view takes an ask's constants.
    - `Plan::of` lays a place out from the definition whose head answers
      its call (`chosen` in `view/plan.rs`): the ask for the root, the
      caller's call for a view collected.
    - A call that leaves the choice open is `Error::Ambiguous`, naming
      the term (`display:`). One that nothing answers is
      `Error::Unknown`.
    - Tests: `rust/dialog-notation/tests/display.rs`, the maintainer's
      shape, a definition per display:
      - each display drawn from one name;
      - a row asked alone;
      - an ask with no `display:` refused naming it;
      - a display nothing answers.

    Not yet, and not this branch's:
    - **Threading `display: ?d` through a parent, done on merging
      `feat/notation-poc` at `f47de1e`.** A head term that only a
      collecting read names is a parameter the ask gives, so the list
      in `tests/display.rs` is written once, threading `?d`. Asked
      without it, the list is refused where it is checked, naming
      `display:`.
    - **His terminal row's `line`.** It is refused by the HTML lists,
      which every template is read under until the policy is keyed by
      `display:`. The tests use `tui-line`.
  - **The renderer's policy, keyed by `display:`, done 2026-12-01.**
    The coordinator chose option 1: the HTML policy lives in
    `dialog-html` (`dialog_html::policies()`, `ui → Html`), and the
    notation holds none.
    - `Analyzer::new()` carries no policies, and a `ui` view is
      `Error::Unchecked`.
    - The policy consulted is the one for the head's `display:`
      constant, or `ui` where the head says none.
    - Where the view is laid out, the head's display with the ask's
      constants in it is read again, through `compile_with` and
      `check`.
    - The notation's integration tests dev-depend on `dialog-html`. Its
      unit tests supply `for_unit_tests::policies()`, which is `cfg(test)`
      only.

    Tests: `rust/dialog-notation/tests/policy.rs` and the five HTML tests
    in `rust/dialog-html/src/policy.rs`.

    Open:
    - a replica checks synced definitions under its own policies before
      it plans them;
    - a build with no `ui` policy, given a `display: :ui` definition,
      refuses it as `Unchecked` today. Whether it should skip it is the
      maintainer's.
  - **A missing query shown as markup is a diagnostic, done 2026-12-01.**
    `view-source` and `CALLED` are removed. A view whose markup holds the
    whole of a read is refused where it is defined ([audit](audit.md),
    item 6).
- **A view is a set of chains, 2026-12-01.** The engine's answer
  (`it_keeps_sibling_repeats_as_separate_subscriptions`, engine commit
  `ec7232214`, not pushed yet): a nested fold is one chain, with at most
  one child level per level. `parents` is keys only, and a key's level
  is its position. Sibling repeats over different rows are separate
  nested folds, separate level subscriptions, each named by its own
  query hash. The engine is not widened. So the mount's input
  (`rust/dialog-notation/src/view/mount.rs`) says:
  - a path step's tag names the chain, the subscription, that the level
    belongs to (`Step { chain, key }`);
  - a chain names where it hangs (`Chain { id, parent, shared }`): its
    first `shared` keys are the key path of a row of its parent chain,
    and its own rows start below them;
  - a chain's rows at shared levels give no holes; the parent chain
    owns those rows;
  - generation and lineage are held per chain, and a batch is checked
    against its own chain's;
  - the unit of application is a frame, every broadcast of one poll
    across chains, so the move rule is read across the frame.

  A row that moves from one sibling repeat to the other in one commit
  stays one node. Tests in `rust/dialog-notation/tests/mount.rs`:
  `it_hangs_a_sibling_chain_under_its_parent_and_holds_a_generation_each`
  and `it_moves_a_row_from_one_sibling_repeat_to_the_other_in_one_frame`.
  (A)'s lowering opens one nested fold per chain.
- **The slack is temporary, 2026-12-01.** The maintainer: "I'm ok with
  some slack but it should be temporary not permanent."
  - **The adapter goes** when both hold: the per-level change PR is on
    `main`, and (A)'s lowering passes the same mount-layer tests with
    the adapter deleted. The adapter module's doc comment states the
    same condition.
  - **(A) starts when the per-level branch is pushed**, not when it
    merges. The lowering is written against the pushed branch. It is
    the step directly after the mount layer's acceptance tests, ahead
    of `dialog-html` polish.
  - **0.6 does not ship views produced through the adapter.**
  - **The proof the swap is real:** the mount-layer tests are written
    against the input type only (`LevelBatch`, `LevelSnapshot`), never
    against the adapter or its source, so they run unchanged over
    either producer. `rust/dialog-notation/tests/mount.rs` is so
    today.
- **(A) next, not optional:** the lowering from a view plan to one
  nested fold, a level per repeat, so views ride the engine's
  incremental maintenance (the maintainer's requirement). It replaces
  the adapter's source. Do not merge `feat/nested-fold-levels` at
  `c0d5c7b`: it is stale, and the engine worker will push a new head.
  - **The engine API is on `main`, 2026-12-01** (`f19b9e4`, #939:
    `Branch::subscribe_levels`, `LevelReplica`, lineages, `stamp()`).
    It reaches this branch through `feat/notation-poc`.
  - **A view is kept at most 4 levels deep: temporary slack.** A nested
    fold's depth is its type (`Fold<A, Fold<B, …>>`), and a view's depth
    is known only once its document is read.
    - `view::lower::nest` builds one of four concrete fold types and
      refuses a deeper chain with `LowerError::Deep { view, depth, cap }`.
      The coordinator decided this as option (a).
    - Pinned by `it_nests_a_line_as_deep_as_the_cap` and
      `it_refuses_a_line_deeper_than_the_cap`, in
      `rust/dialog-notation/tests/lower.rs`.
    - **It goes when the engine has a level type whose depth is set at
      run time** (option (b), the engine worker's to size). `nest` is the
      one function to replace.
  - **Done without the engine API:**
    - `view::lower::lines`, the mapping from places to levels, moved out
      of the adapter;
    - each level's `Reduce` and projection: grouped by its own keys and
      those of every place above, each other hole the `distinct` values
      in the group, the level below collected `distinct`. A group whose
      hole holds several values is refused as
      `LowerError::Undetermined`, never shown as one of them;
    - the depth dispatch.
  - **Each level's rows are a `PremiseQuery`** (`view::lower::level_query`),
    binding each column under a name only the view uses. A fold
    groups by fields, and a layer's query reports its row as one record.
    - It is read from the layer's own compiled query: one read is that
      read, whose variables are the view's (`?name`); more are a rule,
      whose record pattern says which variable each column is.
    - `compile.rs` is not changed. The extraction the coordinator
      authorized was not needed.
    - A layer asking one of the notation's formulas is refused as
      `Unsupported` for now.
  - **The driver is done**, on `main` `20a663c` through `feat/notation-poc`
    `58f5785`. `view::leveled::Leveled` keeps each chain as one
    `Branch::subscribe_levels` of its nested fold, and gathers a frame at
    one read stamp. The adapter `view/levels.rs` is deleted, and
    `tests/levels.rs` passes over the engine with its assertions
    unchanged.
  - **Cost, measured** (`tests/levels.rs`, `LevelCounts` per chain and
    level, outermost first, as groups folded and whole evaluations):
    - the byline, one chain of two levels, first frame `(1, 3) (2, 2)`;
      a commit that changes the to-do's title alone adds `+1` and `+2`
      groups and no whole evaluation, and an author that came adds `+1`
      and `+1`;
    - the two sibling repeats, two chains over the same rows, cost each
      chain exactly what the one chain costs, at every commit, the one
      that touches the shared level alone included: the shared level is
      folded once per chain;
    - each level names the entity its rows are about (`PremiseQuery::this`).
      Without it every commit evaluated every level whole: the first
      measurement showed `+3` and `+2` whole evaluations a commit.

## Gaps of the lowering, each with what closes it

- **A view that shows a count is refused where it is defined**, as
  `Error::Unsupported` naming the count and saying to count in a query of
  its own (`tests/view.rs`, `it_refuses_a_view_that_shows_a_count`,
  `it_counts_in_a_query_of_its_own`). `Leveled::new` refuses a counted
  plan too, `LowerError::Counted`, should one reach it.
  - The adapter read the maintainer, which keeps counts, so it could
    frame such a view: this is a regression in reach, though no test
    framed one.
  - No fixture or tonk-port view shows a count. `tests/view.rs`'s
    `list/summary` (`(is ?count (count ?open))`) does, watched through
    patches, which are unchanged.
  - Closed by lowering a count as a `count` aggregate of the level that
    shows it, over the counted read as a level that is folded and not
    shown.
- **A chain is at most 4 levels deep** (`view::lower::DEPTH`), because
  a nested fold's depth is its type. Every fixture view is within it:
  the deepest is 3, `table/directory`. Closed by an engine level type
  whose depth is set at run time; `nest` is the one function to
  replace.
- **Numbers read through a layer and through a level differ as Rust
  values.** A layer's own query reports its row as one record, which
  holds a stored integer `10` as the natural `UnsignedInt(10)`; a level
  reads `SignedInt(10)` as stored. The notation writes both `10`, and
  the keys agree (an identity key is one for every numeric type), so a
  renderer sees no difference. A test that compares Rust values of the
  two paths does. Closed when the layer path is gone, or by reading the
  record back with the stored type.
- **A view over the notation's own formulas** (`notation/read`,
  `notation/analyze`) is no level: `level_query` refuses its layer as
  `Unsupported`. It is unreachable today, since such a view is refused
  where it compiles. Closed by `Query::premised()`, with the notation
  worker: the compiler hands out each layer's premises and variables,
  the asked formulas among them, and `level_query` stops reading them
  back out of the compiled rule.
- **The differential test has no row with an absent optional hole.**
  The notation has no optional field yet (the GAP at `data-style` in
  `tests/fixtures/table-views.clj`). Closed by adding a third set of
  facts to `it_reads_each_level_as_its_layer_reads_it` once it has one.

## First version: windowed views

The design is `design/macros/paged-views-spike.md` (see
[direction](direction.md#windowed-views-first-version)).

- **W0. Done:** the spike's `paged_query.rs`, `paged-query.clj` and
  `paged-query-lists.clj` are carried onto this branch, and all five
  tests pass.
- **W1. [engine, with the sapling worker] Narrow the scan** of a
  window whose bounds are read from a fact, over `list/item`'s key,
  which a rule derives, ordered by (list, key).
- **W2. Acceptance:** rows read per window move under `counting()`, at
  512 and 10,000 rows, in the order of the window.
- After S3 and the event-to-command rule, a scroll is an event, not a
  Rust handler.
- **2026-12-01, closed:** the window is written and moved with
  notation. `window`'s lines say `in: :session`
  (`it_moves_a_window_kept_in_the_session_layer`).
- **2026-12-01, decided by the maintainer:** a write `in: :session`
  through a bare branch, with no stack, lands in that branch's own
  overlay. This is intended, not refused. The overlay's sequence moves,
  the revision does not, the primary (`in: :memory`) holds nothing, and
  `Live` shows it. Pinned by
  `it_writes_into_session_through_a_bare_branch_on_a_volatile_branch`
  and `…_on_a_filesystem_branch` in `rust/dialog-notation/tests/layers.rs`.
- **Open:**
  - `Live` over a stack (S3, after `feat/subscribe-with-rule`). The
    test stays on `Stack::subscribe` until then.
  - the scan narrowed by bounds in a fact (W1);
  - the renderer drawing a row by the view the row names;
  - an entity in two lists.

## Future, not scheduled: `dialog-tui`

The maintainer, 2026-12-01: a terminal applier, `dialog-tui`, is future
work and not scheduled. It stays a design constraint: the mount layer
and its edits are renderer-neutral, with no DOM assumptions. Later the
same day the coordinator relayed that another agent is building it on
the branch `dialog-tui`, against the mount layer; it and `dialog-html`
take where chains stand in the markup from `Places`
(`rust/dialog-notation/src/view/places.rs`), and neither derives it. The text-log applier
(`rust/dialog-notation/src/view/mount.rs`, `TextLog`) proves it.

## Not scheduled: laziness

This is the state-driven form in
[direction](direction.md#laziness-state-driven-written-by-the-author-not-scheduled):
- the author writes a `session:` fact as the condition of the lazy
  part;
- visibility is an event that dispatches a command, which writes that
  fact;
- the last consumer leaving cancels the subscription.

It depends on the live driver subscribing through a `Stack` (boundary
step S3), and on event bindings having a place in the edits. Its test is
`it_shows_a_section_only_while_its_session_fact_holds`. The
reference-hole form is not planned.

## From `c2a744b`, as done on `feat/tree-edits-by-path`

- **Kept:**
  - `Result` in place of `expect` and indexing.
  - `matches!` in error tests.
  - `edits.rs` and `edits/wire.rs` in dialog-notation, for steps 5 and
    8 (removed 2026-12-01 with step 6a: nothing used them once the
    applier took the mount's edits). They now own their edit types (`TreeEdit`, `TreeId`,
    `TreePosition`), which left dialog-repository with the projection.
    `Move` relocates a node and its subtree under any parent, as #909's
    receiver did.
  - `HtmlMount`, `HtmlHost` and `BrowserHost`, for step 7.
- **Reverted:**
  - `TreeProjection`, `TreeSubscription`, `TreeSource` and `Projector`
    in dialog-repository;
  - `select/tree.rs`'s lowering and `Live::standing_tree`;
  - `HtmlEdits`, `Live::watch_html` and the plan's `entity_paths`;
  - path IDs, the `from` hint and `TreeEdit::Reset`.
- **Removed, with a note to bring back:**
  - `ConditionalSend`/`ConditionalSync` went with `Projector`, the only
    bound they were on. The engine's per-level subscription (step 1)
    uses them where it needs a `Send` bound.
  - `Subscription::fresh` went with `TreeSubscription`, its only user.
    Step 2's reseed brings it back.
  - The scenarios of `it_keeps_one_entity_under_two_parents_as_two_nodes`,
    `it_reseeds_after_a_failed_batch` and
    `it_names_the_old_path_of_a_card_that_moved` went with the code
    they drove. They are restated in steps 2 and 4.
