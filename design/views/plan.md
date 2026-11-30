# Plan: views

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
   identified by the hash of its query and counts its broadcasts from 0.
   Every batch names `from` and `to`. A new or reopened consumer, or a
   failed batch, gets the held full snapshot with the current
   generation. Tests:
   - `it_advances_the_generation_by_one_per_batch`;
   - `it_names_a_subscription_by_the_hash_of_its_query`;
   - `it_gives_a_reopened_consumer_the_current_generation`;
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
   - `it_shows_one_title_where_two_are_stored_and_one_is_read`.
4. **[mount] Key-path edits from per-level changes** (the shape in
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
   not the held generation is refused with a specific error, and the
   receiver resubscribes for the held full state. Test:
   `it_refuses_a_batch_from_another_generation`, which asserts the
   variant with `matches!`.
6. **[applier] Text-log applier**, for the tests in steps 4 and 5.
7. **[applier] DOM applier that keeps nodes on a move.** It uses
   `moveBefore` when present. Otherwise it uses `insertBefore` and
   restores focus and the selection range afterwards. The test decides
   whether that restore is needed. Browser test:
   `it_moves_an_input_with_typed_text_and_a_selection` keeps the same
   node, its value and its selection, within a parent and across
   parents, in one commit.
8. **[applier] Wire codec** carrying key-path edits and generations.
   Test: `it_reuses_frame_tokens_and_rejects_skips`, restated.

## Not scheduled: laziness

The forms and open questions are in [direction](direction.md#laziness-how-the-design-admits-it-not-scheduled):
- a reference hole with a child subscription;
- a state-driven repeat over a `session:` fact, which needs a driver
  over a stack (`it_shows_a_section_only_while_its_session_fact_holds`);
- windowing;
- a channel from applier to mount layer, shared with event bindings.

Nothing is scheduled until the maintainer answers the open questions.

## From `c2a744b`, as done on `feat/tree-edits-by-path`

- **Kept:**
  - `Result` in place of `expect` and indexing.
  - `matches!` in error tests.
  - `edits.rs` and `edits/wire.rs` in dialog-notation, for steps 5 and
    8. They now own their edit types (`TreeEdit`, `TreeId`,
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
