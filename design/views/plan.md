# Plan: views

Ordered steps, each one reviewable change. **[engine]** goes against
main; **[mount]** goes in the notation's view module; **[applier]** is
per target. No step is built yet.

1. **[engine] Per-level changes from a standing nested fold**, on top
   of `feat/nested-fold`. Each change is the parent key path, the row
   key, the holes that changed, and whether the row was asserted,
   retracted or changed. A change is no longer a re-asserted outer
   record. Tests:
   - `it_reports_one_tag_as_one_change_in_a_large_notebook` (512 cards,
     one change at the tag level);
   - `it_reports_a_move_between_notebooks_as_a_retract_and_an_assert_in_one_batch`;
   - `it_reports_a_retitle_of_a_shared_card_under_each_parent`;
   - `it_reports_a_repeat_nested_under_a_repeat` (authors per card per
     notebook, the open hypothesis in claims).
2. **[engine] Generations** (decided, see
   [design-generation](design-generation.md)). A counter from 0 per
   subscription and an epoch. Every batch names `from` and `to`. A
   resubscribe, or a failed batch, sends the held full state. Tests:
   - `it_advances_the_generation_by_one_per_batch`;
   - `it_names_a_new_epoch_for_a_new_subscription`;
   - `it_reseeds_after_a_failed_batch`, restated from `c2a744b`, which
     asserts a full state where that commit asserted `Reset`.
3. **[mount] Repeats by cardinality**, by tonk's rule: the lowest common
   ancestor of a many field's hole hosts, with attribute holes counted,
   disjoint clusters separate, and the subject at the root. This
   replaces the plan's one-row choice (`shown`, `rows.keys().next()`).
   Tests:
   - `it_repeats_a_span_per_author`, example (a);
   - `it_repeats_the_li_per_author_when_its_attribute_names_one`,
     example (b);
   - `it_repeats_disjoint_holes_apart`.
4. **[mount] Key-path edits from per-level changes.** The mount layer
   keeps the ordered keys per repetition, orders by key or by identity
   key, and turns a retract and an assert of one key in one batch into a
   move. Tests, run through the text-log applier, for examples (a)–(e):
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

## From `c2a744b`

- **Kept:**
  - `Result` in place of `expect` and indexing;
  - `ConditionalSend`/`ConditionalSync`;
  - `matches!` in error tests;
  - `edits.rs` and `edits/wire.rs` in dialog-notation, adapted in
    steps 5 and 8;
  - `Subscription::fresh` for the reseed in step 2;
  - the scenarios of `it_keeps_one_entity_under_two_parents_as_two_nodes`,
    `it_reseeds_after_a_failed_batch` and
    `it_names_the_old_path_of_a_card_that_moved`, restated.
- **Reverted:**
  - `TreeProjection`, `TreeSubscription` and `Projector` in
    dialog-repository;
  - `select/tree.rs`'s lowering and `Live::standing_tree`;
  - `HtmlEdits` and `Live::watch_html`;
  - path IDs, the `from` hint and `TreeEdit::Reset`.

Whether the reverts land as one revert before step 1, or with each step
that replaces them, is the reviewer's choice.
