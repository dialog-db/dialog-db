# Milestone 2's criteria, rewritten for the maintainer's answer

For the requirements' owner to take into `notation-requirements.md`
(`common.md`: this track does not edit that file). Source:
`decisions.md`, 2026-12-19.

**Deliverable, amended.** The same notebook. Each field of a todo shows
the value of the top shown layer that has one. An edit lands only in the
layer edits go to. Nothing is elected across layers by time or by
observation; a read without `:in` reads `:memory` (R45).

**Amend R28.** Its "across layers by last" (2026-12-12) is superseded
by R45 and by the answer of 2026-12-19, "Layer that is on the top in the
view". A view that shows one value across layers chooses the layer
itself, `(max ?rank)` in the notebook. `:in _` keeps a deterministic
order: the layer's edition, then the tie-break (`decisions.md`, "Left
over").

**Close open decision 12** with the answer quoted in `decisions.md`.

| # | Criterion | Check | State, `feat/layered-todo-m1` at `d9745ca` |
|---|---|---|---|
| 1 | Review shows "Tea". With Review shown, edit Base to "Coffee": the list still says "Tea" from Review; Base alone reads "Coffee" | row e of milestone 1's interaction table | met: `layered_todo.rs` `it_runs_the_interaction_table_on_a_volatile_stack`, `it_runs_the_interaction_table_and_reopens_on_a_filesystem_stack` |
| 2 | Hide Base, edit Review to "Juice", show Base: the list says "Juice", the top shown layer's; Base still reads "Coffee" | the same script with this row | not pinned: no test writes into the top layer while a lower one is hidden and then shows it. Small: one row added to the table |
| 3 | 1 and 2 give the same list on a second replica that receives the writes in the reverse order, and after a cold reopen, on both providers | a two-replica test | partly: `it_converges_todos_two_replicas_change_at_once_on_a_filesystem_stack` covers concurrent edits; reverse delivery of these two rows is not pinned |
| 4 | Within one layer, two replicas' concurrent edits of one title show one value on both | a two-replica test | met by the same convergence test, and `dialog-repository` `stack/convergence_tests.rs` |

The old criteria 4 ("an edit with both in view resolves them") and 5
("a stale page or concurrent edit is never counted as observed") are
dropped: nothing is observed. The host still refuses an event from a
page that is behind (`it_refuses_an_event_from_a_page_that_is_behind`).

**Demo.** Steps 1 and 2 in the running notebook; then the same on a
second replica synced in the other order.

**What is left to build:** a test only. Add the criterion 2 row to the
interaction table, plus a two-replica test with reverse delivery and a
cold reopen on both providers. About 150 lines in
`rust/dialog-notation/tests/layered_todo.rs`. No engine, notation or
storage change, and no CHANGELOG entry, since nothing a user can
observe changes.
