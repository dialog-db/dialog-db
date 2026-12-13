exec(open('scratch/w3/edit.py').read())
edit('design/notation-integration.md',[
("""| Positional relation entry | as a keyed entry, ordered by position | stage 5 | stage 5 | stage 5 |""",
"""| Positional relation entry, starred, `(?l :list/item* {?at ?t})` | nothing: an ordered bag; several members may stand at one position and none overrides another | members at one position stand in the order of the member | no: `?t` is identity, `?at` its order; a change of position alone is a `move` | `positional.rs` `it_stands_both_members_written_at_one_position`, `it_moves_a_member_to_a_new_position` |
| Positional relation entry, unstarred, `(?l :list/slot {?at ?t})` | the position: one member a position, as any relation without `*` holds one value | last, then the regular tie-break | no for the row (the member is identity, as for a keyed entry) | `positional.rs` `it_elects_one_member_at_a_position_of_an_unstarred_relation` |"""),
("""| 2026-12-13 | The coordinator's 2026-12-12/13 rows that made `(... X)`""","""| 2026-12-13 | A positional relation is declared `(claim (:list/item* {position entity}) :app.list/item)` and read `(?l :list/item* {?at ?t})`, the maintainer's spelling, the star his. Its key type is `position`; the star decides how many members a position holds, as for every relation: starred an ordered bag, unstarred one elected. A position is made by the engine's `dialog/position`, `({:member ?t :after ?lo :before ?hi} dialog/position ?at)`, `""` an open end: first between `""` and `""`, last after the greatest (a concept `(max ?at)` over the relation), between two between theirs; a move retracts the member at its old position and asserts it at the new. A key that is no position is refused at the write, `Error::Unpositioned`. | Refuse the unstarred form; or give `{position entity}` many a position whatever its star. | Coherent and the rule that a relation without `*` holds one value: the legacy cardinality-one positional read, one of two members at a position elected, is exactly it. Refusing it would make the star mean something else for one key type. No new formula: `dialog/position` exists in the engine and is named as the other engine formulas are. |
| 2026-12-13 | A peer's member at a key of a position's shape that no `dialog/position` makes (`Zz`) is read and ordered by its text, deterministically on every replica; it is not reported. | Set it aside and report it. | The engine stores and orders any position-shaped name in byte order, so the read never fails on it and two replicas agree; nothing about it is unusable. Flagged: whether such a member should be reported. |
| 2026-12-13 | The coordinator's 2026-12-12/13 rows that made `(... X)`"""),
])
edit('design/views/differential-subscriptions.md',[
("""  `dialog/position` formula that derives a position between two
  (`tests/notation.rs`, `it_places_an_entry_between_two_with_dialog_position`).
  **Missing in the agreed spelling:** a claim cannot declare one (a
  collection's key type is `text` or `keyword`, `phase/claim.rs`
  `Type::read`), and a fractional position is no name, so it cannot be
  the key of a `{text entity}` collection.""","""  `dialog/position` formula that derives a position between two
  (`tests/notation.rs`, `it_places_an_entry_between_two_with_dialog_position`).
  **Built in the agreed spelling, 2026-12-13** (`tests/positional.rs`):
  `(claim (:list/item* {position entity}) :app.list/item)`, read
  `(?l :list/item* {?at ?t})`, written at `({:member ?t :after ?lo
  :before ?hi} dialog/position ?at)`. The star says how many a position
  holds: starred an ordered bag, unstarred one, elected."""),
("""**Proposed spelling of a positional relation in a claim.** A claim of a
keyed collection writes its key type where a record would be,
`(claim (:channel/log {text entity}))`. A positional relation is the
same with the key type `position`: `(claim (:sidebar/order {position
entity}))`, read `(cfg:sidebar :sidebar/order {?p ?layer})`, its key a""","""**The spelling of a positional relation in a claim (the maintainer's,
2026-12-13).** A claim of a keyed collection writes its key type where
a record would be, `(claim (:channel/log {text entity}))`. A positional
relation is the same with the key type `position`, starred so a position
holds every member written at it: `(claim (:sidebar/order* {position
entity}))`, read `(cfg:sidebar :sidebar/order* {?p ?layer})`, its key a"""),
])
