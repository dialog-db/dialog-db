# Claims: counts shown in views

| claim | kind | backing | status |
|---|---|---|---|
| A plan records shown counts separately from its places, and `Plan::folds` can lower a supported count to a `FoldedCount` | fact | `rust/dialog-notation/src/view/plan.rs`, `Plan::folds` | holds |
| The frame path refuses any plan with a count before building its chains | fact | `rust/dialog-notation/src/view/leveled.rs`, `Leveled::new`; `LowerError::Counted` in `view/lower.rs` | holds |
| A chain is one standing nested fold; one level has one child level | fact | `view/leveled.rs`, `nest`; `dialog-repository/.../fold/levels.rs`, `LevelRow.children` | holds |
| Two sibling repeats under one host are separate chains and each chain keeps its copy of the shared leading levels | fact | `view/places.rs`, chain construction; `design/views/plan.md`, measured sibling-repeat cost | holds |
| The mount accepts changes only for rows of the chain that broadcast them; it has no operation that sets a hole in another chain's row | fact | `view/mount.rs`, `LevelChange`, `Frame`, `Mount::apply` | holds |
| Once the mount emits `Edit::Set`, an HTML renderer needs no count semantics | fact | `rust/dialog-html/src/lib.rs`, `HtmlMount::apply`, `Edit::Set` | holds |
| A terminal renderer can treat a changed count as the same `Edit::Set` as any other text or attribute hole, followed by its ordinary measure, layout and paint invalidation | hypothesis | confirmed if a `dialog-tui` test applies a count `Set` without a count-specific branch and redraws only the affected row; refuted if the terminal mount needs aggregate identity | open |
| A first subscription must read the counted rows, so initial work grows with 512 versus 10,000 rows whichever incremental approach is chosen | hypothesis | confirmed by `LevelCounts` and rows-read measurements for the three prototypes at both sizes; refuted if a stored aggregate answers without reading those rows | open |
| After the snapshot, one counted row arriving or leaving refolds one host group rather than every host or every counted row | hypothesis | predicted by `LevelCounts.refolds`, `FoldSubscription`'s regrouped keys, and `LevelChange::Changed`; confirm with one-row changes at 512 and 10,000 | open |
| A sibling count chain can set a host hole without re-evaluating the host's repeated-child chain | hypothesis | confirmed by a prototype whose count batch makes one cross-chain `Set` and whose child-chain `LevelCounts` do not move | open |
| Putting a count in the host fold works only when the counted rows are an input of that same fold | hypothesis | confirmed by lowering the channel and notebook examples and identifying the required group and input query; refuted if the fold can depend on an unrelated standing answer | open |
| A generally derived count relation lets any query, not only a view, read the aggregate | hypothesis | confirmed by one derived relation read from a plain select and both example views with the same incremental answer | open |
| No view-only mechanism should be added where a general rule or query mechanism can do the job | opinion | gozala's standing rule in `design/views.md`, 2026-12-01 | decided constraint |
