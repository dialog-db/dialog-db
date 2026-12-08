# Claims

Every claim the topic rests on. A fact has evidence a reader can follow
to; a hypothesis says what would confirm or refute it; an opinion has an
owner.

| claim | kind | backing | status |
|---|---|---|---|
| A read naming a stack layer through the notation answered nothing, silently | fact | #1000, `rust/dialog-notation/tests/layers/end_to_end.rs`: 8 of 11 cases failed before `Live::over(stack)` | holds; fixed in #1000 |
| A read naming no layer reads every stream built when the stack opened; channels are not read; the selection plays no part in reads | fact | #1001, `q3_a_layerless_read_reads_every_layer_whatever_is_selected`; `stack.rs` 327-352 | holds |
| A layer cannot be added to an open stack | fact | #1001, `q5_a_session_layer_declared_on_a_live_stack`, `q5_a_session_layer_declared_by_a_dispatch_on_a_live_stack` | holds on main; being changed on `feat/stack-layers-live` |
| That a layer cannot be added to an open stack was not decided by anyone | opinion | Irakli, 2026-12-08: "That is not by design" | - |
| A read whose layer is a variable bound from a data row follows that row when it changes, for session layers, at commit and under subscription | fact | #1001 `q6_switch_*` (6), `q7_*` (3, the selection row as the premise); `stack/variable_layer_tests.rs` (5); #1000 cases 3c, 4c | holds |
| A durable layer moved by another stack or handle is not read until this stack dispatches | fact | #1001 `q2_a_durable_layer_moved_by_another_stack_on_the_same_handle`, `..._through_another_handle`; #1000 case 6' | holds on main; being fixed on `feat/stack-layers-live` |
| A subscription observes layers through three side channels, none of them the demand cover | fact | `repository/branch/subscription.rs` `poll` ~940-962 (`memory_sequences`, `durable_heads`, `Demand::depends_on_head`) | holds |
| The demand cover already has a class of range whose change invalidates the whole result | fact | `Demand.rules`, `subscription.rs` ~137-143 | holds |
| Making every read go through a layer's revision row costs a lookup per layer stream per select and touches the cover on almost every dispatch | hypothesis | argued from the code by a worker, not measured; confirmed by a perf scenario showing the cost, refuted if the lookup can be done once per evaluation at no measurable cost | open |
| Recording a durable layer's pointer facts in the cover costs one range per durable layer per evaluation and nothing on a poll where nothing moved | hypothesis | to be confirmed by the allocator and instruction counters of the commit and subscription perf scenarios on `feat/stack-layers-live` | open |
| A composite whose membership and order are facts, read by today's multi-stream scan, costs a layer-less read nothing it does not pay today | hypothesis | confirmed if a perf scenario of a layer-less read over three layers is within the gate's 1% before and after; refuted otherwise | open; needs a research topic |
| Two rules per attribute to say which layer wins is too tedious to be the way precedence is written | opinion | Irakli, 2026-12-08 | - |
| Precedence between layers can be said as a ranked order and an electing pick (`max` of the rank) | hypothesis | confirmed by a rule in the notation that elects one value per entity across layers by the rank of the layer it came from, compiling and passing a test; the engine's election today breaks a tie among session-layer claims by value hash (`dialog-corpus/src/model/fact.rs:596`), so a rank would be a new input to it | open |
| A layer's name carries no information about its kind; a layer nothing declares is in-memory, realized on first write | opinion | Irakli, 2026-12-08: "referring to some layer does not carry any information about what kind is it" | being built on `feat/stack-layers-live` |
| A read should name a layer; reading several is a composite, not an omitted layer | opinion | Irakli and the agent, 2026-12-08; Irakli: "This is fine" | - |
| Reading a composite and writing to the active layer need not be the same default | opinion | Irakli, 2026-12-08, after drawing applications: "you view a composite picture from across all layers but when drawing it draws on the layer that is currently active" | - |
| A query that used to answer must not start to error because a layer is missing; say it as a diagnostic | opinion | Irakli, 2026-12-08 | diagnostics are deferred; recorded as backlog |
| In Bloom with lattices a keyed store keeps one value per key by merging a pair whose first component dominates; in Dedalus the same is a stratified aggregate or a negation | hypothesis | the agent's recollection of "Logic and Lattices for Distributed Programming" (Conway et al., 2012) and of Dedalus; to be confirmed by reading both | open |
| A layer is declared in the primary (the source branch), which is how it survives across sessions, so its declaration also syncs | opinion | Irakli, 2026-12-08: "layers are defined in source branch because that is how they survive across sessions. So it also syncs" | matches the code: `Branch::stack` reads declarations from the primary |
| A layer can also be added to a session without being persisted, and a layer realized on demand is declared there | opinion | Irakli, 2026-12-08: "I can also justify adding layer to a session without persisting it, in fact on demand created layers should probably go there" | matches how `Stack::channel` declares a channel it creates (a `dialog.layer/type` row in `session:`); being built on `feat/stack-layers-live` |
| A declaration held in the session outranks one in the primary | fact | `Stack::declare` doc in `stack.rs`: "it outranks a declaration the primary's session store or tree holds" | holds; not tested for a layer realized in memory whose name the primary later declares durable |
