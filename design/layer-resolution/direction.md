# Direction

**Decision:** how a read says which layers it reads, and how a change to
that is observed. **For:** a read's sources are chosen outside the query,
so a change to them is invisible to the engine unless a purpose-built
check exists, and an author cannot say or change them in the language
([problem](../layer-resolution.md#problem)).

A leading marker is the only judgement in a cell: none is neutral, 🟢
particularly good, 🟡 a challenge, 🔴 fails the problem. `?` is an open
question.

| criterion \ approach | A. Status quo: a read with no layer covers every layer built at open; side channels in the poll | B. Internal and external layers: a declared flag says which layers a read with no layer covers | C. Every read names a source; the default is a composite whose members and order are facts |
|---|---|---|---|
| a change to which layers a read covers is observed | 🔴 the set is fixed at open and held in Rust; a new layer is not read | 🟡 the flag is a fact, but the set a read covers is still resolved outside the query unless the flag is also put in the cover | 🟢 membership rows are read by the evaluation and recorded in its cover; a change invalidates |
| a layer whose content moved elsewhere is observed | 🔴 one check per layer kind; a durable layer moved by another stack is missed | same as A unless fixed separately | same as A unless fixed separately; the fix (pointer facts in the cover) is the same principle as this column |
| the author can say which layers a read covers | 🔴 no | 🟡 per layer, for every read at once | 🟢 per read, by naming a layer or a composite; more than one composite can exist |
| the author can say which layer wins for a single-valued attribute | 🔴 no; the engine's election decides (tie among session claims by value hash) | 🔴 no | ? by the order of the composite's members, if election can take the rank of the layer a claim came from |
| what a read with no layer written in the notation means | every layer built at open | every internal layer | the default composite; a write with no layer means the active layer, a different fact |
| cost of the common read | one multi-stream scan | one multi-stream scan | ? the same scan if membership is resolved once per evaluation; a rule evaluation per read if the composite is written as rules |
| cost of a poll in which no layer changed | three comparisons | three comparisons | ? none added if membership changes arrive through the existing cover test |
| special cases the engine keeps | head flag, memory sequences, durable heads, layer kinds by name | those, plus the flag | ? one root: the stack's own layer, where membership and the active layer are recorded |
| what an older replica holds and syncs | unchanged | a new declaration attribute | membership and order rows; ? whether they live in `session:` only (per process) or can be stored and synced |

## Open questions the matrix does not settle

- **Where the target layer is written in the notation.** Candidates:
  `(?todo :todo/model {...} :in :session)` on the application, and a block
  `(with {:in :session} ...)` that expands to it. `:in` on a claim as well
  as on its application can disagree; the lean is that a claim does not
  carry one. What `:in` means on a concept a rule derives is not known.
- **Include and exclude.** Visibility of a layer in a composite, as in a
  drawing application: a primitive, or a fact rules can derive? The lean
  is a fact (a member row with an order), so a rule can derive it and no
  new form is needed.
- **Precedence as a ranked type.** Irakli: define an order such as
  `[:bottom :middle :top]` and elect with `(max ?order)`. Whether the
  engine's pick can elect one value by a key joined from another relation
  is not known.
- **A layer declared durable after it was realized in memory.** What
  happens to rows already written under that name.
