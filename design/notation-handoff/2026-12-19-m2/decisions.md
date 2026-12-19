# Milestone 2: the maintainer's answers

## Open decision 12, the conflict policy: answered

**Answer, 2026-12-19, relayed by the M1 supervisor session**
(`session_01RoNCmK2LPsTkbGF3Ee1kzx`), quoted as relayed. The words have
not yet been checked against his own message; the requirements' owner
should cite the source when recording them.

On the Coffee/Juice case: "Layer that is on the top in the view".

And: "I think you're over obsessing on a variant that is going away,
again omitted :in means :memory so layer is always some no tall".

**What it decides**, read with R45 (`design/notation-requirements.md`,
decided 2026-12-16, restated 2026-12-19):

- A read without `:in` reads `:memory`. Reading across layers is
  explicit. Which layer a view shows is the view's own choice, and the
  notebook shows the top shown layer by rank, `(max ?rank)`, as
  `layered-todo.clj` already does.
- Within one layer, the regular election and tie-break stand.
- Nothing is elected "by observation". Policies A to F in `policy.md`,
  the observation record and the cross-layer stamp in `storage.md`, and
  `plan.md`'s pull requests are **withdrawn**: not needed.

## The other questions, closed by that answer

| # | Question | Status |
|---|---|---|
| 1 | The conflict policy | answered above: the top shown layer |
| 2 | Every eligible candidate, or only the winner drawn | moot: nothing is observed |
| 3 | Is E the engine's "last" across layers (R28) | moot. One leftover, below |
| 4 | The notation's spelling | moot: `(max ?rank)` already exists |
| 5 | Session layers | moot |

## Left over, for the requirements' owner (not blocking)

R45 keeps `:in _`, which "elects across every layer … (by R28)". That
election still compares claims by each layer's own edition, and those
editions are unrelated across layers (NI L14, "Unequal durable
histories"; NI §3, "Open, for the maintainer with L14"). It converges,
since every replica picks the same claim, but "last" has no meaning
across layers. The notebook doesn't use `:in _`. Recommendation, to
confirm: say in R28 that `:in _` orders by the layer's edition and then
the tie-break, which is deterministic but not "last" in time. Nothing
to build.
