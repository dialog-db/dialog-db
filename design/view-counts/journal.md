# Journal: counts shown in views

## Reflective inquiry

| | Understanding | Activity |
|---|---|---|
| **Status** | The engine already represents the count as a fold. The frame path refuses it because a host's chain and the count's fold have no general relationship in the mount. Three directions are concrete enough to compare. | Directing. The problem, use cases, claims, and direction matrix are written. No approach is chosen. |
| **Agenda** | We need the maintainer's answer on reuse outside views and zero semantics, and measurements of one-row changes at 512 and 10,000 rows. We also need to know whether separately named standing queries can be one atomic frame. | Ask gozala to choose which questions to settle first. Prototype only the minimum needed to answer those questions, then return to the matrix. |

## 2026-12-02, Directing: separate the count from its rendering

**Asked.** What prevents the frame path from showing a count? What are
the independent approaches? What does each make the engine, mount,
HTML renderer, and terminal renderer do when one counted row changes?

**Learned.** The count is not missing from the plan or engine vocabulary:
`Plan::folds` already produces it. `Leveled::new` refuses it because the
level/frame mapping has only rows and child rows. A sibling repeat is a
separate chain, and the mount has no cross-chain hole update. HTML
already accepts an ordinary `Edit::Set`; a terminal renderer should need
the same edit plus normal layout invalidation, not count semantics.

The three approaches differ chiefly in where the relationship lives:
view-specific cross-chain wiring, the host fold when the read is its
own input, or a general derived relation before the view sees it. The
512/10,000 distinction is expected to affect first-snapshot work, not
the number of groups touched by a one-row change, but that is a
hypothesis until the counters are measured.

**Decided.** The problem statement and the three columns are ready for
the maintainer. No implementation approach is decided. The standing
constraint is recorded: do not add a view-only mechanism where the
general one can do the job.
