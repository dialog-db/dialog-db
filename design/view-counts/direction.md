# Direction: where a shown count is maintained

**Decision:** how a host row receives a maintained count while it also
owns an independent repeated child set.

**For:** a view cannot keep an aggregate of related rows in a host row
while it also keeps that host's independently repeated children. The
engine can maintain both answers, but frames cannot relate them.

## Concrete views

The forms are illustrative names over the same shapes already used by
the view planner.

```clojure
;; A channel row shows the count and also repeats recent messages.
(query (channel/row ?channel is: ?row)
  (channel ?channel title: ?title)
  (message (distinct ?message) channel: ?channel ...)
  (message/row _ channel: ?channel is: (distinct ?messages))
  (is ?count (count ?message))
  (view ?row [:article [:h2 ?title] [:span ?count] [:ol ?messages]]))

;; A notebook shows the count and also repeats its ordered blocks.
(query (notebook/ui ?notebook is: ?ui)
  (notebook/named ?notebook title: ?title)
  (notebook/blocks ?notebook key: ?key block: (distinct ?block))
  (notebook/block-row _ notebook: ?notebook is: (distinct ?rows))
  (is ?count (count ?block))
  (view ?ui [:article [:h1 ?title] [:span ?count] [:main ?rows]]))
```

The channel or notebook is the host. The `span` is a count hole. The
`ol` or `main` is a separate repeat that must keep its own row identity.

## Matrix

| criterion \ approach | Status quo: reject the frame plan | Sibling chain: a count fold fills another chain's hole | Parent aggregate: count on the host level's own fold | General relation: the view reads a derived count like any field |
|---|---|---|---|---|
| fits both concrete views | 🔴 Neither view can open through `Watched::frame` | Both reads can be grouped by their host even when the repeated children are another chain | 🟡 Fits where the counted rows are the host fold's own input; a host with several unrelated counted reads needs several fold inputs or falls outside it | Both views join the same `(host, count)` answer they could read outside rendering |
| uses the general rule or query architecture | 🟡 Preserves the architecture by doing nothing, but leaves an ordinary aggregate unrenderable | 🟡 Uses an engine fold, then adds view-specific cross-chain wiring in the plan and mount | 🟡 Uses an engine fold, but teaches view lowering which aggregate belongs on a host level | 🟢 The aggregate is a general derived answer; the view has no count-specific plan, frame, mount, or renderer behavior |
| one counted row changes, 512 rows | No frame is produced | ? Expected: one count group refolds and one host-hole `Set`; the repeated-child chain does not refold | ? Expected: one host group refolds and broadcasts one changed hole | ? If the relation is an incremental general fold, one group changes and the view receives one ordinary hole change; if materialized, one extra count claim changes in the commit |
| one counted row changes, 10,000 rows | No frame is produced | ? Same number of groups and edits as at 512; elapsed time and index reads need measurement | ? Same number of groups and edits as at 512; elapsed time and index reads need measurement | ? Same incremental shape if derived; a materialized count's write and conflict costs need definition and measurement |
| first snapshot, 512 versus 10,000 counted rows | Refused before a snapshot | Reads and folds all counted rows into host groups, plus snapshots the host and repeated-child chains | Reads and folds the counted rows as part of the host fold, plus snapshots repeated children | A derived fold reads all counted rows unless a stored aggregate already exists; a stored aggregate reads one value per host but has write-maintenance cost |
| several counts in one host | Refused | One sibling aggregate per independent counted read; the frame must order all sibling updates with host changes | Several aggregate entries fit only when their inputs compose in the same host fold | Several derived fields join like other fields; their general definitions own maintenance |
| mount and frame change | None | 🔴 Add a relationship from aggregate group key to a row of another chain, frame atomicity across those chains, snapshot seeding, and refusal rules for a missing or ambiguous host | Count becomes an ordinary hole of the host row; no cross-chain mount operation | No count-specific change; the relation's changed value is already an ordinary host-row hole |
| dialog-html | No page | Once the mount emits `Edit::Set`, existing hole application is enough; HTML must not know it is a count | Existing `Edit::Set`; no count-specific branch | Existing `Edit::Set`; no count-specific branch |
| dialog-tui | No screen | Apply the same `Edit::Set`, then remeasure and repaint the affected retained row; no aggregate code in the renderer | The same ordinary retained-row `Set` and layout invalidation | The same ordinary retained-row `Set` and layout invalidation |
| absent host or zero rows | Refused | The sibling chain must synthesize or retain a zero for every host that has no counted group; this is a join or outer-group rule to specify | The host fold must produce zero when its input has no row, without losing the host | The general relation must define whether every host has an explicit zero or the view supplies a default |
| identity, generations, and resubscription | Refused | The count chain and host chain need one frame-consistent lineage so a count is never applied to the wrong generation of a host row | Already one host-chain lineage and row key | The ordinary view subscription owns lineage; a stored count additionally follows normal claim revision semantics |
| implementation boundary | None | `Plan` or `Places` describes the target hole; `Leveled` subscribes to `Plan::folds`; `Mount` routes an aggregate change across chains | `level_query` and `nest` include a count entry in the host fold and project it as a hole | General query or rule machinery exposes the relation; the view planner sees only a premise and a hole |

## Re-evaluation ledger

The sizes are deliberately not scores. They distinguish initial work
from incremental work and state what must be measured before deciding.

| event | 512 counted rows | 10,000 counted rows |
|---|---|---|
| first subscription, sibling chain | 512 rows enter count groups; host and child chains snapshot | 10,000 rows enter count groups; host and child chains snapshot |
| first subscription, parent aggregate | 512 input rows enter the host fold; child repeat snapshots | 10,000 input rows enter the host fold; child repeat snapshots |
| first subscription, derived relation | 512 rows if derived live; one aggregate per host if already materialized | 10,000 rows if derived live; one aggregate per host if already materialized |
| one row arrives or leaves | ? All three incremental forms are expected to touch one host group and emit one scalar change; measure `LevelCounts.refolds`, recomputes, rows built, index reads, elapsed time, and edits | ? The same counters should move by the same amounts; any growth with 10,000 identifies a whole-group or whole-input recomputation |

## Questions that decide

1. Must a count be reusable by a non-view query or command? If yes, the
   view-only parts of the first two approaches are a cost with no reuse.
2. Is an aggregate over an unrelated read a general query or getter
   today, or does choosing the general relation first require adding
   that capability before counted views can ship?
3. What is zero: an explicit aggregate row, an absent row with a query
   default, or a mount default? The choice determines whether a host
   with no messages or blocks remains present.
4. Does one frame promise atomicity across separately named standing
   queries? The sibling-chain approach needs it when host identity and
   count change in the same commit.
5. Do the 512 and 10,000 row measurements confirm one refold and no
   recompute after a single-row change for each viable approach?

## Decision

**Chosen approach:** _left blank for gozala._

**Reason:** _left blank until the questions above are answered._
