# Milestone 1.2, reserved `dialog.` names: status and decisions

Track brief: `2026-12-19-tracks/m1.2-prefixes.md`. Integration branch
`feat/m1.2`; work on `wip/m1.2-prefixes`.

## What the code held on 2026-12-19

`dialog_corpus::tree::is_reserved` refused every `dialog.` attribute but
six carve-outs, each of which an application could write:

| Carve-out | Written today by |
|---|---|
| `dialog.rule/` storage (6 attributes) | the engine, installing a rule through its API, through the application path |
| `dialog.concept/*` | the engine, the `dialog.concept/transient` marker of a command |
| `dialog.layer/*` | the engine (`revision`, `branch`, `store`) and documents: `dialog.layer/type` declares a durable memory layer (the milestone 1 demo's create-layer rule, `layered-todo.clj`; `tests/layers/end_to_end.rs`) |
| `dialog.command/*` | the stack (`invoked`, `answered`, `failed`, `unhandled`, `progress`) and documents: `dialog.command/status` (`haiku-todo.clj`, `tests/commands.rs`) |
| `dialog.provider/*` | the stack, `dialog.provider/command` |
| `dialog.site.param/*` | documents: a page's path parameters (`tests/pages.rs`) |

## Decisions

The maintainer, 2026-12-19, in this session: "I think maybe layer
changes should be going as command on :control and then written by the
system into branch that way state is readonly from the query engine
perspective".

The rest, answered by the M1 supervisor session on 2026-12-19 and taken
by the M1.2 session the same day, **to confirm** with the maintainer:

1. A layer change is an ordinary command on `channel:` (not a revived
   `control:`, which an upgrade renames to `channel:`), answered by a
   provider the stack registers, through the existing provider,
   `dialog.command/answered` and `dialog.command/failed` rows. The system
   writes the declaration as machinery. Taken, to confirm.
2. The layer is declared a tick later. The application passes the layer
   entity it mints, as it does today; the sidebar shows the row from the
   application's own facts (label, position) at once. A declaration that
   fails (a name already declared) arrives as `dialog.command/failed`.
   Taken, to confirm.
3. The principle covers `dialog.site.param/*` (a command the page host
   sends) and `dialog.command/status` (derived by the engine from
   `answered` and `failed`). Taken, to confirm.
4. `layered-todo.clj` and `tests/layers/end_to_end.rs` change on
   `feat/m1.2` only, after milestone 1's close lands (#1087, then #1025).
   Until then, the engine side. Taken, to confirm.
5. A peer's synced fact under a reserved name is set aside and reported
   on the read side, whatever the answers above. Taken, to confirm.
6. #1055: check the fold's hash; refuse at the local commit, set a
   peer's rule aside. Taken, to confirm.
7. #1057: no separate pull request to `main`; pinned by tests on
   `feat/m1.2`, closed when milestone 1 lands. Taken, to confirm.

## How the line is drawn

As for `dialog.branch/*` since 4a7bb5bea: an application write commits
under `WriteScope::Application`, which `is_reserved` refuses, and the
engine's writes go in the same mint's machinery stream. Extended so a
statement the engine defines (a rule, the transient marker, a layer
declaration, a pointer, a command's or a provider's row, a rule fact an
upgrade or `(retract rule:…)` withdraws) writes its cells as the
engine's (`Update::record`). A change batch keeps those cells apart, and
the commit writes them as machinery. A cell anything else writes in the
same batch is the application's. A raw instruction stream, a batch
read back from its serialized form and a document's `assert` are the
application's.

Not reserved until each moves to its command (decision 3):
`dialog.layer/type`, `dialog.command/status`, `dialog.site.param/*`.

## Pull requests

- #1099 (`wip/m1.2-prefixes` into `feat/m1.2`, draft): the narrowed gate, engine
  writes as machinery, tests. Independent review READY after one round.
  Waiting on CI.

## Found while building, for the maintainer

- Confirmed by the maintainer 2026-12-19 ("Rejecting is a right call";
  R39 in the decisions index, 7fdfa8f71): what is laid over a
  read (`QueryLayer::with`, a subscription's or a fold's laid changes) is
  not marked as the engine's, so a copy of a query layer's changes
  committed is refused, not installed; a rule is installed as a
  statement. Marking it cost `rule-overlay` 1.7% past the gate.
- The Perf gate's regression (rule-install +8.4%, rule-overlay +4.1%)
  is recovered in #1099 (33cedb0): within noise on a local A/B.
- #1099's Baseline guard needs the maintainer's `gate-change-approved`
  label for the `feat/m1.2` trigger in `test.yml`.

- A channel is not a store, and engine-served commands an application
  invokes are named under `dialog.` (`dialog.node.probe`), so dispatches
  into channels are not refused.
- R39 removes a capability: a rule's firing writing or retracting another
  rule's storage. Its tests (the withdrawal oracle's firing fates) are
  removed; a peer's such rule has its firings set aside.
- Not yet covered: session stores applied directly (`Stack::session(..).apply`,
  `Branch::overlay`), and Rust code calling `Update::record` for the
  allowlisted names.
- #1055 needs a choice of hash input: the fold's name hashes notation
  syntax the repository never sees. Moving the input to the compiled
  premise renames stored helpers (an upgrade path); moving the rendering
  down a crate keeps names. Next pull request.

## #1099 merged (2026-12-19)

Merged into `feat/m1.2` as e1d0272fe by the coordinator. Native release and
web runs were still in progress at the merge; checked afterwards.

## Next: C1 (scope from the M1 supervisor session, 2026-12-19, to confirm)

Spec: `design/updates/target-notation.md` (branch `design/target-notation`),
C1, and R45–R48 in the requirements index. Branch `wip/m1.2-c1` from
`feat/m1.2` (e1d0272fe); stays out of the legacy deletion's files
(`src/prelude.clj`, `expand.rs`, `definition.rs`, the test ports, #1097).

Plan, in pull requests of its own each where they stand alone:

1. Probe and pin cardinality of a layer read (R45, the maintainer
   2026-12-19): `(?e :todo/title ?t :in ?layer)` with `?layer` free reads
   one row a layer, so it is many though `:todo/title` has no `*`; with
   `?layer` bound, or `:in :memory` / `:in :session` / unmarked, it is one.
   A concept field or select fed by the free read without an aggregator is
   held to R11 (refused at the check, naming `max`/`min`/`distinct`/`count`
   or `*`). Reading of `:in _`, to confirm: one value, elected across every
   layer by R28's last-then-tie-break.
2. `!` is `:in :channel` on reads and writes, refused with `:in`;
   `command` dropped from the prelude and `phase/claim.rs`; claims carry no
   `:in` (R46–R48).
3. An unmarked read means `:in :memory` (R45); the fixtures' bare reads of
   session facts (`:layer/hidden`, `:sidebar/*`) write `:in :session`, and
   cross-layer election tests write `:in _`.

## C1 part 1: #1109 (R45), review fixes (2026-12-19)

Taken by the M1.2 session, to confirm:

- `:in _` is refused on a write and a retraction (`Error::Unplaced`): a
  write needs one layer, and `_` names every one.
- An optional read in a free layer stays refused (`Error::Unsupported`),
  as before; nothing accepted reads one, so a rule and a select cannot
  answer it two ways.
- The `ShapeError::Undetermined` message now also names binding the layer
  and `:in _`: for a read in a free layer, `(max ?x)` elects in each layer
  and is no remedy, and the message named only it.

Found, compatibility: a stored rule body holds the canonical spelling, in
which a once-used layer variable was a blank. So a rule stored from
`(max ?l) :in ?layer` (accepted before, for a starred relation) decodes as
the rule `(max ?l) :in _` compiles to now, under the same identity
(checked: `rule:GZay…` from e541ba4's `?layer` and from #1109's `_`), and
goes on electing across every layer. Submitting the document again
compiles the per-layer rule beside it. The reviewer's "inert until
`upgrade_rules`, then per layer" does not hold; the CHANGELOG says this.

Open, for the maintainer: a concept read `:in ?layer` with the layer free
elects across layers (one row), where a relation read so answers a row a
layer. It predates C1; R45 does not say whether it covers concept reads.
Not changed in #1109.

## Scope, from the coordinator 2026-12-19 20:13 (maintainer: "our immediate priority is to get to agreed notation")

This session owns C1, all of it: #1109 (R45), then `!` as `:channel`
shorthand, `command` dropped, `:in` removed from a claim, an unmarked read
and write meaning `:memory`, criterion 20's cardinality. Then R17's
fixture port to direct markup heads, then source maps. C3 (number typing)
moved to the M1.1 session; C4 to the macros session; C5 to the M3 session.

#1109: independent re-review READY at 12f3ee5; head 2b3af2c (a doc link
fix since). Lint Rust, Lints, Perf gate green; native debug running.

## 2026-12-20: state and decisions (taken by agents, to confirm)

- #1109 (R45) and #1117 (`!` shorthand) merged. #1128 (drop `command`)
  review READY, fixes pushed, waiting on CI to merge.
- #1138: a deduced relation read `:in` a layer is evaluated within it
  (engine-wide, SPARQL GRAPH ?g; `unless` within the layer; bare and
  `:in _` unchanged). Review NOT READY (a recursive concept in a body
  failed at select; an optional member gave wrong answers); being fixed.
  A recursive concept is evaluated within the layer if it fits, else
  keeps its pre-#1138 behaviour with an issue. #1139 filed: a body member
  `:in _` is stored as unmarked (kept for v0.6).
- C1 part 4, decision (A'): a definition's body (concept, view, deduce)
  is layer-polymorphic: an unmarked member means the layer it is read
  in. A read evaluated directly (select, an induce/assert/effect premise,
  a page's top-level read) defaults to `:in :memory`, deduced relations
  included (evaluated within memory). A placed-shape call applies the
  call's layer to the callee's layerless members. Pin: nested definition
  inherits the outer read's layer; a member naming a layer keeps it at
  every depth. Sequenced after #1138. Measured before (A'): unmarked
  claim read = :memory failed 136 tests in 41 files.

## 2026-12-21: merged, and source maps

- Merged into feat/m1.2: #1155 (C1 part 4, as 6dbd198fe) and #1164 (#1146,
  the remote-fs abandoned-GET test, its hold behind a `helpers` feature).
  feat/m1.2 then folded into feat/notation-integration (#1172); notation
  work goes there from now on.
- R17: already done on feat/m1.2 (C29 ported). The `{:html [...]}` heads
  left on `deduce`/`concept` are their own accepted form (NI row 612), not
  ported.
- Source maps (#1056), boundary agreed with the macros session: macros
  owns patterns, bindings, `Expansion`, `locate` and any hook in
  `phase/expand.rs`/`analyze.rs`; this session owns the stored map, its
  format, reading it back in refusals, and #1055.
- Source maps, calls (to confirm):
  - The map is one fact, `dialog.source/names` (dag-cbor bytes, keyed,
    extensible), on the subject entity itself, not part of the rule's
    identity; several maps on one rule, the smallest valid wins, the
    same commit's own at commit time. Subject-neutral, so a stored macro
    can reuse it.
  - A laid rule keeps its map in memory, never in the overlay.
  - The map holds only the names a report can print: today the head layer
    variable `RuleError::Placed` names. No map when it is the identity.
    Measured: about 0% on every gated row; a rule carrying a map +9.3%
    (~148K instructions) in an ad-hoc run. On this release a locally
    committed rule nearly never writes one; the stored half serves peers
    on other releases and future refusals (option A, kept over dropping
    the stored half).
  - A corrupt or unknown map is reported (`dialog.source/invalid`) and
    never stops a rule from deriving; an older replica ignores the fact.
