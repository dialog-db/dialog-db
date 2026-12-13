# What the code and the fixtures do today

Read on `feat/layered-todo-m1` at `b94aaccc3`, 2026-12-13. Every count
below was made by reading the files, with a script that counts top-level
forms and their code lines (comments and blank lines left out).

## The layered todo

`rust/dialog-notation/tests/fixtures/layered-todo.clj`:

- **18 `command` declarations**, 18 lines. 9 for the page's controls
  (lines 43 to 51), 6 for the layer drag and the page's restart (141 to
  146), and 3 for the todo drag (280 to 282).
- **30 rules that write**: 16 `assert` rules (74 lines), 11 `retract`
  rules (33 lines) and 3 `assert*` rules (17 lines). There are 2 more
  top-level `assert`s, lines 38 and 39, which are ground data written
  once and no rules.
- **Triggered by a command premise: 30 of 30.** Triggered by state
  alone: none.

Rules per action:

| action | rules | where |
|---|---|---|
| `:todo/create-layer!` | 1 `assert*` | 80 |
| `:todo/lower-layer!` | 2 `assert` | 93, 98 |
| `:todo/raise-layer!` | 2 `assert` | 103, 110 |
| `:todo/hide-layer!` | 1 `assert` | 117 |
| `:todo/select-layer!` | 1 `assert` | 130 |
| `:todo/drag-layer!` | 1 `assert` | 148 |
| `:todo/drag-enter!` | 1 `assert` | 150 |
| `:todo/drag-leave!` | 1 `retract` | 152 |
| `:todo/drop-layer!` | 2 `assert`, 2 `retract` | 161, 170; 185, 188 |
| `:todo/drag-end!` | 2 `retract` | 179, 182 |
| `:page/begun!` | 3 `retract` | 191, 194; 307 |
| `:todo/add!` | 1 `assert`, 2 `assert*` | 237; 247, 252 |
| `:todo/remove!` | 1 `retract` | 260 |
| `:todo/drag-todo!` | 1 `assert` | 284 |
| `:todo/drop-todo!` | 2 `assert`, 1 `retract` | 286, 294; 304 |
| `:todo/drag-todo-end!` | 1 `retract` | 301 |
| `:todo/rename!` | 1 `assert` | 314 |
| `:todo/check!` | 1 `assert` | 317 |

### What is duplicated

- **The drag's cleanup.** Retracting `:sidebar/dragging` and
  `:sidebar/over` is written three times, once for each action that ends
  a layer drag: `:todo/drag-end!` (179, 182), `:todo/drop-layer!` (185,
  188) and `:page/begun!` (191, 194). Retracting `:list/dragging` is
  written three times too (301, 304, 307). That makes 9 rules for 3
  facts. Each rule reads the fact it retracts, to bind the value.
- **One action, several places.** `:todo/drop-layer!` is 4 rules in two
  blocks. `:page/begun!` is 3 rules in two sections, 113 lines apart.
- **The invocation's derivation.** `:todo/add!`'s three rules each
  derive the new todo, `({:title ?title :at ?at} entity/from ?todo)`.
- **The two-way position.** Lower, raise, drop of a layer, drop of a
  todo and add each come as two rules. One makes the new position
  between two neighbours, the other next to one (guarded by `unless`).
  This is not duplication an approach removes: the cases are real.

## The other fixtures in the agreed spelling

| fixture | `command` | rules that write | by a command | by state alone |
|---|---|---|---|---|
| `layered-todo.clj` | 18 | 30 | 30 | 0 |
| `chat.clj` | 4 | 5 (3 `assert`, 2 `assert*`) | 5 | 0 |
| `table-views.clj` | 9 | 9 (8 `assert`, 1 `retract`) | 9 | 0 |
| `haiku-todo.clj` | 3 | 3 (1 `assert`, 2 `assert*`) | 3 | 0 |
| `haiku-list.clj` | 2 | 2 (`induce` written out) | 2 | 0 |
| `grocery.clj` | 1 | 1 | 1 | 0 |
| `notebook-views.clj` | 0 | 0 | | |
| **total** | **37** | **50** | **50** | **0** |

`haiku-todo.clj` also has 3 top-level writes that are no rules: one
fact, and two sends of `:todo/create` written as data (lines 155 to
158). `grocery.clj`'s `:grocery/flip` (line 37) is the maintainer's
toggle, written today: the command, the state read, `boolean/not`, the
write.

Two fixtures read the invocation entity rather than ignoring it.
`haiku-todo.clj` writes a receipt on it, `(?task :command/status
:done)`. `table-views.clj` uses it as the entity created, `(?c
:table/create-sheet! {…})`, which makes the sheet's entity the
invocation's.

The fixtures still in the older spelling (`todo.clj`, `notebook.clj`,
`table.clj`) write only on commands too. In `todo.clj`, one command
issues another (line 47: `list/archive` issues `todo/complete` for each
todo of the list), which is chaining.

## Tests

A search of `rust/dialog-notation/tests/*.rs` for agreed-spelling writes
with state-only premises found these. The search was a grep, not a full
count.

- `layers.rs`, `NOTES`: `(assert (?n :note/echo ?t) (?n :note/title
  ?t))` and an `induce` copying a title to `:note/kept`. These test
  layer placement, not an application.
- `forms.rs`: `(retract (?list :list/title* ?title) (?list :list/title*
  ?title) (?item :grocery/name ?title :grocery/done true))`, which
  retracts a list's title once an item of that name is done.
- `commands.rs` and `round_trip.rs`, `PING`: `(assert (:demo/ping {:n
  ?n}) (?x :demo/go ?n))`, which sends a command whenever state holds.

So standing reactions to state exist in the language and its tests,
and in no application fixture.

## Where command facts live and what retires them

- `command` expands to a claim `{:cardinality :many :in :channel}`
  (`phase/prelude.clj`, the `:command` rules). A third rule lets a
  command name another layer, `(command (:x {…} :in :memory) …)`.
- A send is the fact of the invocation. Its entity is derived from the
  relation and the payload, and that derivation is among the premises
  (`prelude.clj`, the `:send` rules).
- A command is a row of `channel:`, "the stimulus of the next tick, read
  as a row of `channel:` by a rule premised on it, and gone after that
  tick" (`rust/dialog-repository/src/stack.rs`, module comment). It is
  never committed. A head landing in `channel:` "routes to the next
  round's stimulus and is never committed"
  (`repository/branch/transaction/induce.rs`, module comment, step 3).
  After the dispatch publishes, its commands land once on the channel's
  outside end for providers and `Arrivals` (`stack/arrivals.rs`). "A row
  lives one tick: its expiry is no news to the consumer, and nothing is
  retracted."
- So nothing retires a command fact; it is never kept. What a command
  wrote stays, in whatever layer its rules put it. The drag's session
  facts, for example, stay until another command retracts them, which is
  why the notebook has `:page/begun!`
  (`design/notation-integration.md`, milestone 1.5, gap 6).
- The rules that react to commands live on. An inductive rule is stored
  as `dialog.rule/*` facts and fires from every later commit
  (`notation-integration.md`, L0, "Where rules run from"). "When do they
  need to go away", in the maintainer's words, is answered today only
  by retracting each rule by hand.

## How a rule is retracted today

`(retract rule:<hash>)`, a stored rule's entity alone
(`rust/dialog-notation/src/phase/expand.rs`, "a stored rule's entity
alone"; `compile.rs`, `Step::Unrule`; tests in `tests/retract_rule.rs`).
It takes away every `dialog.rule/*` fact of the rule as stored. A
deductive rule derives nothing more, and an inductive one fires no more
from the next commit, on this branch and on one that pulls the
retraction. What it wrote stays. The spelling is "provisional until the
maintainer picks one" (`tests/retract_rule.rs`). A rule's `:name` is not
stored ("Nothing stores it yet", `phase/compile.rs`, `Compiled::name`),
and it is not part of the rule's identity (`phase/core.rs`). So nothing
can be retracted by name.

## Runaway chains

A rule that sends a command feeds the next round of the same commit.
Induction stops after `MAX_ROUNDS`, 16 (`induce.rs`). A rule the commit
installs itself then fails it with `CommitError::InductionDivergence`. A
rule installed earlier, this replica's or a peer's, is set aside and
reported under `dialog.rule/set-aside`
(`repository/error.rs`, `InductionDivergence`). The check does not see
the cycle.

## The two open defects this touches

Both were found while porting tests to the agreed spelling (port
findings F1(b) and F8, 2026-12-13). Neither is fixed on this branch.

- **F8: assert, retract, assert of one fact in one document leaves
  nothing.** `(assert (x:1 :n/v 1)) (retract (x:1 :n/v 1)) (assert (x:1
  :n/v 1))` with `(claim (:n/v integer) :xyz.n/v)` answers `[]` to
  `(select (x:1 :n/v ?v))`. The older spelling answers the value
  (`tests/apply.rs`, `it_runs_a_write_written_again_in_its_place`, still
  in the older spelling). Forms apply in the order written, so the last
  assert must hold. The cause is not known (H4).
- **F1(b): a send written with a subject is accepted.** `(todo:9
  :todo/add! {…})` passes the check and fires with `todo:9` as the
  invocation's entity. The older pipeline refused it, `Error::Unknown`
  (`tests/notation.rs`, around line 664). A send has no subject today,
  so this should be refused at the check with a specific variant.

How the approaches meet them: B and C give the subject a meaning, the
thing acted on, so F1(b) turns into a check that a send matches its
action's signature. F8 is in the path of top-level writes, which every
approach keeps. Retiring the premised `assert` leaves that path one
meaning, but F8 still needs its own fix.
