# Milestone 2: pull requests in order

> **Withdrawn, 2026-12-19.** The maintainer answered: the top shown layer wins, and a read without `:in` reads `:memory` (R45). Nothing is elected by observation. See `decisions.md` and `criteria.md`; this file is kept as the record of what was considered.

For policy E with every eligible candidate observed (`policy.md`), stored
as `storage.md` says. Nothing starts until the maintainer has answered
questions 1 and 2; question 3 decides whether pull request 2 changes the
bare read or only the new elector, and question 4 the spelling in pull
request 4. Sizes: S under 400 changed lines, M 400 to 1200, L over.
Lines include tests.

Each pull request goes from a `wip/m2-<topic>` branch into the milestone
2 integration branch (to be named in the brief that starts the build,
for example `feat/m2`, cut from `origin/feat/layered-todo-m1`), under
the process in `common.md`.

| # | Pull request | Criteria | Files | Size |
|---|---|---|---|---|
| 1 | **The observation record.** Its codec, the derived subject, decoding refusals; the attribute added to the machinery side of the reserved check; a peer's malformed record set aside and reported; an older replica's layer merge carrying records (pinning `storage.md`'s unverified claim) | groundwork for 3 and 5 | `dialog-corpus/src/history/observation.rs` (new), `dialog-corpus/src/tree.rs` (`is_reserved`), `dialog-repository/src/stack/derived_errors_tests.rs`, `stack/convergence_tests.rs` | S |
| 2 | **Election by observation.** `Standing` gains the record's stamp, seen and hid, read only for a contested cell; E's three steps in `Cardinality::elect`; the cross-layer read uses it. NI L14's table as tests: equal editions with reversed value hashes, unequal histories (40 against 2), an unrelated commit, real concurrency in both pull orders and a cold reopen | 3, and 1 and 2 at engine level | `dialog-corpus/src/model/update.rs`, `dialog-query/src/attribute/query/all.rs`, `dialog-query/src/concept/query.rs`, `dialog-repository/src/stack/` (new `observation_tests.rs`) | M |
| 3 | **The write records what it observed.** Succession across layers: seen from a token or the commit's reads, closure, hid, stamp; the record minted with the claim and retracted with it; a bad token refused at the commit with its own variant, nothing written; session candidates per question 5 | 4, 5 | `dialog-repository/src/repository/branch/transaction/succession.rs`, `stack/transaction.rs`, `stack/durable.rs` (`mint`), `repository/error.rs` | M |
| 4 | **The notation.** `:in (last ?layer)` elects across the layers a premise binds and binds `:seen`; a write takes `:seen`; refusals at the check for a `:seen` on a starred or keyed write and for `last` over a layer no premise produces; `accepted.rs` and `election.rs` rows | 1, 2, 4 in notation | `dialog-notation/src/phase/` (the read and write lowering), `src/compile.rs`, `tests/election.rs`, `tests/accepted.rs` | M |
| 5 | **The notebook.** `layered-todo.clj` elects titles and completions with `(last ?layer)` and passes `?seen` in rename and check; milestone 2's rows in `tests/layered_todo.rs` on both providers: criteria 1 and 2, 3 with a second replica receiving the writes in reverse order and a cold reopen, 4, and 5 naming what the edit recorded as seen; NI's extra case, editing Base again once shown; the demo steps; CHANGELOG entry with its "Compatibility and migration" bullet; NI's milestone 2 and L14 sections updated to what was built | 1 to 5, demo | `dialog-notation/tests/fixtures/layered-todo.clj`, `tests/layered_todo.rs`, `examples/layered_todo/host.rs` (only if the row's token needs a type the host does not carry yet), `CHANGELOG.md`, `design/notation-integration.md` | M |
| 6 | **Rivals, readable (F).** Later, not a criterion: the maximal candidates the winner did not observe, as a read beside the title; the notebook marks a contested title | none | `dialog-query`, `dialog-notation`, the fixture | S |

Order: 1, then 2 and 3 in either order (3 needs 1's record; 2 reads
it), then 4, then 5. Pull request 5 is where the Perf gate decides
whether the contested read needs a cache; a cost goes to the maintainer
first.

## What collides

**Milestone 1 (until its close lands).** `common.md` asks to avoid
`concept/query.rs` and `recall.rs` until #1063 and the close have
landed. #1063 has merged (`9fcc0b3`); pull request 2 touches
`concept/query.rs` and waits for the close.

**Milestone 1.1** (#1071, #1077, #1078, #1079: the type check and number
typing in `dialog-notation`). Pull request 4 adds a term form (`last` in
a read's layer) and a write field (`:seen`), which the type check must
type: `?seen` is a bytes value of the engine's, `?layer` an entity. It
touches the same check phase. Take pull request 4 after 1.1 lands, or
keep it to the lowering and give its two new terms to 1.1's check in a
follow-up there. Pull requests 1 to 3 touch no notation file.

**Milestone 1.2.**
- **Reserved prefixes** (`m1.2-prefixes.md`, criterion 15): pull request
  1 adds `dialog.observation/` to the machinery side of the same check
  (`is_reserved`, `tree.rs` line 1696) that 1.2 extends. Whichever lands
  second rebases its list onto the other's. 1.2's prefix list must name
  `dialog.observation/` before a release carries 1.2 without milestone
  2, or a 1.2 replica reports a milestone 2 peer's records as set
  aside (`storage.md`).
- **Legacy removal** (criteria 4a to 4c): no file in common with this
  plan, except `tests/accepted.rs`, which both add rows to.
- **NI "The notation, complete"** (criterion 9): it must list the two
  new forms once pull request 4 lands.

**Milestone 1.5** (drag): touches the host's event path and the
fixture's sidebar; pull request 5 touches the fixture's todo election
and rename rule. Same file, different forms; merge, not a conflict of
design.

**"Macros as data"** (open decision 16): no overlap known.
