# Milestone 3: the plan

Pull requests in order, each with the criteria it meets, the files it
touches and its size. Written 2026-12-19 against
`origin/feat/layered-todo-m1` at `d9745cad5`. The order rests on the
recommendations in `questions.md`. Where an answer differs, the PRs
named under it change, and this file is updated with the answer.

Sizes: S is under 300 lines changed, M is 300 to 1,000, and L is over
1,000. Tests are counted.

Integration branch: `feat/m3`, from `origin/feat/layered-todo-m1`, cut
now (2026-12-19, on the M1 supervisor's word that milestone 1's close
does not touch `concept/query.rs`), and merged forward when the close
lands. Each PR comes from a `wip/m3-<topic>`
branch (`common.md`, "Code"). The branch is not created by this track:
this track writes no production code.

## The order

```
PR 1 run-time key bound ──┬── PR 2 chat at 10,000 (criteria 1, 5) ── PR 4 window rules, threads (2, 4)
                          │                                              │
PR 3 counter-keyed log ───┘ (Q1 = E)                                     PR 5 renderer + trace (3) ── PR 6 demo
```

PR 1 and PR 3 are independent engine work and can run in parallel.
PR 2 needs PR 1. PR 4 needs PR 2 and PR 3. PR 5 needs PR 4.

## PR 1. A window held as facts narrows its keyed scan

State 2026-12-19: built on `wip/m3-key-bound`; two independent reviews,
the second READY; `dialog-query` and `dialog-repository` lib suites green.

**Meets:** criterion 5, rows scanned, for a range window. The paging
pins are the gate.

**What.** A comparison whose other side an earlier premise binds bounds
a keyed collection's scan by that row's value, row by row. This is the
sketch's statement 3, decided 2026-11-26. The spike
(`bounded-read.md`) shows it takes three changes, and that the second
is as necessary as the first:

1. The planner records comparisons of two variables beside those with a
   constant (`proved_ranges`), as a type of their own. The spike used
   reserved names in the `proved` environment as a stand-in.
2. The planner costs a collection read whose key such a comparison
   bounds, by a variable already bound, as a ranged scan. Without this,
   one of the head's plans reads every body first, on a cost tie, and
   the open stays at 20,106 rows at 10,000.
3. The collection read takes the key range from each incoming row
   (`ConceptQuery::bounds` / `key_bound`, per row, in
   `evaluate_unsorted`).

The spike measured 206 rows to open and 919 to move by one row, the
same at 512 and 10,000. PR 1 also traces why a one-row move reads about
18 windows' worth rather than the 2 of H2, and cuts it if it can.

**Gate:** `paging_tests.rs`. The keyed and induced rows held as facts
fall from 1,130 and 20,106 (open) and 2,767 and 40,719 (move by one) to
the same number at 512 and 10,000, near the constant window's 200. The
spike's walk test (opening, shift by one, adjacent window, reverse,
jump), ported with asserted counts. Every existing pin elsewhere is
unchanged, or moved in the same PR with the reason.

**Files:** `rust/dialog-query/src/planner.rs`,
`rust/dialog-query/src/planner/plan.rs` (a `Header` field for the
relative ranges, in place of the spike's encoding),
`rust/dialog-query/src/concept/query.rs` (`bounds`, `key_bound`,
`evaluate_unsorted`), possibly
`rust/dialog-query/src/concept/query/affected.rs` (the move),
`rust/dialog-repository/src/repository/branch/paging_tests.rs`, and
`CHANGELOG.md` (a window held as facts reads a window's worth).

**Size:** M.

**Perf gate:** this should only lower rows read. If the Perf gate's
`window-joined` scenario moves, it moves down. A baseline is
re-recorded only with the maintainer's approval (`perf-baselines.md`).

## PR 1b. Each window of a view by its own bounds

Found while building PR 1 (2026-12-19). PR 1 ranges a list's read by
facts only where that read has one incoming row, a window named by its
entity: the plan is built from that row's bounds. A rule that reads
every page's window at once (the window's entity free) still reads the
whole list. It reads 200,000 rows for two windows over 10,000 entries,
whether the list is named or not, and the answers are right
(`it_pins_the_rows_two_windows_read_with_the_windows_free`). The cause
is not traced to the end:

- With nothing named, the planner reads every message's body first.
- With the list named, the window rows still do not reach a ranged scan.
  A rule that can yield several rows per message is read through the
  per-field relation path, not the one-plan path.

The chat's visible-entries concept reads `?p` free, so PR 2 either
reads each page's window with the page named (one subscription per
page), or PR 1b lands first and plans a range per row, or per group of
rows with equal bounds.

**Size:** M.

## PR 1c. The same range for a keyed read the notation writes

Found by PR 2 (2026-12-19, `bounded-read.md`, "The chat as the notation
compiles it"). The notation compiles `(?c :channel/log {?k ?m})` to an
attribute premise of a keyed collection, which #1102 and PR 1b do not
range: the chat's page reads its whole log on every step (10,154 rows at
10,000 messages, 666 at 512). PR 1c gives that premise the run-time key
range, the planner cost, and the per-row read, in
`rust/dialog-query/src/attribute/query/dynamic.rs` and `planner.rs`. Its
gate is PR 2's `chat_scale.rs`: equal rows at 512 and 10,000.

**Size:** M.

## Follow-up: the bound's supplier is planned first even when it scans a whole relation

Found in PR 1c's review (2026-12-19). `ranging_cost` caps the cost of any
premise that binds a variable a keyed read's range waits on. For a window
that is right: a few facts range a long list. But in a rule such as
`(?c :channel/log {?k ?m}) (?m2 :message/position ?p) (< ?k ?p)` the
supplier is a scan of every message, and the log is then read once per
row with a range that may cover most of it. Answers are unchanged; the
read can cost O(N·L) where it was O(L + N). The concept path has done
this since #1107; PR 1c extends it to every keyed read the notation
writes. To do: cap only a supplier whose own read is not a whole-relation
scan (its entity or a field bound, or few facts by declaration), and pin
the shape above in a plan test.

## PR 2. The chat at 10,000 messages

**Meets:** criterion 1 (open and post, out-of-order fixtures in key
order, an empty channel's first post live), and criterion 5's harness
at the notation level: rows scanned, recomputations, and nodes drawn
through `HtmlMount`.

**What.** The base's `chat.clj` and `chat.rs` extended:

- a fixture of two channels, one of 10,000 messages and one of 512,
  inserted out of key order;
- the post form's handler (`:onsubmit` asserting `chat/post`);
- the page's window over the log, with a test that counts the three
  measures at both sizes. This replaces feat/chat-fixture's two
  `it_measures_*` tests, which only printed their numbers.

**Files:** `rust/dialog-notation/tests/fixtures/chat.clj`,
`rust/dialog-notation/tests/fixtures/chat-list.clj`,
`rust/dialog-notation/tests/chat.rs`, and possibly a new
`tests/chat_scale.rs` if the 10,000 fixture slows `chat.rs`.

**Size:** M.

## PR 3. A log keyed by its post counter (Q1, option E)

Replaced 2026-12-19: Q1 is now option E (`questions.md`). The
count-limited premise of option B is the fallback, and is not planned.

**Meets:** criterion 2, "scroll either way" past the drawn rows, all in
the data model.

**What.**

- A formula that writes a natural as a fixed-width text key, so text
  order is number order.
- The post rule keys a message by `:channel/head` and a suffix that
  keeps two replicas' posts at one number apart.
- The window holds `top` and `size` in `session:`. A rule derives the
  two key bounds with arithmetic, and the visible-entries concept
  compares the keys with them, which PR 1 narrows at run time.
- Tests:
  - a window past the drawn rows reads its own rows only, at both
    sizes;
  - two replicas posting at one number both show;
  - a key the formula cannot write is refused at the check, with its
    variant.

**Files:** `rust/dialog-query/src/formula/` (the formula),
`rust/dialog-notation/tests/fixtures/chat.clj`, `chat.rs`, and
`CHANGELOG.md`.

**Size:** S to M.

## PR 4. Window rules and threads

**Meets:** criterion 2 (session-only window changes update the view,
adjacent windows agree, nothing deleted) and criterion 4 (an in-window
edit updates its line, a tail post does not move a reader, two pages
are independent, a channel switch leaks no line).

**What.**

- The scroll command and the rules that move the window: grow to the
  cap, then slide (Q3). These are notation, not Rust.
- Threads as channels with a root message (Q2, option A): one claim,
  the rule that opens a thread on a message, and the thread pane as a
  second page.
- A test for each case of criteria 2 and 4, through `Live` and the
  stack, so `session:` is seen. The sketch's statement 5 was found
  untrue on 2026-12-02 (a view on `Live::new(branch)` did not see
  `session:`). Re-check it on the base first; if it still fails, that
  fix comes first in this PR.

**Files:** `chat.clj`, `chat-list.clj`, `chat.rs`, and possibly
`rust/dialog-repository/src/stack.rs` (statement 5).

**Size:** M.

## PR 5. The generic renderer and the scroll trace

**Meets:** criterion 3 (a stable viewport), and the comparison NI asks
for: spacer estimates against grow-before-slide on one variable-height
scroll trace, recording anchor displacement, peak mounted rows, storage
reads and window updates.

**What.**

- `dialog-html`'s applier, generic and switched on by an attribute that
  the maintainer names:
  - it reports the keys in view;
  - it sizes view-written spacers from a row count and the mean drawn
    height;
  - it holds the pixel anchor while rows replace spacer room.
- A browser test, with Playwright and Chromium (both preinstalled), that
  replays one scroll trace and records the four numbers for each
  strategy.
- R32 holds: the page knows nothing of chat.

**Files:** `rust/dialog-html/src/applier.js`, `rust/dialog-html/src/lib.rs`
(the attribute in the policy), `rust/dialog-html/src/policy.rs`, a new
browser test, and the chat example's page.

**Size:** L. Sapling's renderer plan is about 3,700 lines. The view-written
spacers of Q3 C should need a fraction of it, because the data gives
counts and the window gives the rows.

## PR 6. The demo

**Meets:** the demo as written: open the 10,000-message channel, read
the tail, scroll to the top and back, switch channel, post, and show the
visible-entries concept answering by `select` without the page.

**What.** `rust/dialog-notation/examples/chat/`, beside `layered_todo`:
a server, the generic `index.html`, and a script of the demo's steps.

**Size:** S to M.

## Collisions

**Milestone 1** (`feat/layered-todo-m1`, #1063 and the close). PR 1
touches `concept/query.rs`, which `common.md` says to avoid until the
close lands. PR 1 starts after it (`questions.md`, Q0). PR 4 may touch
`concept/query/affected.rs` and `stack.rs`, which are not on the avoid
list.

**Milestone 1.1** (`feat/m1.1`: the type check and number typing,
#1071, #1077, #1078, #1079). On 2026-12-19 its branch adds nothing over
milestone 1's head (`git diff --name-only feat/layered-todo-m1...feat/m1.1`
is empty), so the collision is by subject, not by file:

- PR 3's spelling goes through the notation's check and compile
  (`dialog-notation/src/compile.rs`, `phase/compile.rs`), where
  milestone 1.1 works. PR 3's notation half waits for milestone 1.1, or
  is rebased on it by merge. Its engine half does not wait.
- PR 1 types its run-time bound from the window's claim (`text`). Mixed
  number keys are milestone 1.1's territory. PR 1 keeps to text keys,
  as `key_bound` already does.
- `chat.clj` uses `natural` (`:message/time`, `:channel/head`). If
  milestone 1.1 changes how numbers type, PR 2's fixture follows it.

**Milestone 1.2** (`feat/m1.2`: refusing writes to `dialog.` relations).
The chat writes only `xyz.chat.*`, so it has no collision in data. If
PR 3 or PR 5 stores anything under `dialog.` (it should not), milestone
1.2's refusal applies to it.

**Milestone 2** (the conflict policy, NI L14). The chat's log is
cardinality one per key. Two replicas posting at the same key are
elected as any cell is, so milestone 2's change to election changes
which message wins a key. It does not change the window. Posts derive
fresh keys (`dialog/position`), so the collision is rare. No file
collides with milestone 2's plan as briefed
(`2026-12-19-tracks/m2-design.md`), whose work is in the electors and
layers, beyond the shared `concept/query.rs` if its election runs there.

**Macros as data** (open decision 16). PR 3's spelling and PR 4's rules
are notation forms, which that milestone may later express as macros.
Neither depends on it.
