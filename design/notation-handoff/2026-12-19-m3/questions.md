# Milestone 3: the open questions

Track: milestone 3, "Sapling-style chat", design and decisions
(`design/notation-handoff/2026-12-19-tracks/m3-design.md`). Written
2026-12-19 against `origin/feat/layered-todo-m1` at `d9745cad5`.

The requirements (`design/notation-requirements.md`, "Milestone 3") list
three open questions: the spelling for moving N keys from an anchor in
either direction, the data model and window of threads, and spacer
estimates against grow-before-slide. They gate the build. One more
question gates criterion 5 and is not on that list: whether the engine
change that bounds a window held as facts is built inside milestone 3 or
before it. `bounded-read.md` measures it. It is put first below, because
the answers to the other three depend on what a window costs.

Each question has the options, how each meets criteria 1 to 5, a
recommendation, and the one question put to the maintainer. A
recommendation is not a decision: each question says "Answer: pending"
until the maintainer answers. His answer is then quoted with its date.

What is already decided, and is not reopened here
(`design/window-bounds/sketch.md`, "What is agreed"):

- The window is state in `session:` and drives a query (2026-11-24, 11-26).
- A window reads a fraction of the list, never the whole list (2026-11-26).
- The engine narrows a scan by a bound that an earlier premise binds
  ("We should do this", 2026-11-26; again 2026-12-01 and 12-02).
- A list is a keyed collection (2026-12-01).
- No custom web component draws the list. A limit or "N after k" is sound
  in a query, because a query is terminal (2026-11-26).
- Not wanted: one live query per segment with constant bounds as the
  target, a row number or an offset, pixels in the session (week of
  2026-11-23).

The criteria (requirements, "Milestone 3"), for reference:

1. Open and post.
2. Scroll either way: a 50-message window draws its entries and bounded
   overscan only; adjacent windows agree on shared keys.
3. The viewport is stable when older rows load above a visible message.
4. Live and isolated: in-window edits update; a new tail message does not
   move a reader in history; two pages scroll independently; switching
   channels leaks no line.
5. The read is bounded: rows scanned, recomputations and nodes drawn are
   the same order of size at 512 and 10,000; a full-log scan sliced
   afterwards fails.

## Q0. Where the run-time key bound is built

**What is true today** (measured, `bounded-read.md`). On `d9745cad5`, a
50-key window held as facts over a keyed log reads 1,130 rows of 512 and
20,106 of 10,000 when it opens, and about 40,700 at 10,000 on every move.
That is the whole log read about four times. Criterion 5 fails, and
the sketch's statement 3, decided 2026-11-26, is still not built.

**Options.**

| | A. An engine PR before milestone 3, on its own integration branch | B. The first PR of milestone 3 | C. Constant bounds through an ask, re-asked per scroll |
|---|---|---|---|
| Criterion 5 | met: the spike reads 206 rows to open and 919 to move, the same at 512 and 10,000 | met, the same | met: it reads 200 rows at both sizes today |
| Criteria 2, 4 | unchanged | unchanged | each scroll is a new subscription, which is not "a session-only change updates the view" |
| Decided shape | keeps it | keeps it | sapling's shape, which the maintainer set aside |
| Collides with | milestone 1's avoid list: `concept/query.rs` (see below) | the same | nothing |

**The collision.** The fix is in `dialog-query`'s planner and
`concept/query.rs` (`ConceptQuery::bounds`, `key_bound`). `common.md`
says to avoid `concept/query.rs` until milestone 1's #1063 and its close
have landed. #1063 is merged into `feat/layered-todo-m1` (`d9745cad5`),
but the close is not. So the engine PR either waits for the close or
touches the file under that rule.

**Recommendation.** B, starting once milestone 1's close has landed. It
then needs no exception to the avoid list. It is the first PR because
criteria 2, 4 and 5 all rest on it. The paging pins
(`paging_tests.rs`) are its gate: the keyed and induced rows, held as
facts, fall from 20,106 to a window's worth at both sizes.

**Question for the maintainer.** "Build the run-time key bound (a
window held as facts narrows its keyed scan) as milestone 3's first PR,
once milestone 1's close lands, with the paging pins as its gate?"

Answer: recommendation taken by the M3 session, 2026-12-19, to confirm (see Answers).

## Q1. Moving N keys from an anchor, in either direction

**The problem.** The window is a half-open key range `[from, to)` in
`session:`. A page knows only the keys of the rows it draws (`data-key`).
To scroll past them it needs keys it has not drawn: "the 50 keys before
k" or "the 50 keys after k". Positions are not numbers, and the tree has
no exact rank, so no rule can compute k − 50.

What exists: `QueryLayer::keys(of, domain, keyed, below, count)`
(`rust/dialog-repository/src/repository/branch/session/keys.rs`, #954).
It reads the `count` greatest keys below a key, at a cost of about
`count` rows from a committed line. It has no forward ("after")
direction, it is not a query and holds no subscription, and the notation
has no spelling for it.

**Options.**

| | A. Two keys from the page | B. An anchor and a count in the window, read by a count-limited premise in a query | C. Two keys, the far one found by a host call | D. Anchor and count, with a rule that finds the far key |
|---|---|---|---|---|
| What the window holds | `from`, `to` | `anchor`, `count`, `direction` | `from`, `to` | `anchor`, `count`, then `from`, `to` |
| Who finds the keys | the page, from the rows it drew | the query, at read time | the page's generic renderer calls `keys` and then writes `from` and `to` | a rule |
| Scroll past the drawn rows | no: it needs keys it never saw | yes | yes | yes |
| Soundness | monotone, fine anywhere | a count limit is not monotone, so only a query can hold it, never a rule (decided 2026-11-26) | fine | **unsound**: a limit in a rule |
| Criterion 2 (adjacent windows agree) | yes | yes, if the anchor is a drawn row's key | yes | n/a |
| Criterion 4 (a new tail post does not move a reader) | yes: a fixed range | yes, if the anchor is fixed and the direction is "before". A window "the last 50" would follow the tail | yes | n/a |
| Criterion 5 | bounded with Q0 | bounded: a walk of about `count` rows, both directions | bounded, with Q0, plus `count` rows per call | n/a |
| Chat-specific script on the page | none, but it cannot reach history | none | a generic call, but the page picks the rows, which NI calls a bypass ("Chat-specific JavaScript … choosing its rows") | n/a |
| "Inspect the visible entries by `select`" | yes | yes: the concept is a query | yes | n/a |
| Engine work | Q0 | Q0 is not needed for this read; it needs a count-limited ordered premise in a query, forward and back (`keys` gives backward only), kept live under a subscription | Q0, plus a forward `keys` | n/a |

**Spelling, for option B.** The read is a premise of the visible-entries
query. It names the collection, the anchor, which side and how many,
for example:

```clj
(query (?p :chat/visible {:key ?k :message ?m})
  (?p :page/channel ?c :window/anchor ?a :window/count ?n :window/side ?side)
  (?c :channel/log* {?k ?m} :from ?a :take ?n :toward ?side))
```

The words (`:from`, `:take`, `:toward`) are placeholders for the
maintainer to choose. The forms it must express are: with the anchor
excluded or included, toward lower keys or higher, at most N, and no
anchor (from either end). "Grow before slide" (Q3) is then arithmetic on
`count` in a rule, with no read: grow means `count := count + 50`;
slide means the anchor moves to a drawn row's key.

**Recommendation.** B. It is the only option that reaches history, keeps
the row choice in the notation, and is sound. It is also what the
maintainer's own proposal of 2026-12-02 implies ("increasing page size"
is a count). Its cost is new engine work: a count-limited ordered read
as a premise, in both directions, kept live. Its live part is the open
risk, because an insert inside the range changes which N rows are taken.
Q0 is still worth building. A and C need it, and so does every window
over a range rather than a count, such as the threads of Q2.

**Revised 2026-12-19, on the maintainer's direction relayed by the M1
supervisor** ("the whole point … was that we would be able to represent
sapling style chat you can scroll and load on demand all in data model
just piping scroll events"). The window follows the prototype of
2026-11-26 (`design/macros/paged-views-spike.md`, the window in the
query): facts in `session:`, scroll events piped in as commands, rules
that move the window, and nothing owned by the renderer. **Why two keys
the page supplies cannot load on demand:** a page knows only the keys
of rows it drew, and a rule cannot find "the 50 keys before k", because
that is a count limit, which is not monotone, and a log's keys are
fractional positions with no arithmetic. **Option E, taken instead of
B:** the post rule keys each message by the channel's post counter
(`:channel/head`, which the chat already keeps), written as a fixed-width
number so text order is number order, plus a suffix that keeps two
replicas' posts at one number apart. The window then holds numbers
(`top`, `size`), a rule turns them into the two key bounds with
arithmetic, and the run-time key bound (Q0) narrows the scan. Grow is
`size + 50` up to a cap, slide is `top − 50`, and rows above the window
are `top`, which also sizes the spacer of Q3. It needs no count-limited
premise, only a formula that writes a natural as a fixed-width key. What
it costs: it fits an append-only log, not a list that inserts between
keys, and posts that collide across replicas make a window hold a few
more than 50. B stays the fallback if the counter-keyed log is refused.

**Question for the maintainer.** "Should a window be an anchor key, a
count and a direction, read in the visible-entries query by a
count-limited premise (option B), rather than two keys the page
supplies?"

Answer: recommendation taken by the M3 session, 2026-12-19, to confirm (see Answers).

## Q2. Threads: data model and window

**What exists.** Nothing. Neither dialog-db's chat fixtures nor
sapling's PDD018 has threads (`feat/chat-fixture`'s header says
"sapling's chat has none"). The requirement's source is the maintainer's
"recreate saplings chat demo with threads and paging and scrolling"
(2026-12-01). The milestone's deliverable and criteria do not name
threads.

**Options.**

| | A. A thread is a channel | B. A thread is a keyed collection of its root message | C. A reply names its root, and a rule derives the thread |
|---|---|---|---|
| Data | a channel entity with `:channel/root ?message`; replies are messages in its log | `?root :message/replies* {?k ?reply}` | `?reply :message/reply-to ?root`; `thread/item` derived |
| Its window | the same window claims, on a second page entity (the thread pane), so it is independent by construction | a window of its own on the pane, over another collection | a window over a derived list |
| Criterion 5 | bounded, the same as a channel | bounded | **fails**: a derived list reads about three times the whole relation even with constant bounds (P0: 30,050 rows at 10,000) |
| Criterion 4 (switching leaks no line) | the same test as channels | a new test | a new test |
| New concepts, views, rules | the post rule takes a root; one view for a thread's header | a second log shape, a second line view or a generic one | a rule and a view |
| Counts (Q3) | a channel's `head` counter, reused | a counter per root | no cheap count |

**Recommendation.** A. A thread is a channel whose root is a message. A
reply is a post to that channel, and the thread pane is a second page
with its own window. Everything built for channels serves threads:
the log, the window, the scroll, the line view and the counter. The
independence and no-leak cases of criterion 4 then cover threads
without new machinery. The cost is one claim (`:channel/root`), one
view, and a rule that opens a thread on a message. C is ruled out by
criterion 5.

**Question for the maintainer.** "Should a thread be a channel whose
root is a message, shown in a second pane with its own window (option
A)?"

Answer: recommendation taken by the M3 session, 2026-12-19, to confirm (see Answers).

## Q3. Spacers: estimates against grow-before-slide

**The problem.** Criterion 3: loading older rows above a visible message
leaves that message where it was, and the scrollable extent stands for
the rows not drawn. NI asks to compare spacer estimates with
grow-before-slide on the same variable-height scroll trace, recording
anchor displacement, peak mounted rows, storage reads and window
updates. Nothing of this is built or measured in dialog-db. Sapling
does all of it in the display (PDD018 "Spacers", "How the rows in view
hold still"; `sapling-renderer/src/plan/`, about 3,700 lines).

These are not exclusive. "Spacers" is how undrawn rows take up room.
"Grow before slide" is how the window changes. The real choices are
where the spacers' sizes come from, and whether the window grows first.

**Options.**

| | A. Sapling's way: the renderer owns spacers | B. The view writes spacers sized from counts in the data | C. B, with the window growing to a cap before it slides |
|---|---|---|---|
| Where a spacer comes from | the generic renderer, switched on by an attribute | an element the view writes before and after the lines | the same as B |
| Its size | the measured heights of rows it met, plus the mean for the rest | (rows not shown) × (a fixed estimate, or the mean height of the drawn lines, which the renderer reports) | the same as B, with fewer slides, so fewer estimates are replaced |
| Rows not shown, from | what the renderer met (the extent grows as one scrolls) | the channel's `head` counter, kept by the post rule, minus the window, minus the rows slid off below (which the session holds) | the same as B |
| Criterion 3 | proven in sapling: anchoring by hand, with browser anchoring off | the renderer still has to hold the anchor when a spacer's rows become real rows of other heights | the same as B, but it happens less often: a grow replaces no rows below the anchor |
| Criterion 5 | no count read | a counter is one row. A count of keys below `from` would be a full scan, so it is not allowed | the same as B; peak mounted rows are bounded by the cap |
| Renderer script | large, and generic | small: size a spacer, report the mean, hold the anchor | the same as B |
| Fits "no custom component", "pixels not in session" | yes | yes | yes |
| Fits the maintainer's proposal of 2026-12-02 | no | yes | yes, his words |

**What has to be built either way.** A generic renderer behaviour that
reports what is in view, holds a pixel anchor, and fires the scroll
command. NI allows it ("A generic renderer may report measurements,
apply markup deltas and preserve a pixel anchor"). Its attribute and
what it promises are not named yet (sketch, "Not agreed yet", 2).

**Recommendation.** C as the design, and decided by the measurement NI
asks for, not by argument. Build the browser scroll-trace harness first
(`plan.md`, PR 5), then the comparison, in one PR. Grow-before-slide
needs option B of Q1 (a count), so it follows Q1's answer. The cap is a
constant of the view (150 rows proposed: three windows). The
counter-based spacer is low by posts that collided across replicas,
which an estimate can bear (sapling, "Counts").

**Question for the maintainer.** "Should spacers be elements the view
writes, sized from a counter rule and the mean drawn height, with a
window that grows to a cap (150) before it slides (option C), confirmed
by the scroll-trace comparison NI asks for?"

Answer: recommendation taken by the M3 session, 2026-12-19, to confirm (see Answers).

## Answers

On 2026-12-19 the M1 supervisor session that started this one stopped
the first question and asked this session not to block on questions. It
asked instead to take each recommendation, record it as provisional
with its alternatives, and continue. None of these is the maintainer's
decision. Each stays open to his confirmation, and `notation-requirements.md`
should not record them as decided until he gives it.

| Q | Taken, to confirm | Alternatives left open | Date |
|---|---|---|---|
| Q0 | B: the run-time key bound is milestone 3's first PR, after milestone 1's close lands, gated by the paging pins | A, an engine PR outside the milestone; C, constant bounds through a new ask per scroll | taken by the M3 session 2026-12-19, to confirm |
| Q1 | E (revised the same day, see Q1): the window is numbers in `session:`, a rule turns them into two key bounds over a log keyed by the post counter, and scroll commands move it | B, anchor, count and direction by a count-limited premise (the fallback); A, two keys from the page; C, a host call to `QueryLayer::keys` | taken by the M3 session 2026-12-19, to confirm |
| Q2 | A: a thread is a channel whose root is a message, in a second pane with its own window | B, a keyed collection of the root; C, a reply-to field and a derived thread (fails criterion 5) | taken by the M3 session 2026-12-19, to confirm |
| Q3 | C: spacers the view writes, sized from a counter and the mean drawn height, with a window that grows to 150 rows before it slides, confirmed by the scroll-trace comparison | A, sapling's renderer-owned spacers; B, view spacers with no grow | taken by the M3 session 2026-12-19, to confirm |

The maintainer's answers, when he gives them, go here, quoted and dated.

## Process decisions on 2026-12-19

Taken with the M1 coordinator's agreement (its message of 2026-12-19),
to confirm with the maintainer:

- `feat/m3` follows milestone 1 by merge, never by rebase. Its first
  move to milestone 1's head (`e541ba47f`) was a fast-forward, since
  `feat/m3` held nothing else. A PR branch takes milestone 1 by a merge
  commit, after `feat/m3` has it, so a PR's diff never carries milestone
  1's `perf/baseline/` changes into the Baseline guard.
- PR 1b (each window of a view by its own bounds) comes before PR 2,
  on its own branch off `wip/m3-key-bound`.
