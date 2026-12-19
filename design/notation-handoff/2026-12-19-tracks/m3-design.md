Track: **milestone 3, "Sapling-style chat": design and decisions**, in `dialog-db/dialog-db`. Read `design/notation-handoff/2026-12-19-tracks/common.md` on branch `docs/notation-requirements` first and follow it.

**This track writes no production code.** The requirements say milestone 3 is "not ready to build". The open questions in NI are:
- the spelling for moving N keys from an anchor in either direction;
- the data model and window of threads;
- spacer estimates against grow-before-slide.

Your job is to make it ready.

## Read

- **`design/notation-requirements.md`:** milestone 3 (deliverable, criteria 1 to 5, demo), and the "Collections" and "Rendering and subscriptions" requirements.
- **NI's "Milestone 3"** and whatever it says on windows, anchors and ordered logs. Find NI from the requirements file's references.
- **The earlier attempts on remote branches:** `feat/chat-on-notation`, `feat/chat-fixture`, `fix/notation-chat-faults`, `sapling`, `feat/sapling-backports`.
  - Read what they built, what failed and why, from their history and any notes.
  - Do not merge or rebase them.
- **The keyed reads and positions** on `origin/feat/layered-todo-m1`:
  - `dialog/position`;
  - keyed collections;
  - how a select reads a range.

  Criterion 5, the bounded read, depends on them.

## Deliver

In your folder `design/notation-handoff/2026-12-19-m3/`:

1. **`questions.md`:** for each open question, the options, how each meets criteria 1 to 5, your recommendation, and the one question for the maintainer.
2. **`bounded-read.md`:** how a 50-key window over a 10,000-message log reads a bounded number of storage rows, today or with what change.
   - Measure it, not just argue it: a throwaway spike branch `spike/m3-window` with a test counting rows scanned for windows over logs of 512 and 10,000 messages.
   - Record the numbers.
   - If today's engine scans the full log, say where, and what the fix would be.
3. **`plan.md`:** pull requests in order, with the criteria each meets, the files each touches, and sizes. Say what collides with milestones 1.1, 1.2 and 2.

Put the questions to the maintainer one at a time, and record each answer, quoted and dated.

## Done

The maintainer has answered the open questions, the bounded read is measured with a path to criterion 5, and `plan.md`'s first pull request can start. Report with links.
