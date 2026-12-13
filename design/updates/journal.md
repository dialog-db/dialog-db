# Journal: updates

|  | Understanding | Activity |
|---|---|---|
| **Status** | Every rule that writes in the agreed-spelling fixtures (50) is triggered by a command; none reacts to state. An action's effects are spread over rules that nothing ties together; rules are removed only by hash; a rule's `:name` is not stored. A macro over `induce` gives one place per action and a name; removal by name, subject-shaped sends, inferred types and check-time refusals each need a further step. | Directing, Deciding: four approaches rewritten, a matrix, a recommendation (B, built from the macro B1). Nothing decided. |
| **Agenda** | Whether H1 holds (an action is seen in the first round only); whether the expander supports the macro as written (H5 to H8); the maintainer's answers to Q1 to Q8. | The maintainer reads the matrix and the questions. Then a test for H1 and the expander tests, before step 1 of the migration. |

## 2026-12-13, Directing: from the maintainer's idea to four approaches and a matrix

**Asked.** The maintainer's idea, relayed with the coordinator's
suggested shape, and later his remark that `update` "could just be a
macro also compiling to induce we already have". No question was put to
him in this sitting. The questions are written in
[questions](questions.md).

**Learned.**
- Counted from the code: 18 commands and 30 writing rules in the layered
  todo, all triggered by a command; 37 and 50 across the agreed
  fixtures, none triggered by state alone. Standing reactions appear in
  tests only.
- The engine already gives most of the semantics the shape asks for. A
  command lives one tick in `channel:` and is never committed, and the
  rules on it run in one round against one view, in one commit. So
  "consumed after apply" and atomicity need no engine work, if H1 holds.
- What is missing is ownership and the check. `:name` is not stored, so
  nothing can be removed by name. The check sees each rule alone, so a
  subject on a send (F1(b)) and a cycle of sends get through.
- The rewrite does not make the notebook much shorter: B is 114 lines
  against A's 142, and B1 138. The cases are real.
- A could write the drag's cleanup once with a concept (H3). The
  duplication is partly the fixture's choice.
- B and C differ in one cell. D is the only approach that needs the
  engine and weakens the check.

**Decided.** Not decided. The recommendation is B, built from B1, and
it rests on H1 and on Q1 to Q8. The maintainer's remark made the macro
the first step and the leading column. Scope: writing through a concept
is a later step, kept apart ([writing through](writing-through.md)).
