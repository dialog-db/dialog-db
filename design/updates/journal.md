# Journal: updates

|  | Understanding | Activity |
|---|---|---|
| **Status** | Decomposition is a requirement: a cause, `command`, stands alone, and effects attach apart and are revoked one by one. Every approach already compiles an effect to its own rule; what is missing is a stored cause and a stored effect name. `update` adds only mixed effects in one firing, trigger first. Retraction by pattern removes the measured duplication. | Directing, Deciding: five approaches, the decomposition use case on each, a matrix, a recommendation (E). Nothing decided. |
| **Agenda** | Whether H1 holds (an action is seen in the first round only) and H10 (dormancy costs nothing seen); the maintainer's answers to Q1 to Q9, Q9 (dormant or delete) first. | The maintainer reads the revised matrix and Q9. Then a test for H1, and step 1 of the migration (retraction by pattern), which needs no other decision. |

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

## 2026-12-13, Directing (backtracked from the recommendation): decomposition is a requirement

**Asked.** Nothing new was asked. The maintainer answered the first
draft, relayed by the coordinator: "I'm not actually convinced that
having no way to define command without its effect is a good thing, the
opposite is true actually. I want to be able to decompose so you can
define causes separately from their effects." His position on concepts,
2026-12-02, was read for how a retraction treats what depends on it:
rules whose concept is retracted are skipped, and come back when it is
reasserted; a name reassigned does not remove what held it.

**Learned.**
- The first draft's B let an action's name own every case of it, so
  revoking the name removed effects other documents had attached. That
  is the opposite of the requirement, and it is withdrawn.
- Every approach already decomposes effects, because each compiles an
  effect to its own rule. What no approach has is a cause that is data:
  a `command` is not stored or synced (`notation-integration.md` §5).
  So decomposition is storage work, not a new form.
- With the cause apart, `update` adds over today's rules only several
  effects, assert and retract mixed, in one firing, trigger first. The
  layered todo needs none of that. The drag's cleanup, the one measured
  duplication, goes with retraction by pattern: 9 rules and 27 lines
  become 5 and 8.
- Inferring the cause from `update` heads (first draft, Q3) cannot
  coexist with a cause that stands alone. Withdrawn.
- The first draft's step "a send of an action no update handles is
  refused" is withdrawn too: a cause with no effect is valid.

**Decided.** Not decided. The recommendation moved from B to E: the
cause stored, effects named and revocable alone, a retracted cause's
effects dormant (with delete as the alternative), check-time refusals,
and retraction by pattern. `update` became an optional spelling. It
rests on H1, H10 and Q1 to Q9.

**Backtracked.** Within Directing: the recommendation and the matrix
were reworked on a new criterion. The problem statement changed to name
decomposition.

