# Journal: updates

|  | Understanding | Activity |
|---|---|---|
| **Status** | Decomposition is a requirement: a cause stands alone, and effects attach apart and are revoked one by one. Every approach already compiles an effect to its own rule; what is missing is a stored cause and a stored effect name (E). F, as the maintainer corrected it, is effects on actions with storing as a claim's built-in effect, on E's storage; concepts get no write side. Under the coordinator's formulation (to confirm), `!` names a fact that lives one round, and an effect may be triggered by any relation, stored state included (the queue). Rules fire while they hold, in rounds where what they watch is touched; the existing bound ends runaways. | Directing, Deciding: six approaches, the decomposition use case on each, a matrix (partly predating the correction), a recommendation (E, with F as the surface to put on it if one is). Nothing decided. |
| **Agenda** | Whether H1 holds (an action is seen in the first round only), H10 (dormancy costs nothing seen), H11 (an assert and a retract of one fact in one round), H12 (F's macro changes no behaviour); the maintainer's answers to Q18 first, then Q19 to Q21 and the open ones of Q1 to Q17. | The maintainer confirms or corrects Q18. Then a test for H1, a test of a session-held effect over a pulled fact (Q20), and migration step 1 (retraction by pattern), common to E and F and needing no decision. |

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

## 2026-12-13, Directing: approach F, a read and a write definition for every relation

**Asked.** Nothing was put to the maintainer in this sitting. His idea,
relayed: "what if concept defined how you infer relation from claims and
update (or maybe we call it something else) defined how you interpret
relation. Claims simply would get those interpretations and inferences
without declaring them", with an example whose head is
`(?todo :todo/toggle {})`, whose body reads `:todo/status` and writes
`:todo/status!`, and "I'm implying that ! suffix mutates whereas one
without it queries. I think retract can be expressed as relation without
value part or some concrete sentinel". Two additions, relayed during the
sitting: "Maybe relation name itself needs ! suffix not sure", and, on a
self-write, "Or like in dedalus it happens in next tick". The questions
are written as Q10 to Q16.

**Learned.**
- F compiles to today's `induce` as E and B do: an effect is a rule with
  its head as a premise. For commands it is B with writes marked by `!`.
  Everything decomposition needs is E's storage, which F reuses whole.
  So F is E plus a surface, not a rival to E; it replaces B.
- What F adds that no other column has: a write to a concept means
  something, by the mechanism a send uses; and an effect on a claim is a
  standing reaction, so retiring the premised `assert` (Q1) loses
  nothing.
- The layered todo in F: 44 forms, 131 lines, B's size (E 123). The
  form does not shorten the notebook; retraction by pattern does.
- `!` is a character of a label to the reader (`form.rs`, `atom`); its
  meaning comes from the claims, and `Misnamed` already treats names
  differing by a trailing `!` or `*` as near misses, with `!*` as the
  starred command (`phase/claim.rs`, `undeclared`). The stored attribute
  never carries either. 27 of the 37 commands in the agreed fixtures are
  named with `!`; no fixture declares both `:x` and `:x!`.
- Read as a mode on a mention, `!` makes the head, the send and the
  body's write one notation; read as part of the name, it marks no write
  and F falls back to B.
- The rounds of one commit are already Dedalus's ticks (`stack.rs`, a
  command "is the stimulus of the next tick"); so a chained write and a
  self-write are one rule, and termination is the question: a cycle
  refused at check forbids bounded loops in one commit, a round bound
  fails after acceptance, a commit a tick loses atomicity.
- A commit's first round reads facts that entered by pull (`induce.rs`,
  the watermark lag), so an effect on a claim fires on a peer's writes
  too, as synced standing reactions do today (Q16).
- The spelling `(retract (rule :audit/toggle))` is not available: the
  word `rule` was removed from the notation. Revocation by name is
  recommended with its spelling open (Q7).

**Decided.** Not decided. Recommendation unchanged in substance: E first.
F is recorded as the surface to put on E if one is put on it, in place
of the optional `update`, with Q10 decided first. Recommended answers:
`!` a mode on a mention, `*!` when both apply (Q10); the word `effect`
(Q11); retraction a nested `(retract …)` with `_` (Q12); an effect on a
claim adds to storing (Q13); every write interpreted in the next round,
self-writes included, a cycle refused at check (Q14); a read of a
command refused (Q15). They rest on H1, H10, H11 and H12.

## 2026-12-13, Directing: storing is a persistence rule; a wrapper for retraction

**Asked.** Nothing was put to the maintainer. Two remarks of his,
relayed. On storage: "all asserted facts get persisted afterwards and not
visible to rules in same round." On retraction, a candidate: a wrapper
term in the value of a `!` write, `(?todo :todo/status! (not ?status))`
and `(?todo :todo/status! (not _))`.

**Learned.**
- His remark is how the engine runs a commit today: a round reads one
  frozen view, and what its heads write folds into the commit and is
  read from the next round on (`induce.rs`, steps 2 and 3). So a fact
  asserted to a claimed relation is persisted after its round whatever
  effects exist. Q13 "add" is not a choice but how the engine works, and
  the earlier "base store" and "base-store spelling" options for a
  self-write had nothing to refer to: a self-write is "assert it again
  next round", a question of termination only (Q14).
- What F cannot express on a claimed relation: a write interpreted
  instead of stored (normalising, rejecting). Rejection goes to the
  claim's type at the check; transformation to a relation without
  storage, a command or a concept with a write definition.
- The wrapper shape is better than the nested `(retract …)`: one
  notation for every write, the value carried (starred, keyed, records
  all said), `_` for whatever is there, the same head shape for an effect
  interpreting a retraction, and no sentinel, since it is a term wrapper
  as `(max ?x)` is. Its word is the problem: `(?todo :todo/done! (not
  ?done))` reads as the toggle. `retract` in the same place cannot be
  read as a value.
- The layered todo's counts do not change (44 forms, 131 lines): the
  wrapper reshapes lines, it does not add or remove them.

**Decided.** Not decided. Recommendations revised: Q12, the wrapper
shape with the word `retract`; Q13, recorded as the engine's rule with
nothing to decide; Q14, a cycle refused at the check, self-writes
included, with `MAX_ROUNDS` as the guard for peers' effects.

## 2026-12-13, Directing: the maintainer proposes `void`

**Asked.** Nothing was put to him. His proposal, relayed: the wrapper's
word is `void`, and "We can update language to call it voiding a claim
instead of retracting a claim." He also named a separate suffix as a
candidate.

**Learned.**
- The separate suffix loses to the wrapper: one character between
  asserting and voiding, a third suffix to combine with `*`, and `_`
  still needed for whatever is there.
- One word for one concept reaches past the wrapper: the top-level
  `retract` and `retract*`, the core form's `:retract`, 4 prelude rules,
  47 messages, 5 public Rust names of `dialog-notation`, 22 fixture
  lines, 119 occurrences in notation test strings, and the notation's
  docs. Counted in [read and write](read-and-write.md#what-choosing-void-would-rename).
- The engine's "retract" is a different thing: a fact removed from a
  tree, used for blobs, delegations and cells too, and `retract!` is a
  key of stored rule descriptors, so renaming it is a storage change.
- "Voiding a claim" collides with "claim" as the declaration's word
  (Q17).

**Decided.** Not decided; see the next entry. The note had first
recorded `void` as his decision and was corrected.

## 2026-12-13, Directing: the word is open again

**Asked.** Nothing was put to him. He said, relayed: "Ok I'm not fully
convinced on changing language to voiding yet."

**Learned.** The wrapper shape is not in question, only its word and
the rename that `void` brings with it.

**Decided.** Nothing. Q12 is open again on the word: `void` (his
proposal, with the rename in
[read and write](read-and-write.md#what-choosing-void-would-rename)) or
`retract` (the existing word, no rename). The worked examples went back
to `retract`, the language today. The rename inventory stays as the cost
of choosing `void`, without a special refusal for the old word: a
removed form fails as any unknown form does (his rule of 2026-12-13, on
removing `query`). Q17 is a consideration under `void`, not a decision
to make now.

## 2026-12-13, Directing (backtracked within F): F's scope corrected, the queue, `!` as one round

**Asked.** Nothing was put to him. His messages, relayed by the
coordinator. On F's scope: "I'm not sure I recall proposing this"; "I
did not mean to imply that every concept has write either"; effects are
defined on actions, and "every claim has builtin effect because well
that is what asserting claim does". On reacting to state: "in dedalus …
you can define queues that come to existence when certain conditions
emerge"; "it seems desirable to have an ability to allow other machine
to write a something that my machine reacts to"; on one condition in an
effect's head, "you should have a concept to define that circumstance
… Which does sound principled even if sometimes inconvenient". On `!`:
"perhaps we could define `:job/pending!` relations as single time stamp
ones … definitely remove need for commands I think. Or maybe
`:job/done!` is just a sugar for relation on the :channel?" On firing:
"our model is also while holds, but we simply use channels so it holds
for single run and in other cases we retract so it again does not hold
more than once"; "We already have limit on induction to oscillating
cases or runaway loops". On who reacts: "if you do `:todo/toggle!` it
would happen locally because it lives for a tick, but if you do
`:todo/toggle` then it's up to you to capture audience either in a field
or by placing it in the layer where recipient reacts". On an unknown
entity: "say that you could omit entity"; "I like idea of omitted entity
implying derive from relation name + value as shortcut."

**Learned.**
- "Every relation has a read definition and a write definition" was the
  agent's generalisation of his idea, recorded as his. F is corrected:
  effects on actions, storing as a claim's built-in effect, which a
  user-defined effect does not replace or intercept. Writing through a
  concept leaves F and stays the agent's extension.
- The coordinator's earlier recommendation to refuse effects triggered
  by stored state is withdrawn. The queue needs them: a concept of the
  circumstance and an effect triggered by it.
- As read in `induce.rs`, the queue runs on the engine as it is: a
  pulled fact enters the next local commit as watermark lag, the concept
  over it changed derivedly so the effect is evaluated in full, and the
  write of `:job/done` makes the concept stop holding. Not tested.
- How a rule fires, from `induce.rs`'s module comment: evaluated in a
  round only if an attribute it watches was touched, then against all
  that holds, a write that changes nothing contributing nothing, the
  loop bounded by `MAX_ROUNDS`. "Edge-triggered" in approaches (D) and
  prior art was loose; replaced. Transients being "visible to rule
  bodies for exactly one round" (the doc comment of `induce`) supports
  H1 as read; H1 stays a hypothesis until tested.
- The coordinator's formulation of `!` as a one-round relation gives
  `!` one meaning, so Q10's two readings no longer compete; a command is
  a `!` relation with no stored counterpart. Caveat: a concept cannot
  derive a one-round event, since it holds as long as its premises; an
  effect sends it.
- Who reacts follows from the relation: a `!` fact never syncs, so its
  effects are local; a stored relation's effects fire on peers' writes,
  addressed by a field or a layer. That closes Q16. Rules already run
  from session layers, which are not synced (NI §2 L0; `stack.rs`), so
  a session-held effect is local; whether it fires on pulled facts is
  not established (Q20).
- Named channel layers are used in the code at the host boundary
  (`channel:box`, `channel:view`, `channel:host`), and in no fixture
  (Q19).
- An omitted subject derived from the relation and value is how a
  subjectless send is read today (the prelude's `:send`); two identical
  sends are one entity.

**Decided.** Nothing by the topic; the status stays Deciding. Closed by
the maintainer's statements: Q14 (the existing bound, so T1 and the
cycle refusals of Q4, the recommendation's item 4 and migration step
5 are withdrawn) and Q16 (the
trigger's spelling decides who reacts). Q10 closed into Q18, which is
open. New and open: Q18 (confirm the one-round formulation), Q19 (named
channels' other uses), Q20 (an effect held in a session layer), Q21
(one relation as an effect's trigger, or several conditions). The
matrix cells and migration step 8 that rest on the generalisation are
marked as predating this revision, not recomputed.

**Backtracked.** Within Directing: F's model, recorded as the
maintainer's, was the agent's; the column is re-scoped, its rewrite of
the layered todo kept with the parts that rested on a concept's write
side marked.

