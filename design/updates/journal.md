# Journal: updates

|  | Understanding | Activity |
|---|---|---|
| **Status** | Decomposition is a requirement: a cause stands alone, and effects attach apart and are revoked one by one. The direction (2026-12-14, the coordinator's formulation, agreed to by the maintainer as a whole): `effect` is a prelude macro over `induce`, one relation in its head as trigger, premises in its body, its writes `(assert FACT)` and `(retract FACT)`; a claim's layer says whether it is retained, a claim in the channel being an instant that holds one round and does not replicate, in place of `command`; `!` is no rule of the language. An effect has a head (for now, the maintainer) and is found by its head signature, then narrowed by its name; a keyword after a form's head is a relation on the form's own entity, un-namespaced ones built-in (R40), so `:name` is a built-in relation on the effect; a name holds a set. What the engine must build is E's: an effect's name stored, retraction by pattern, dormancy. Macros are data (R33). An effect whose relation is never asserted is never loaded. Rule heads can retract today. | Directing, Deciding: a direction agreed to as a whole, its lines to confirm. The skill's vocabulary has no state for "direction chosen, details to confirm" (Designing needs the approach decided), so the status stays Deciding. |
| **Agenda** | Q26 (what is stored so a query finds effects by head signature: today's `dialog.rule/on` lists every premise's attribute, so the head needs its own fact; and whether a signature is more than the relation), Q27 (how a claim's layer is written: `:in :channel` after the head by R40, recommended, or a separate keyword; its attribute and cardinality), Q9 (dormancy); the lines of the direction he has not spoken to directly; H1, H10, H12; H11's test; still open from before: Q1, Q2's subject check, Q4, Q19, Q20. | The maintainer answers Q27 and Q26. Then migration step 5 (retraction by pattern), which needs no decision, a test for H1, and Q27 decided before step 1. |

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

## 2026-12-13, Directing: `!` just asserts; F re-rated; rule heads can retract

**Asked.** Nothing was put to him. His answer to Q18's core, relayed by
the coordinator: "You are right there is no difference for the concept
because it derives whenever conditions are true so once is not a thing
there. So I guess ! just means assert relation and when claim is
asserted builtin effect persists it".

**Learned.**
- `(s :r! v)` asserts the relation `:r` for one round. A claim's
  built-in effect persists it; a relation with no storage persists
  nothing and its assertion only triggers its effects. "Once" does not
  apply to a concept. `!` only asserts; removal's spelling and word stay
  open (Q12), and the retraction wrapper inside a `!` mention now has to
  be weighed against an assertion-only `!`.
- Read literally, "assert relation" names the relation `:r` and puts
  `!` on the mention, so the previous entry's reading that the 27
  `!`-named declarations keep their names does not follow; whether a
  declaration carries `!` is open.
- The coordinator's reading, to confirm: `command` goes as a separate
  kind; a payload declaration stays so sends are typed, its form's name
  open. And a recommendation, to confirm: a `!` on a relation with
  neither a claim nor an effect is refused at the check (Q22).
- With the core answered, F's cells in the matrix could be re-rated
  (header, lifetime, typing, chaining, standing reactions, sync, what is
  accepted runs, a write to a concept, cost), and E to C's chaining cell
  and E's accepted-runs cell lost the cycle refusal. The decomposition
  example and the toggle example in F no longer write through the status
  concept; they assert `:todo/done` into the editing layer. Migration
  step 8 is rewritten, dropping the cycle check and writing through.
- Rule heads can retract today, checked in the code: the stored
  descriptor's `retract!` head (`dialog-query`
  `rule/inductive/descriptor.rs` lines 39 to 44), written by
  `rust/dialog-notation/src/compile.rs` line 1172, applied by `induce.rs`
  lines 2139 to 2143 and tested (`it_consumes_a_message_via_a_retract_rule`).
  The `induce.rs` module comment (lines 66 to 69) listing "the `retract!`
  head polarity" as not here yet is stale; the note was right, and its
  path is now given in full. `induce.rs` lines 565 to 576 also answer
  H11 as read.

**Decided.** Nothing by the topic; the status stays Deciding. Q18's
core is answered by the maintainer; its remaining part (the payload
declaration's form, whether a declaration carries `!`) stays open. Q22
is new. Still marked as depending on open questions: migration step 8's
sub-steps 1 (the retraction wrapper, Q12), 3 and 4 (Q18) and 5 (Q22);
the declarations in F's rewrite, written without `!` and with
`command` standing in; the cost cell of F in the matrix.

## 2026-12-13, Directing: several effects on one relation, one trigger, channels

**Asked.** Nothing was put to him. Three messages, relayed by the
coordinator. On several effects: "could we have multiple effects on the
same relation act like union effectively? It does make sense, but it
also breaks my goal of retract effect (rule) by name. It does seem like
allowing only one would really be problematic especially in our setting
where others could define effects also and then one of them would cause
other to get cancelled". On channels: "We have those mostly so that you
could have separate channels on the rust end to react to, but
potentially those could be reframed as same channel but filters you can
react to. Although one nice thing about current version is that
asserting onto :channel is implicitly loopback … If we settle on same
channel we'd have to come up with some other way to denote this".

**Learned.**
- Several effects on one relation all fire, a union; one effect per
  relation is rejected (his statement). The note already assumed it
  ((k), decomposition).
- The coordinator recommends, to confirm, that an effect's name is its
  own, `:name` after the head, namespaced like a relation name, removed
  by retracting that name; unnamed effects named by content; a later
  effect of the same full name replacing the earlier. All but the last
  agree with E's stored `:name`. Replacement conflicts with Q8's earlier
  "add" (resting on his 2026-12-02 words about concepts) and with Q7's
  two documents sharing a name; both sides are put in Q7 and Q8.
- Q21 is answered by the coordinator's reading of "principled even if
  sometimes inconvenient", to confirm: one relation as trigger, further
  conditions in the body, a circumstance of several conditions named as
  a concept.
- On channels the coordinator recommends, to confirm: `(s :r! v)` alone
  is the loopback, and a send for an outside consumer is
  `(s :r! v :in channel:view)`; one channel with host-side filters is a
  later option outside this topic. Checked: resolve accepts a constant
  `channel:<name>` layer on a fact (`phase/resolve.rs`, `placed`, lines
  590 to 606), and a stack lands such a write on the channel's outside
  end; no notation test writes one, and whether a subjectless send keeps
  its `:in` through the prelude's `:send` rules was not checked.

**Decided.** Nothing by the topic; the status stays Deciding. Q21 is
answered pending confirmation. Open and now first after Q18's remaining
part and Q22: Q8, add or replace by an effect's full name.

## 2026-12-13, Directing: a claim absorbs `command`; Q21 decided; who reacts; a name holds a set

**Asked.** Nothing was put to him. His answers, relayed by the
coordinator. On Q18's remaining part: "Probably claim could absorb it
instead and ! will signal it's not retained" and "Without a claim shape
/ type will be ambiguous for the effect so I think it needs a claim, it
may not need a layer though in the claim definition." On Q21: "I'm ok
requiring that you have to define concept to describe a circumstance".
On who reacts: "I meant ! assertion is command so it isn't retained
hence does not replicate and therefor other peers can't react".

**Learned.**
- There is no separate `command` form (his statement). A relation
  asserted with `!` is declared by a `claim`, which gives the effect its
  shape and type; a `!` on the declared name says it is not retained;
  such a claim may not need a layer. The coordinator's reading of the
  spelling, to confirm: `(claim (:todo/toggle! {:at float}))` is not
  retained, `(claim (:todo/status text) :app.todo/status)` is;
  `(?t :todo/status! "done")` asserts the retained one and
  `(?t :todo/toggle! {:at 1})` the not-retained one. Today `command`
  already expands to a claim (`phase/expand.rs`, line 13), and a claim
  named with `!` is accepted (`tests/star.rs`, around line 152).
- Telling a declaration's `!` from a mention's `!` matters in four
  places (Q18): resolve's lookup, which needs that no relation is
  declared both `:r` and `:r!`; Q15's refusal of a mention without `!`;
  which relation an effect is triggered by; and the attribute derived
  from the name. F's port becomes 27 declarations that keep their names
  and 10 that gain `!`; F stays at 44 forms (18 `claim`, 26 `effect`)
  and 131 lines. Migration step 8 and the matrix's F cells are revised.
- Q22 narrows: every `!` mention now has a claim, so what remains is a
  `!` on a concept's relation; recommended refused, to confirm.
- Q21 is decided by him: one relation triggers an effect, and a
  circumstance of several conditions is a concept.
- Who reacts is his rule: a `!` assertion is not retained, so it does not
  replicate and other peers cannot react. As a consequence, an effect
  triggered by `:r!` runs only where the assertion was made, and an
  effect triggered by a retained `:r` runs wherever the persisted fact
  arrives. Placing an effect in a session layer is an option for the
  retained case only (Q20).
- The coordinator withdraws "a later effect of the same full name
  replaces the earlier". The one recommendation on record, to confirm: a
  name holds a set of effects; the same name on another effect adds to
  it; retracting the name removes all of them; retracting one effect's
  own text removes that one. This agrees with Q8's earlier "add" and
  Q7's shared names, so the conflict recorded in the entry above is
  gone.

**Decided.** By the maintainer: no `command` form, a claim declares a
`!`-asserted relation (Q18), and Q21. By the topic, nothing; the status
stays Deciding. Open: the claim's spelling, Q22 and Q8.

## 2026-12-14, Directing: a direction, `effect` as a macro, the layer says what is retained

**Asked.** The coordinator put a reduction to the maintainer, and asked
whether `(_ :dialog.effect! ?effect)` in his sketch installs an effect
or reads installed ones (not yet answered). His messages, in order,
quoted whole in [read and write](read-and-write.md#what-the-maintainer-said-in-order-2026-12-14):
(a) a sketch for retraction, an effect with `:name` after its head and
effects found by `effect/match` and `dialog.meta/name`, and "if no one
asserts that relation effect will have nothing to do and will have no
overhead"; (b) "perhaps no ?" on one relation as trigger, then "giving
a state a name isn't actually a bad idea", and "Maybe effect can then go
back to having (assert (…)) and (retract (…))"; (c) "if we say it stick
for one turn it won't have to replicate"; (d) "Does ! suffix even needed
at this point ? … maybe target layer was enough ?"; (e) on the
reduction: "Yeah I think effect as a macro seems visible now and
arguably a better choice" (he meant viable).

**Learned.**
- The direction, the coordinator's formulation agreed to as a whole in
  (e): a claim's layer says whether it is retained, a claim in the
  channel being an instant (what `command` expands to today,
  `phase/expand.rs`, line 13); `command` is removed; `!` is no rule;
  `effect` is a prelude macro over `induce` with `(assert …)` and
  `(retract …)` in its body; several effects on one relation all fire,
  each stored with its name and trigger; an instant is local, a
  retained claim replicates; `channel:` is the loopback and `:in
  channel:<name>` an outside consumer; an omitted subject is derived;
  macros are data (R33), so the engine must build only a stored name,
  retraction by pattern and dormancy.
- Superseded by it, kept as history and marked with the date: `!` as a
  write mode, as a one-round assertion, and as a mark of a not-retained
  claim; the claim's "built-in effect" wording; the refusal of declaring
  both `:r` and `:r!`; Q22. The claim absorbing `command` stands, with
  the layer saying what `!` was to say.
- Closed: Q5 (body), Q6 and Q11 (`effect`), Q13 (persisting is what
  `assert` on a retained claim does), Q15 (a concept reading an instant
  is a concept); and, on the coordinator's reading, to confirm, Q8
  ("adds") and Q12 (`retract`, `void` withdrawn). Q17 is moot; Q10, Q18
  and Q22 are superseded. New: Q23 to Q27.
- Fact found here: the example claim, `(claim (:todo/toggle {}) :in
  :channel)`, is not accepted today. A claim must say its attribute, and
  a document's claim that says `:cardinality :many` with no star is
  refused, while `command`'s claim says `:many` (`phase/claim.rs`,
  `declared`, `Claim::unstarred_many`). That is Q27.
- Fact: the maintainer's "no overhead" holds on the engine as it is;
  dispatch is trigger-indexed, and a rule that watches no touched
  attribute is never loaded (`induce.rs` module doc, lines 1 and 9 to
  13).
- The layered todo rewritten in the direction's spelling, its names kept
  as the fixture has them: 44 forms (18 claims in the channel, 26
  effects), 131 code lines, the same as the 2026-12-13 spelling; nothing
  renamed.
- Checked against the reduction: (b)'s "perhaps no ?" leans away from a
  required head, which the reduction keeps (Q21, Q25), and (b)'s "a
  concept should be able to have relation with ! In the body" is
  answered by `!` being no rule rather than by allowing it. (a) writes
  the writes as `!` mentions, `(?todo :todo/status! ?next)`, and the
  trigger as a quoted pattern; both predate (b) and the reduction, which
  replace them with `(assert …)` and `effect/on` (Q26). Nothing in (a)
  to (e) contradicts the reduction outright.

**Decided.** By the maintainer, on an opinion: the direction as a whole,
"arguably a better choice". Its lines he has not spoken to directly stay
to confirm. The status stays Deciding: the skill has no state for
"direction chosen, details to confirm", and Designing needs the approach
decided.

## 2026-12-14, Directing: an effect found by head signature; keywords on a form are relations on it

**Asked.** His answers, relayed by the coordinator. On Q23: "Well it was
a gesture at however we store those, I could not recall exactly how we
store rules by my point was we would want to find it by head signature
and than narrow down by name metadata". On Q25: "I think for now lets
say it does because that is how we can revoke them." On Q24: "Ok this is
frustrating that we still have not captured this and I have to repeat
this once more but idea is that :foo and other keywords on forms meant
to be relations asserted on the form itself so effect entity will get
:name relation and non name-spaced relations are meant to be reserved
for builtin's only. It might be a good idea to do the same for macros,
which works out for things like view/html as not being part of the
core." On Q27: "Yeah I'm not sure what the right spelling for this
should be if I'm honest elsewhere :in is in the head and meant to be
parameter for the entity, but in here there is no entity so that does
not exactly feel right". On stopping the trim of `!`: "I don't recall
on last one, but I'm not super worried about it either way".

**Learned.**
- Q23 closed: his sketch's `(_ :dialog.effect! ?effect)`, `effect/match`
  and `dialog.meta/name` were a gesture, not a form. The requirement:
  find an effect by its head signature, then narrow by its name.
- Fact: `dialog.rule/on` holds one entry per attribute any premise of an
  inductive rule reads, `when` and `unless` alike
  (`rust/dialog-query/src/rule/statement.rs`, `on_attr`, `on_entities`).
  An effect's head becomes one of its premises, so this index does not
  single out the head; Q26 is restated as what must be stored so a
  query finds effects by head signature. The coordinator's `effect/on`
  recommendation stands, to confirm. Agent's reading: a signature is
  the head's resolved relation, its attribute rather than its short name
  so two claims of one name and different types stay apart; whether he
  means the payload's shape too is his.
- Q24 closed by his rule, R40 (`design/notation-requirements.md` on
  `origin/docs/notation-requirements`): a keyword on a form is a
  relation asserted on the form's own entity; un-namespaced relations
  are built-ins; an application's metadata is namespaced. So
  `(effect HEAD :name :app.todo/flip-status premise… (assert …))`. The
  note no longer proposes `dialog.meta/name` as a spelling; the
  attribute that stores `:name` is an implementation matter.
- Q25 decided for now by him: an effect has a head.
- Q27 stays open on his doubt. The coordinator's recommendation, to
  confirm: by R40, `:in :channel` after the head is a relation on the
  claim, while `:in` inside a fact's head stays the fact's parameter, so
  the two positions already differ. The alternative: a separate
  built-in keyword for a claim's layer. Fact noted: a claim's layer may
  end its head today, the position he reads as an entity's parameter.
- The compatibility check on stopping the trim is closed: v0.5.0 has no
  `dialog-notation` crate (`git ls-tree v0.5.0 rust/`), so nothing it
  stored was derived from a notation name; and he is "not super
  worried".

**Decided.** By the maintainer: Q23, Q24 (by his rule R40) and Q25 (for
now). By the topic, nothing; the status stays Deciding.

## 2026-12-13, Directing: `:in` stays in a claim's head; `command` may be a macro over `claim`

**The maintainer's words** on the coordinator's Q27 recommendation,
`(claim (:todo/toggle {}) :in :channel)`: "Clever but inconsistent with
other claims where I think :in was in the head to convey an idea that
you can pass it if not set. Maybe lets consider what claims expand to
and then decide how to align it with commands. Maybe we even bring
command as macro that expands to claim".

**Result.** The coordinator's recommendation is withdrawn: `:in` after
the head contradicts what `:in` in a head means, a parameter a fact may
pass and the claim's layer where it does not.

**Facts** (`rust/dialog-notation/src/phase/prelude.clj`, the rules named
`:command`; `src/phase/claim.rs` module doc), read on `feat/m1-view`:

- `command` is already a macro in the built-in prelude, not a core form.
  `(command (:todo/create {:title text}) :app.todo/create)` expands to
  `(claim (:todo/create {:title text}) {:the :app.todo/create
  :cardinality :many :in :channel})`.
- A claim's layer may already end its head:
  `(claim (:grocery/done boolean :in :memory) :demo.grocery/done)`.
- A claim does not expand further: the analyzer keeps it as the record
  of a short name, its type, its layer and its attribute.
- What a command has beyond its claim is in Rust, not in the expansion:
  a premise may read it with no subject (`Claim::command`), a send's
  entity is derived from the attribute and payload (`invocation`), and
  the view branch tells a command by shape (`Claim::marks_command`).

**Coordinator's recommendation, to confirm.** A claim in the channel is
written as any claim with a layer, `(claim (:todo/toggle {} :in
:channel) :app.todo/toggle)`; `command` stays as the prelude macro that
writes exactly that; and the three behaviours above stop being a
command's and become any claim's (a fact written with no subject
derives one from the relation and the value, which he accepted on
2026-12-14). Open inside it: whether the expansion still needs
`:cardinality :many` once the subject is derived from the payload.

## 2026-12-13, Directing: Q27 decided; a command is a claim in the channel, cardinality one

**The maintainer's words.** "I think command can't be cardinality many
or we are violating * suffix rule. Also seems like `(command
(:todo/create {:title text}) :app.todo/create)` Could expand to `(claim
(:todo/create {:title text} :in :channel) :app.todo/create)` I agree
with your recommendations".

**Decided, by him.**

- Q27: a claim in the channel is written with its layer ending its
  head, `(claim (:todo/toggle {} :in :channel) :app.todo/toggle)`.
- `command` stays as a macro in the built-in prelude and expands to
  exactly that claim. The expansion no longer writes `:cardinality
  :many`: an unstarred name holds one value a subject, a command's too.
- What was a command's alone becomes any claim's: a fact or premise
  written with no subject derives one from the relation and the value;
  nothing tells a command from another claim by shape
  (`Claim::marks_command` goes).

**What follows, coordinator's reading.** Two sends of one command with
different payloads in one turn are two subjects, so both hold with
cardinality one. Two with the same payload are one fact (already the
coordinator's call "two identical sends in one document are one send").
A send written with an explicit subject, `(?todo :todo/toggle {})`,
holds one payload a subject a turn; a second, different payload on the
same subject supersedes the first, as for any unstarred relation.

## 2026-12-14, Directing: command and claim, reopened by the maintainer; not decided

The decision of 2026-12-13 (a command is a claim whose head ends `:in
:channel`) is **reopened**. His words to the coordinator: "I'm actually
not sure about command vs claim seems like something does not exactly
fit there". Nothing below is decided unless marked.

**His points, verbatim, to the coordinator.**

- On a command as a message with no subject (coordinator's option C): "I
  like C but effect now can no longer act on regular claims, although
  maybe you can make a case that conditions should produce named command
  for effects to act upon, which I can accept, but the other is that we
  actually do need entity in for invoked commands so that effects could
  assert status on them"; "I am also not sure what is the point of
  `:app.todo/toggle` if command is just local one off trigger that is
  never persisted. I think case could be made that for external
  processes it still something worth having."
- "It seems like maybe where is another route here where what we call
  command today is perhaps something like type (it is not a right word,
  but I don't have a good one) where claim is a type in specific layer."
- "Also I think inductive rules should be able to say where command goes
  as in target channel, but I don't think UI should have that capability
  in fact even concepts don't really get to say that because deductions
  aren't on any particular layer right ?"

**Relayed by thread thr_efgcrzvpyg as his, same day (not seen by the
coordinator).** Layer and cardinality are a claim's concern, not a
command's. For milestone 1 the written forms are the contract and the
expansion is provisional: `(command (:todo/create {:title text})
:app.todo/create)`, its `:in` variant stays ("we need a way to send
command to different channels … it's not handlers job to decide where
command goes"); a handler sends `(:todo/create {:title ?t})` and names
no layer; a rule receives it with an explicit subject,
`(?invocation :todo/create {…})` or `(_ :todo/create {…})`, never the
subjectless premise; an inductive rule's assert may say `:in
channel:outbox`.

**Coordinator's proposal, to confirm.** One notion, the relation (short
name, value type, qualified attribute), with three declaring words that
say where its facts come from: `claim`, stored in a layer; `concept`,
derived, in no layer (NI, "A deduced fact is in no layer"); `command`,
sent, for one turn. A command is a sibling of a claim, not a claim in a
channel. A send derives an invocation entity, which a rule binds in the
subject position and may assert status on. Who may name a destination:
a declaration (the default), an inductive rule's write (overrides it);
never a handler, never a concept (refused at the check). An effect's
head is any relation.

**Open.** Whether that proposal is his route and whether "relation" is
the word; what makes an invocation's entity unique per post (derived
from relation and payload alone, a status from one toggle shows on the
next identical one; the host's event nonce would do); whether
`:cardinality` has any meaning on a command.

**The word, decided by him (2026-12-14).** Not "relation": "I think
attribute is a more correct term, it's an attribute without stating
channel / layer or entity it comes from or goes to". So the shared
notion is the attribute: a qualified name and its value's type, saying
nothing of a layer, a channel or an entity. It is the word the code and
the engine already use for it (a claim's `:the`). Coordinator's reading,
to confirm: `claim`, `concept` and `command` each give an attribute a
short name and say where its facts come from (stored in a layer,
derived, sent). Still open: whether he takes the three as siblings, and
what makes an invocation's entity unique per post.

**Correction by him (2026-12-14).** "`app.todo/toggle` is attribute
identifier not an attribute itself. Although I'm still not sure if
attribute implies cardinality or not". So: the qualified name is the
attribute's identifier; the attribute is more than its name (at least
its value's type). Open, his: whether an attribute implies a
cardinality. Coordinator's recommendation, to confirm: it does not;
cardinality stays with the short name's star on a `claim` or `concept`,
since "one" is an election among the values a replica holds and a
command's invocation is its own entity. Not checked: whether the
engine's attribute descriptor carries cardinality in its identity.

## 2026-12-14, Directing: the maintainer's proposal to drop `command`; under discussion, nothing decided

**His proposal** (his full message is in the coordinator's transcript,
thread thr_c4retia4dz): (1) ditch commands, keep claims; (2) cardinality
many needs no declaration, a `*` on the name in a premise or assertion
proposes it; (3) a concept still declares its relation with an explicit
`*` for many, else the check reports the misalignment; (4) a `!` on an
assertion means asserted for a tick, not retained, replacing command;
(5) `(assert (:todo/toggle! {:todo ?t}))` is `(assert (:todo/toggle
{:todo ?t}) :in :channel)`; (6) a premise `(?task :todo/toggle! {…})` is
that read `:in :channel`. He also asked: whether a claim should declare
a layer at all ("If we just left layer out of claim definition things
would become simpler"); whether a concept should need a claim, given the
attribute identifier seems irrelevant to it; whether channel and session
are still worth telling apart; and whether layer types (memory, session,
channel) should become lifecycles or modalities, at the cost of
expressing precedence (session first, then memory).

**Coordinator's reply, to confirm** (flaws found and a suggestion):
write-side cardinality cannot be left to each use, since an unstarred
write supersedes and a starred one adds; `!` should mean a lifetime (this
tick, local) and not be a synonym of `:in :channel`, which is an
addressed, asynchronous send; an unsuffixed read must not see tick
facts; an invocation needs a unique reference, not an entity derived
from its payload; layers stay as places (precedence, visibility) while
lifetime becomes the write's modality. Prior art cited: Dedalus
(`@next`, `@async`), Bloom (table, scratch, channel; `<=`, `<+`, `<-`,
`<~`), Eve (`@event`, `@session` bags; bind and commit), Datomic
(cardinality in schema), Erlang/OTP (call, cast, references,
`gen_statem` postponing).

**Later the same day, his words.** On the invocation's entity: "whether
channel loopbacks and on what entity claim is asserted is channels
choice … Overall I don't want to fully randomaize invocations"; which
revision counts: "Stack". On refusing `!` with a layer or a channel
without `!`: "Runtime errors is violation of the general policy … how
could you do such a thing … where layers are stored things looked up at
runtime", and "Maybe it's ok to make ! mean send to loopback, and you
simply to `(assert (:mail/send {}) :in channel:outbox)` when you want to
send to other channels. You could even do the routing through rules."
On a handler addressing a named channel: "Seems like a bad idea, but
maybe not … Other end of the spectrum would be no just ! into loopback
and effect there can decide … Maybe we do not even need loopback
channel as a thing and ! just a way to trigger effect".

**Coordinator's position after it, to confirm.** The coordinator's
check was wrong: `:in ?layer` is bound from data, so no check can know
a layer from a channel, and none is needed. `!` is an event: it holds
for the turn, rules read it with `!`, nothing retains it, and it is not
a channel. Its entity is derived from the attribute's identifier, the
payload and the stack's revision. `:in` is an address resolved when the
write runs: a layer retains, a channel sends; either is accepted. `!`
with `:in` on one fact is refused by its spelling alone. A handler
posts only `!`; rules do every write and all routing.

**His refinement, same day.** "I think maybe ! implying just assertion
to :channel and on read from channel and removing ability to specify
:in gets all the benefits without any of the tradeoffs so it could just
be a shot form for querying and asserting into channel as opposed to
memory". So `!` is a short form: `(:todo/toggle! {…})` is that fact
asserted into, or read from, `:channel`, and a `!` fact takes no `:in`.
The channel stays a thing (outside consumers still see what is sent);
the coordinator's "an event, not a channel" is withdrawn. To pin,
coordinator's recommendation: a read with neither `!` nor `:in` does
not see the channel, which differs from what milestone 1 builds (a rule
reads a command with no mark).

**Settled by him, same day**, on what an unmarked read covers: "Read
without :in and no ! defaults to memory (unless I'm mistaken) and read
with ! would read from channel. Reading from any other layer would
require explicit :in". So: no mark reads and writes memory; `!` reads
and writes `:channel`; anything else names its place with `:in`. The
coordinator's question is answered (an unmarked read does not see the
channel). Not verified in the code by the coordinator: what an unmarked
read covers today; milestone 1's rules read a command unmarked because
its declaration carries the channel.

**More from him, same day.** Invocation entity, decided for now: "I
would start with attribute identifier + payload and consider adding
revision in the future if it proves problematic. Reality is revision
itself could be carried by the payload and often it probably should.
Perhaps we should expose general context into the handlers so they
could easily be added to the payload, but again we should not solve
this right now." Cardinality: he is "not opposed" to the star in the
claim but fears "people may not add * suffix and not realize that
election takes place". A concept's claim: "I'm ok with not requiring it
and inferring it instead"; open, his question: a claim and a concept of
one name and different types, forbidden locally perhaps, but "how to
deal with two emerging after pull is not obvious to me".

**Coordinator's suggestions, to confirm.** Election: keep the unstarred
name as one value by the default elector, say in the spec that it is
short for a concept electing among candidates, and let a starred read
of it show every candidate, so the election is inspectable. Same name,
two types: the attribute is its identifier and its type together (the
code already identifies a claim by name and signature), so two types
are two attributes and both answer, each read seeing the one its terms
fit; refuse two types of one identifier in one document at the check;
after a pull, keep both and answer a query listing identifiers held
under more than one type.

**His position on defaults, same day.** Today's election stays, made
clear in docs. What still bothers him: "for claims cardinality many is
the right default where I think for concepts cardinality one is. So
ideally those defaults are what you get if you're sloppy and engine
steers you into right direction"; a read of a claim could carry a clear
marker, "not just (max ?t) / (min ?t) / (distinct ?t) / (total ?t) but
we also have to specify (last ?t) and maybe even (each ?t)"; a concept
with many is rare but datalog gives products by default, and
"`:my/mode*` instead of `:my/model` seems somewhat inconsistent with
claims". On two types of one name: "what if one type is superset of the
other and some query with cardinality one pulls subset that both
satisfy ? … implicit election again … is dissatisfying".

**Coordinator's suggestions, to confirm; after milestone 1.** No star
anywhere: the mode is a word at the place that reads or concludes
(`last`, `max`, `min`, `distinct`, `count`, `each`); a bare variable
reading a claim is `each`, as in Datalog; a concept's head must
determine one record a subject (the existing undetermined-head check),
so a sloppy concept is asked for an elector or an explicit `each`. Open
inside it: a write that replaces, as against one that adds. Two types:
a read resolves by the reading document's own declaration, never by
which stored values fit, so no read spans two types and nothing is
elected; one document declaring an identifier under two types is
refused at the check; a reader wanting both declares a union type.

**His answers, same day.** Two types: "if there is an ambiguity
compiler rejects and list out options to choose from and compiled
version inlines unambiguously so other forms added have no impact."
Defaults: the star-less design "leaves write ambiguous whereas * suffix
handled it for us. So maybe what we have today is better ?"
Coordinator's answer, to confirm: keep the star as it is today; make
the election visible in docs and through a starred read of the
candidates. Distance of the two-types rule from the code, not verified:
resolution is by fit (`Relations::fitting`) and must become by
declaration with a refusal listing the choices; and the set-aside of a
synced rule typing a relation unlike the one standing first
(`QuarantineReason::Unlike`, built this week) contradicts "other forms
added have no impact" and would have to go once the type is part of the
attribute.

**His last two answers, same day.** Resolution: "Document may not have
own declaration so resolution from db and surfacing choice if there are
multiple is required." On the type becoming part of the attribute, so
that two types are no conflict and the "unlike" set-aside goes away: "I
like that". All of today's decisions were relayed to thread
thr_efgcrzvpyg.

## 2026-12-15, Directing: an unmarked read covers every layer; `!` is the channel; a claim carries no `:in`

Recorded by the milestone 1 supervisor (cloud session), from the
maintainer's answers in that session. His words are quoted verbatim;
everything else is marked as the supervisor's reading, to confirm.

**Unmarked reads, revised by him** (this revises "Settled by him, same
day" of 2026-12-14, where an unmarked read defaulted to memory): "we
actually may have to do that unmarked read should read from all layers
and unmarked write maybe writes into :memory by default That said !
marked reads should imply reading from :channel and note accept :in".
Supervisor's reading, to confirm: an unmarked read covers every layer of
the stack, as milestone 1 does today; an unmarked write goes to
`:memory`, as today; `!` reads and writes `:channel` and takes no `:in`.

**What is allowed, his examples.** "we should allow `(assert (?todo
:todo/status :done) :in :session)` and should allow `(assert
(:todo/toggle {:todo ?todo}) :in channel:outbox)` what we should not
allow is `(assert (:todo/toggle! {:todo ?todo}) :in channel:outbox)`
because `(assert (:todo/toggle! {:todo ?todo}))` is shortcut for
`(assert (:todo/toggle {:todo ?todo}) :in :channel)`".

**Concepts and claims, his words.** "Concepts are defined as `(concept
(?todo :todo/model { :title ?title :status ?status }) ...)` so we don't
have where :todo/model goes and claims no longer carry `:in` hence it
all aligns no ?" Supervisor's reading, to confirm: a claim's declaration
no longer names a layer (the proposal of 2026-12-14, "take the layer out
of a claim's declaration", now stated by him as the model); where a fact
goes is said by the write (`:in`, `!`, or the `:memory` default), never
by its declaration. Not yet said by him: what `command` becomes once a
claim carries no layer.

**The subjectless premise.** Milestone 1's contract said a rule receives
a command with an explicit subject, never the subjectless premise. His
words: "Yes that was decided because I thought writing (_ :todo/toggle
{:todo ?todo}) is not much longer but less ambigius. I'm ok with
compromising this though." So the subjectless premise may stay.

**`command` goes, his words (same day).** Asked whether "a claim carries
no `:in`" is decided and what `command` becomes: "Yeah we use claims,
just assert them on a channel and most often on :channel via ! suffix".
Supervisor's reading, to confirm: decided that a claim's declaration
names no layer and that `command` is dropped; what milestone 1 calls a
command is a claim, asserted on a channel, usually `:channel` through
the `!` suffix. When this is built (before or after milestone 1) is not
yet his answer; the supervisor recommended right after milestone 1 and
before tonk switches, since answers do not change and an old spelling
is refused at the check.

## 2026-12-16, Sequencing: source maps after the realignment

**Asked.** Whether a definition's source map, designed on 2026-11-19 and
built on `wip/engine-fold` but never merged, should land in milestone 1
so that refusals of stored rules name variables as they were written.

**Decided.** By the maintainer: "We can do sourcemap after", and "We also
should do source maps only after we realign with decisions we make like !
instead of commands to avoid redo when we change notation stuff again."
Source maps come after milestone 1, and after the notation is realigned
with the decisions recorded here (`!` as the channel mark, `command`
dropped, claims carrying no `:in`). A fold's helper relation, which any
stored rule can conclude today, is deferred to the same definitions work
and written up as dialog-db/dialog-db#1055 ("Yes, but make sure we write
it up").

**The agent's reading, to confirm.** The order after milestone 1 is
therefore: realign the notation, then store definitions with their source
maps, then #1055 and macros as data.

## 2026-12-16, Spelling direction: everything is a relation

The maintainer: "As of spelling general direction is that we everything becomes expressed as relation claims are
relation from entity to value, concepts are relations from entity to derived records and formulas are relations
from inputs to outputs". Earlier the same day, on the formula spelling: "I don't know what the spelling is I
suppose", having recalled `([?x ?y] + ?z)`; the record (R13, legacy track L11) has `({:of ?x :with ?y} math/sum ?z)`.

Supervisor's readings, to confirm:
- Both spellings fit the direction: inputs in the subject place, the formula as the relation, the output in the value
  place. They differ in whether inputs are a named record or a positional tuple, and whether operator names like `+`
  exist. A named record says which input is which (the minuend of a difference, optional inputs) and is shaped like
  a concept's record; a tuple is shorter for arithmetic.
- A comparison `(?a < ?b)` already fits: subject, relation, value.
- A nested expression in a value place, `(?r = (+ (+ ?x 0) ?y))`, does not fit: an expression is not a term. Under
  this direction it goes, with the hidden intermediate that made it unsupported under `unless`.

**Aliases as prelude macros.** The maintainer: "I think aliases could still work e.g `([?x ?y] + ?z)` Could perhaps
be written as `((+ ?x ?y) = ?z)` Which I'd imagine expands to `([?x ?y] + ?xy)` `(?xy = ?z)` And ideally those could
actually be expressed and macros in prelude not something notation needs to support as special case".

Supervisor's readings, to confirm:
- The expansion needs a fresh variable (`?xy`) that cannot collide with the author's: macros as data need hygiene.
- Under `unless` the fresh variable belongs to the negation, so `(unless ((+ ?x ?y) = ?z))` expands to two premises
  negated together. Lifting the first out of `unless` is exact only for formulas that always give exactly one result.
  The exact expansion, for every formula, is a helper rule laid for that one read: its head carries the variables
  bound outside `unless`, its body is the expanded premises, and `unless` negates the helper's one premise. A division
  by a whole zero then gives the helper no row, so `unless` holds, as it should. This is also how `unless` over
  several premises could be a prelude macro rather than an engine feature.
- Macros as data start after milestone 1 (decision 10), so none of this is milestone 1.

**Hygiene by hashing; an inline form.** The maintainer: "Our macros should just leverage hashing everything is
content addressed so we could potentially derive things but if not maybe we do need some inline form as I think
you're saying here perhaps any binary formula could be written in form of (op ?x ?y) instead of ([?x ?y] op ?z) or
maybe even as ?x op ?y directly".

Supervisor's readings, to confirm:
- A hashed name works for hygiene when it is spelled in a namespace no author can write, and derived from the
  subexpression and its scope. Two identical subexpressions then share one variable. That is right for a formula
  that gives exactly one result, and it joins what the author meant as two for a formula that can give several.
  Inside `unless` the helper rule keeps the name local to the negation.
- `(op ?x ?y)` is an expression: a term standing for a value, used where a value goes, `((+ ?x ?y) = ?z)`. A macro
  expands it into the relation form. It is the legacy `(+ ?x : ?y)` without the label.
- `?x op ?y` as a whole premise, `(?x + ?y)`, reads as the relation shape: `+` relating `?x` to `?y`, as
  `(?a < ?b)` does. So it cannot also mean "the sum of ?x and ?y" there; at most it could appear inside an
  expression place.

**General forms noted, out of milestone 1.** The maintainer: "Ok maybe make some notes on general forms we want and
lets leave it all out of M1, I'm not even sure we need + in first place given math/sum which I assume is same with
different spelling". Notes in `forms.md`. Checked: `+` compiles to `math/sum`.

**Decided: no second spellings.** The maintainer: "Yeah I'll drop all the cute spelling that were added as second
path that was never min intention and in fact is a violation of my expectations". Each formula has one spelling, its
relation form; anything else is a prelude macro at most, never a second path through the check.

Supervisor's reading, to confirm: what goes is the operator expressions (`(+ ?x ?y)`, `(?r = (+ ?x : 1))`, and the
labelled `(+ ?a : ?b is: ?c)`); comparisons such as `(?a < ?b)` and `(?a = ?b)` stay, since they are already
relations of the shape subject, relation, value. Timing: with the legacy spellings in milestone 1.2, not milestone 1.

**Constraints are not formulas.** Asked whether comparisons go with the operator spellings, the maintainer: "constraints
like = <= >= aren't the same for me, those are constraints not formulas". So `(?a = ?b)`, `(?a <= ?b)`,
`(?a >= ?b)` and the like stay as they are; the one-spelling decision applies to formulas.

## 2026-12-16, DECIDED: number typing follows Roc

The maintainer: "Like if type does not contradicts we use usage to infer if it contradicts we raise it at compile
time asking user to use conversion that it is", and, on the supervisor's comparison with Roc and Elm: "Your roc's
analysis was right which is what I tried to articulate I think". Then: "Maybe also capture it as decision so we don't
have to go back to discussing this again".

The decision, settled; do not reopen without the maintainer:
1. A number's type comes from its use (claims, fields, other operands). Uses that agree are accepted.
2. Uses that contradict are refused at the check, naming both types and the conversion to use. Different declared
   number types contradict, sized types included (`natural8` and `natural`, `float32` and `float`). No implicit
   widening.
3. A literal takes the type its use needs; a whole literal fits any number type, a fractional one only a float type;
   one out of its type's range is refused at the check.
4. Conversion is always explicit, by a formula (`math/floor`, `math/round`, `math/truncate` today; the rest in #1064).
5. Unlike Roc, nothing fails at run time: where Roc crashes (overflow, integer division by zero) a formula gives no
   row, and its docs say so.
6. One deliberate difference, for now: `/` takes any number type and gives a float (the maintainer, 2026-12-15:
   "it probably should be inferred as float even if it's / 2"). It may move to Roc's rule, floats only, once the
   conversions of #1064 exist.

Where earlier rulings in `design/notation-handoff/2026-12-14-cloud/legacy-number-ruling.md` differ from this, this wins.

**The principle behind number typing (DECIDED).** The maintainer: "Lets make a rule more clear and then judge thing
based on that, if operation does conversion that will be lossy we want user to make that decision intentionally".
On `/` refusing a natural or integer operand (its values past 2^53 do not fit a float exactly): "yes, unless doing it
now is cheaper". It is not cheaper now: most division probes of the legacy slice divide naturals, so they would all
change in a round already running. Built in milestone 1.2, with the conversions (#1064).

Supervisor's application, to confirm:
- `/` of a type whose every value is exact in the result's float (natural8/16/32, integer8/16/32, float32 into
  float) is accepted; of `natural` or `integer` it is refused, asking for a conversion.
- A decimal literal such as `0.1` into a float type is how a float literal is read (nearest), not a conversion.
- Open: the principle allows a lossless widening without a conversion (`natural8` into `natural`, `float32` into
  `float`), where R41 rule 2 refuses every pair of different declared types. Milestone 1 keeps R41's stricter
  refusal, which accepts nothing lossy.

**DECIDED: a lossless widening needs no conversion.** Asked whether, under the lossy-conversion principle, a widening
that loses nothing (`natural8` into `natural`, `float32` into `float`) happens without a conversion, the maintainer:
"Allow lossless widening". This amends rule 2 of "DECIDED: number typing follows Roc": uses of different number types
contradict only when joining them would lose a value; a narrower type flows into a wider one that holds every value
of it. Milestone 1 keeps the stricter refusal (it accepts nothing lossy); the widening is built in milestone 1.2 with
`/` and the conversions (#1064).

### 2026-12-17: a result outside its number type produces nothing

Asked: "I'd say it clips to upper bound if it's out of bound. Is that how arithmetics usually works in typed systems?" After the answer that typed languages stop or wrap by default and clip only when asked: "Sounds good and maybe we document it in docs and in the future add version pf sum that clips and once we have reports we report".

Decided: out of range concludes and writes nothing, as the guide's lens reads nothing. Later: an explicit clipping sum, and a report of dropped results (dialog-db/dialog-db#1069).

### 2026-12-17: data written between releases needs no compatibility work

Asked about rules that an unreleased build stored, which keep concluding out-of-range values: "I don't care about anything between 0.5 and next one we'll release". Supervisor's reading, to confirm: compatibility is owed only to what a released version stored or synced.

## 2026-12-17: an unspecified type is a type hole, not `any`

The case: a relation declared with no value type holds 0.1 (`x:2`), and a float32 relation holds 0.1 (`y:1`). `(?p :a/any ?v) (?q :r/f32 ?v)` met only 0.5, but the same premises written in the other order, or on one subject, met 0.1 too.

The maintainer:
- "Also order of premises should not matter because order of execution does not match order author used."
- "So if we were to write (?v = 0.1) I think answer is yes because number in both cases would need to be read as f32 and it should not matter if we read from constant or from storage"
- "Well I think number literals should be inferred as numbers and the inference intersects it with usage narrow it down. If there is inconsistency that should be a compile error. So we don't really have any type we have type hole I think is actual frame and in notation you don't actually say `any` you just don't specify type"

The supervisor's reading, to confirm:
- A variable's type is the intersection of every use of it in the rule. A literal starts as "number", and a read of a relation with no declared type adds nothing.
- An inconsistency is refused at the check.
- Every read of the variable goes through the type that results, including reads of relations with no declared type. So the 0.1 above meets in every spelling.
- dialog-query's planner already works this way (`TypeEnv::infer_for`, stamped on each scan by `narrow_attribute`). The one bare two-premise join that loses 0.1 is a defect in that path.
- The notation check still counts an unspecified type as a type of its own when refusing mixed arithmetic (the 2026-12-16 narrowing). Under this framing that refusal is narrower than needed, but it is not unsafe.
- Not settled by the framing: a stored 2.5 in a relation with no declared type, read by a variable an integer read narrows, is seen as 2 by the guide's lens. That is data, not a type inconsistency, and it stays with the open M1.2 question about rounding down.

## 2026-12-17: a v0.5.0 replica may fail on a set this release writes

The case, from reading v0.5.0's source at tag v0.5.0 (not run): `varkey::value_payload_len` rejects value tags past `number:` (9), and a set is tag 25. The scan in `tree.rs` turns a key it cannot parse into `InvalidKey`; it does not skip it. So once this release writes a set, a v0.5.0 replica syncing the same branch fails any read whose scan crosses that fact. Reads that cross none answer as before. How v0.5.0's sync handles those blocks was not traced. Nothing in this release can change what v0.5.0 does.

The supervisor recommended accepting it as a documented breaking change, since dialog is 0.x: the CHANGELOG says that v0.5.0 and this release should not share a branch once sets are written, and the change is marked breaking. Stopping sets from reaching old peers by negotiating versions in sync was the alternative, and is not milestone 1.

The maintainer: "Accept v0.5.0 break"

2026-12-17, later. Where the type-hole check belongs. The maintainer: "And no I want to make fix for inference part of M1 which is why I asked you to write an issue so I can get other agent fix it. That said it could M1.1 in the end they are arbitrary I just don't think it is usable until this is fixed properly." The check side is dialog-db/dialog-db#1071, part of milestone 1. On v0.5.0: "Well if we can release 5.1 or something that can ignore things it can't read from 0.6 that would be better, but we can do it later." Filed as dialog-db/dialog-db#1072.

2026-12-17, later still. The maintainer: "Actually if we can do it as M1.1 and finish the what's left here that would be best". #1071 is milestone 1.1.
