# Actions as relations whose definitions own their effects

**Status: Deciding.** Phase: Directing. The design skill's vocabulary
has no state for "direction chosen, details to confirm": Designing
needs the approach decided, and the maintainer's agreement below is to
a direction he called "arguably a better choice", with lines of it
still to confirm. So the status stays Deciding.

## Direction (2026-12-14)

The coordinator's formulation, which the maintainer agreed to as a
whole: "Yeah I think effect as a macro seems visible now and arguably a
better choice" (he meant viable). A line he has not spoken to directly
is to confirm. In full, with his messages quoted, in
[read and write](updates/read-and-write.md#the-direction-2026-12-14).

- **A claim's layer says whether it is retained.** A claim in the
  channel is an *instant*: it holds one round, is not retained, and does
  not replicate (his: "if we say it stick for one turn it won't have to
  replicate"; "maybe target layer was enough"). That is what `command`
  expands to today (fact, `phase/expand.rs`, the module table, line 13).
- **`command` is removed** as a form: it is a claim in the channel.
- **`!` is no rule of the language.** It is a character a name may hold
  by habit; nothing enforces or interprets it, and the derived attribute
  stops trimming it (`phase/claim.rs`, `Claim::inferred`, line 864). A
  concept that reads an instant is just a concept.
- **`effect` is a prelude macro over `induce`**: one relation in its
  head as its trigger, further premises in its body, its writes
  `(assert FACT)` and `(retract FACT)` in the body, `_` for any value in
  a retraction (his (b): "Maybe effect can then go back to having
  (assert (…)) and (retract (…))"). Asserting an instant sends it;
  asserting a retained claim persists it.

  ```clj
  (claim (:todo/toggle {}) :in :channel)

  (effect (?todo :todo/toggle {}) :name :app.todo/flip-status
    (?todo :todo/status ?s)
    (?s boolean/not ?next)
    (assert (?todo :todo/status ?next)))
  ```

  Removal is `retract`; the word stays and `void` is withdrawn
  (coordinator's reading, to confirm; nothing in his words says
  otherwise).
- **Several effects on one relation all fire.** An effect is stored with
  its name and trigger as facts, so it is removed by a retraction found
  by a query (from his sketch of 2026-12-14); a name holds a set (Q8,
  "adds", coordinator's reading, to confirm).
- **Who reacts.** An instant is local by construction; a retained claim
  replicates, and an effect on it runs wherever the persisted fact
  arrives; an audience is said by a field or by the layer the effect is
  held in.
- **Channels.** A claim in `channel:` is the loopback; `:in
  channel:<name>` addresses an outside consumer.
- **Omitted subject:** derived from the relation's name and value.
- **Macros are data** (R33, `design/notation-requirements.md` on branch
  `origin/docs/notation-requirements`), so `effect` is a prelude macro
  like `concept`. What the engine must build is only an effect's name
  stored, retraction by pattern, and dormancy on a revoked trigger
  ([migration](updates/migration.md)).

The layered todo in this spelling: 44 forms (18 claims in the channel,
26 effects), 131 code lines, the same as the 2026-12-13 spelling
([approaches](updates/approaches.md#f-effect-as-a-macro-over-induce-a-claims-layer-says-whether-it-is-retained)).

**Answered since (2026-12-14, the maintainer):**

- An effect is found "by head signature and than narrow down by name
  metadata"; his sketch's `(_ :dialog.effect! ?effect)` was a gesture,
  not a form (Q23, closed).
- A keyword on a form is a relation asserted on the form's own entity;
  un-namespaced ones are built-ins, an application's are namespaced (R40
  in `design/notation-requirements.md` on branch
  `origin/docs/notation-requirements`). So an effect is
  `(effect HEAD :name :app.todo/flip-status premise… (assert …))`, its
  `:name` a built-in relation on its entity (Q24, closed).
- An effect has a head, "for now … because that is how we can revoke
  them" (Q25, decided for now).

**What remains open** ([questions](updates/questions.md)):

- Q26: what is stored so a query finds effects by head signature;
  today's `dialog.rule/on` lists every attribute an effect's premises
  read, not its head alone, so it is not enough (fact); the coordinator
  recommends `effect/on`, the head's relation;
- Q27: how a claim in the channel is written; he is unsure (`:in` in a
  head is a parameter of an entity, and a claim has none); the
  coordinator recommends `:in :channel` after the head, by R40, with a
  separate keyword for a claim's layer as the alternative; and its
  attribute and cardinality;
- Q9: dormancy, what revoking a trigger does to its effects;
- still open from before: Q1, Q2's subject check, Q4, Q19, Q20.

## How the topic got here

Everything below predates the direction and is kept as the record. Where
it speaks of `!` as an assertion or a write mode, of a claim's built-in
effect, or of a `!`-named not-retained claim, the direction supersedes
it (2026-12-14).

The problem, the survey, six
approaches, a matrix and a recommendation are written. The shape recommended below is the coordinator's suggestion,
examined as one column; it is the maintainer's to accept, change or
drop. Revised the same day after the maintainer's answer to the first
draft: "I'm not actually convinced that having no way to define command
without its effect is a good thing, the opposite is true actually. I
want to be able to decompose so you can define causes separately from
their effects." Decomposition is now a requirement, and the
recommendation changed with it (see the [journal](updates/journal.md)).
Extended later the same day with approach F
([read and write](updates/read-and-write.md)). F was first written as
"every relation has a read definition and a write definition"; the
maintainer did not propose that ("I'm not sure I recall proposing
this"; "I did not mean to imply that every concept has write either").
Corrected the same day: effects are defined on actions, and "every
claim has builtin effect because well that is what asserting claim
does" (maintainer statement, 2026-12-13). The same revision records his
queue case, an effect triggered by stored state; `!` as a fact that
lives one round (his idea, the coordinator's formulation, to confirm);
how firing works; who reacts; and an action with no known entity
([the correction](updates/read-and-write.md#correction-2026-12-13-what-the-maintainer-proposed)).
He then answered the core of `!` (2026-12-13): "So I guess ! just means
assert relation and when claim is asserted builtin effect persists it".
`(s :r! v)` asserts `:r` for one round; a claim persists it, a relation
with no storage persists nothing and only triggers its effects; "once"
does not apply to a concept. And on the declaration: "Probably claim
could absorb it instead and ! will signal it's not retained"; "I think
it needs a claim, it may not need a layer though in the claim
definition". There is no `command` form: a `claim` named with `!`
declares a relation that is asserted and never retained. Several
effects on one relation all fire, and an effect's trigger is one
relation, a concept naming a circumstance of several conditions (both
his). Open: confirming the spelling of a not-retained claim (Q18);
whether a `!` on a concept's relation is refused (Q22); how effects are
named and revoked (Q8); how a removal is spelled (Q12): `!` only
asserts.

Working material: [journal](updates/journal.md),
[claims](updates/claims.md), [glossary](updates/glossary.md),
[survey of today](updates/survey.md), [prior art](updates/prior-art.md),
[approaches, rewritten](updates/approaches.md),
[approach F, effects on actions](updates/read-and-write.md),
[decision matrix](updates/direction.md),
[writing through a concept](updates/writing-through.md) (part of F; a
later step otherwise),
[open questions](updates/questions.md), [migration](updates/migration.md).

## Description

The maintainer, 2026-12-13:

> what if we had something like mutations / changes / actions defined as
> relations and something like reverse rules that apply them or expand
> them to assertion / retraction sets? That may simplify rules also and
> the whole when do they need to go away … I was thinking maybe commands
> are kind of like that already or could be aligned … something like
>
> ```clj
> (update (?todo :todo/toggle!)
>    (?todo :todo/status ?status)
>    (?status boolean/not ?next)
>    (assert (?todo :todo/status ?next)))
> ```
>
> This isn't a perfect example and maybe asserts in the head is better.
> What I do like though is ability to revoke :todo/toggle! removing the
> rule.

Today an application declares each command with `command` and writes
what it does as separate `assert`, `retract` and `assert*` rules, each
premised on the command. The layered todo notebook
(`rust/dialog-notation/tests/fixtures/layered-todo.clj`) has 18 commands
and 30 such rules. Every one of the 30 is triggered by a command. None
reacts to state alone. The same holds for every other fixture in the
agreed spelling: 37 commands, 50 rules, 50 triggered by a command
([survey](updates/survey.md)).

## Problem

An action's cause and its effects cannot be defined, found and removed
apart. The cause, a `command`, lives only in the documents the check
reads. It is not stored or synced, so it cannot stand alone on a
replica, travel to a peer, or be retracted. Each effect is a rule
premised on the command, so effects are already separate. But an effect
is removed only by its content hash, `(retract rule:…)`, since its
`:name` is stored nowhere, and nothing a document can query lists the
effects of a cause. The check sees each rule alone, so what is wrong
across a cause and its effects is found at run time or not at all: a
send written with a subject is accepted and fires under the wrong
entity, and a chain of effects that sends commands forever is stopped
after 16 rounds at commit. Where several causes share an effect, it is
written once per cause: the drag's cleanup is 9 rules and 27 lines for
3 facts.

The requirement (maintainer, 2026-12-13): a cause can be declared with
no effect at all, sent, and declared in one document while its effects
live in others, by another author, in another layer, from a peer. Each
effect is installed and revoked on its own.

## Approaches

Six, each with the layered todo's command handling rewritten in it
([approaches](updates/approaches.md)), and each shown on the
decomposition use case (a cause in a base document, a status effect and
an audit effect in two more, a replica with the cause alone):

- **A. Status quo.** `command` declares, and `assert`/`retract`/`assert*`
  rules premised on the command write.
- **E. A decomposed.** `command` stays the cause and is stored as data.
  Effects stay `assert`/`retract` rules, with their `:name` stored and
  revocable. Retracting a cause makes its effects dormant, and
  reasserting it wakes them. Retraction by pattern removes the drag's
  duplicated cleanup.
- **B1. `update` as a prelude macro over `induce`** (the maintainer:
  "sounds like update could just be a macro also compiling to induce we
  already have"). One effect, trigger first, assert and retract mixed.
  The rules about syntax are written out.
- **B. `update`, subject-shaped.** As B1, with the subject the thing
  acted on, declared by `command`.
- **C. `update`, effects in the head.** As B, with the effects in a list
  after the action.
- **D. Effects as a derived relation.** Rules derive effect records
  that the system applies at the end of the tick, as Dedalus and Bloom
  defer their writes.
- **F, the direction (2026-12-14).** `effect` as a prelude macro over
  `induce`, writes `(assert …)` and `(retract …)` in the body, a cause a
  claim in the channel, `!` no rule; above, under Direction. It is B's
  `update` under the word `effect`, on E's storage work. What follows
  is F as written on 2026-12-13, superseded 2026-12-14 and kept as
  history.
- **F as of 2026-12-13: effects on actions, and a claim's built-in
  effect** (the maintainer, later the same day; scope corrected the
  same day). An
  `effect` is a rule whose head is what triggers it and whose body
  reads, and writes with `!`. A claim's built-in effect is storing: "every
  claim has builtin effect because well that is what asserting claim
  does". A user-defined effect does not replace or intercept that
  storing. What was a command is a relation declared by a `claim` named
  with `!`, which says it is not retained, and a send is an assertion of
  it: `(claim (entity :todo/toggle! {}))`, `(effect (?todo :todo/toggle!
  {}) (?todo :todo/status {:done ?d}) (?d boolean/not ?n) (?todo
  :todo/done! ?n))`. `!` on a mention asserts (the maintainer,
  2026-12-13: "! just means assert relation and when claim is asserted
  builtin effect persists it"): `(s :r! v)` asserts its relation for one
  round; a retained claim's built-in effect persists it, and a
  not-retained one persists nothing and only triggers its effects. So
  "! assertion is command so it isn't retained hence does not replicate
  and therefor other peers can't react" (his words). An effect's
  trigger is one relation, stored state included (the queue); several
  effects on one relation all fire. Concepts get no write side: that
  was the agent's generalisation. The claim spelling is the
  coordinator's reading of his answer, to confirm (Q18).

## Approach

**2026-12-14:** the direction above, F as the macro over E's storage
work, agreed to by the maintainer as a whole, its details to confirm.
The order of work is the [migration](updates/migration.md): remove
`command` in favour of a claim in the channel; stop trimming `!`; add
the `effect` macro; store an effect's name; retraction by pattern;
dormancy. What follows is the approach as written before the direction,
kept as history.

Not decided (as of 2026-12-13). The [matrix](updates/direction.md) finds that every
approach decomposes effects already, because each compiles an effect to
its own rule. What decomposition lacks is a cause that is data, and a
name an effect is revoked by. Both are storage work that no effect form
provides. Once the cause is separate, `update` adds one thing over
today's rules: several effects, assert and retract mixed, in one firing,
with the trigger first. The layered todo never needs that. The measured
duplication goes with retraction by pattern, with no `update`. D still
costs the engine and the check.

**Recommendation (agent's opinion, open):** E.

1. `command` is the declared cause, valid alone, stored and synced.
2. Effects stay rules, each with a stored `:name`, revoked one at a time
   (Q7), and found from their cause by a query over the trigger index.
3. Retracting a cause makes its effects dormant, and reasserting it
   brings them back (Q9). This follows the maintainer's position on
   concepts, 2026-12-02. The alternative is that retracting a cause
   deletes its effects.
4. The check refuses an effect over an undeclared cause (naming
   `command`), a send or premise that does not match the cause's
   subject (F1(b)), and a cycle among causes. (Revised 2026-12-13: the
   cycle refusal is withdrawn. The maintainer: "We already have limit on
   induction to oscillating cases or runaway loops"; Q4 and Q14.)
5. Retraction by pattern, `(retract (s :a _))`, for the cleanup.

`update` is not needed for any of it. The order of work is in the
[migration](updates/migration.md), the decisions it waits on in
[questions](updates/questions.md), and the intentions in
[use cases](updates/use-cases.md).

**F against E (agent's opinion, open).** F is not better than E, and not
an alternative to it: it is E's storage work plus a different surface.
Every property decomposition asks for (a cause that stands alone, an
effect revoked by name, the effects found from their cause, dormancy,
the check's refusals) is E's, and F reuses it whole. What F adds is the
surface, and it is a better surface than B's `update`, which it
replaces:

- one notation for a write: a send, a handler, an effect's head and the
  writes in its body are all `(s :r! v)`, and a read is the same mention
  without `!`;
- a meaning for a write to a concept, by the mechanism a send already
  uses, where B kept that a separate later step (withdrawn 2026-12-13:
  the maintainer did not propose a write side for concepts);
- standing reactions as effects on claims, so the premised top-level
  `assert` could be retired (Q1) without losing them. As corrected: an
  effect may be triggered by any relation, stored state included, so
  another machine can write what this one reacts to (the queue).

It costs a resolve change (`!` as a write mode), a rename of 27 command
declarations, and the answers to Q10 to Q16. (Revised 2026-12-13:
with Q18's core answered, resolve reads `!` as an assertion of the
relation; whether the 27 `!`-named declarations are renamed depends on
whether a declaration carries `!`, Q18's open part; Q10, Q14 and Q16
are closed; see [questions](updates/questions.md). Revised again: Q18
is answered, `claim` absorbs `command` with `!` on the name for "not
retained", so the 27 keep their names and the 10 others gain `!`.) For the layered todo it is
B's size (131 lines; E's is 123). So:

1. **Build E first.** Its steps 1 to 5 are common to both, and the
   smallest first step for both is retraction by pattern
   ([migration](updates/migration.md), step 1), which needs no decision.
   The next common step is storing an effect's name (step 2).
2. **Decide F's surface on Q10 first** (`!` part of the name, or a mode
   on a mention; recommended: a mode; revised 2026-12-13: Q10 is
   closed into Q18, whose core is answered, `!` asserts; its open part,
   the payload declaration's form and whether it carries `!`, is the
   first decision now, then Q22; revised again: Q18 is answered, so
   confirming its claim spelling comes first, then Q22 and Q8), then Q11 (the word; recommended:
   `effect`) and Q12 (retraction; recommended: the maintainer's wrapper
   shape, `(s :r! (WORD v))`, `(WORD _)` for whatever is there, with the
   word open: `retract`, or `void` with the rename it implies,
   [read and write](updates/read-and-write.md#what-choosing-void-would-rename)). If F is taken, its surface is migration step 8, in place
   of the optional `update`.

Writing through a concept is not part of F as the maintainer proposed
it (corrected 2026-12-13). It stays the agent's extension, a later step
if ever ([writing through](updates/writing-through.md)).
