# Actions as relations whose definitions own their effects

**Status: Deciding.** Phase: Directing. The problem, the survey, six
approaches, a matrix and a recommendation are written. Nothing here is
decided. The shape recommended below is the coordinator's suggestion,
examined as one column; it is the maintainer's to accept, change or
drop. Revised the same day after the maintainer's answer to the first
draft: "I'm not actually convinced that having no way to define command
without its effect is a good thing, the opposite is true actually. I
want to be able to decompose so you can define causes separately from
their effects." Decomposition is now a requirement, and the
recommendation changed with it (see the [journal](updates/journal.md)).
Extended later the same day with approach F, the maintainer's idea that
every relation has a read definition and a write definition
([read and write](updates/read-and-write.md)).

Working material: [journal](updates/journal.md),
[claims](updates/claims.md), [glossary](updates/glossary.md),
[survey of today](updates/survey.md), [prior art](updates/prior-art.md),
[approaches, rewritten](updates/approaches.md),
[approach F, read and write](updates/read-and-write.md),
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
- **F. Every relation has a read definition and a write definition**
  (the maintainer, later the same day). A `concept` says how a relation
  is read; an `effect` says how a write to it is interpreted, its head
  the write, its body reads and writes, a write marked by `!`; a claim
  is read from storage and stored when written, without declaring
  either. A command is a relation with effects and no storage, a send a
  write to it, and a write to a concept means what its effects say:
  `(effect (?todo :todo/toggle! {}) (?todo :todo/status {:done ?d})
  (?d boolean/not ?n) (?todo :todo/status! {:done ?n}))`.

## Approach

Not decided. The [matrix](updates/direction.md) finds that every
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
   subject (F1(b)), and a cycle among causes.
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
  uses, where B kept that a separate later step;
- standing reactions as effects on claims, so the premised top-level
  `assert` could be retired (Q1) without losing them.

It costs a resolve change (`!` as a write mode), a rename of 27 command
declarations, and the answers to Q10 to Q16. For the layered todo it is
B's size (131 lines; E's is 123). So:

1. **Build E first.** Its steps 1 to 5 are common to both, and the
   smallest first step for both is retraction by pattern
   ([migration](updates/migration.md), step 1), which needs no decision.
   The next common step is storing an effect's name (step 2).
2. **Decide F's surface on Q10 first** (`!` part of the name, or a mode
   on a mention; recommended: a mode), then Q11 (the word; recommended:
   `effect`) and Q12 (retraction; decided by the maintainer if the surface is
   adopted: the wrapper `(s :r! (void v))`, `(void _)` for whatever is
   there, and "voiding" in place of "retracting" across the notation,
   [read and write](updates/read-and-write.md#voiding-replaces-retracting)). If F is taken, its surface is migration step 8, in place
   of the optional `update`.

Writing through a concept is part of F, and a later step otherwise
([writing through](updates/writing-through.md)).
