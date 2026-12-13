# Actions as relations whose definitions own their effects

**Status: Deciding.** Phase: Directing. The problem, the survey, four
approaches, a matrix and a recommendation are written. Nothing here is
decided. The shape recommended below is the coordinator's suggestion,
examined as one column among four; it is the maintainer's to accept,
change or drop.

Working material: [journal](updates/journal.md),
[claims](updates/claims.md), [glossary](updates/glossary.md),
[survey of today](updates/survey.md), [prior art](updates/prior-art.md),
[approaches, rewritten](updates/approaches.md),
[decision matrix](updates/direction.md),
[writing through a concept](updates/writing-through.md) (a later step),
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

What one action of an application does cannot be read, checked or
removed as one thing. Its effects are spread over rules that share
nothing but a premise. The drop of a layer is four rules in two places,
and the page's restart three rules in two sections. Nothing ties a rule
to the action it serves. So a rule is removed only by its content hash,
`(retract rule:…)`. The check sees each rule alone, so what is wrong
with the action as a whole is found at run time or not at all: a send
written with a subject is accepted and fires under the wrong entity, and
a chain of rules that sends commands forever is stopped after 16 rounds
at commit. One word, `assert`, means two things at the top level of a
document: a fact written once, and a rule installed for good. A reader
of the notebook cannot tell from a form which one it is without counting
its premises.

## Approaches

Four approaches, and the macro that starts B. Each has the layered
todo's command handling rewritten in it
([approaches](updates/approaches.md)):

- **A. Status quo.** `command` declares, and `assert`/`retract`/`assert*`
  rules premised on the command write.
- **B1. `update` as a prelude macro over `induce`** (leading; the
  maintainer, 2026-12-13: "sounds like update could just be a macro also
  compiling to induce we already have"). B's form, with today's command
  shape and `command` kept. The rules about syntax are written out in
  [approaches](updates/approaches.md), with what the macro alone gives
  and what it does not.
- **B. `update`, effects in the body.** The head is a fact pattern on
  the action, its subject the thing acted on. Premises read the state
  before the update. Trailing `(assert …)`/`(retract …)` forms apply
  together. Several `update` forms of one action are its cases, and the
  action's name holds them.
- **C. `update`, effects in the head.** As B, with the effects in a list
  after the action pattern and the premises last, as `assert*` takes its
  heads.
- **D. Effects as a derived relation.** Rules stay deductive. A rule
  derives effect records, `(?e :dialog/assert* {:the … :is … :in …})`,
  and the system applies them at the end of the tick, as Dedalus and
  Bloom defer their writes.

## Approach

Not decided. The [matrix](updates/direction.md) finds that B and C are
one approach in two spellings. Each beats A where the problem is: one
place per action, removal by name, refusals at the check. D gives up
check-time typing and layer placement, and needs a new apply step in the
engine.

The macro alone (B1) gives one place per action, cases, a case's effects
as one `induce` firing, and a rule named by its action. It does not give
revocation by name, since `:name` is stored nowhere today. Nor does it
give the subject-shaped send, inferred payload types, the retirement of
the premised top-level `assert`, or check-time refusals of a mismatched
send or a cycle. Consuming the action after it applies needs nothing
new, if the engine already shows a command to the first round of its
commit only (H1 in the [claims](updates/claims.md)).

**Recommendation (agent's opinion, open):** B, the coordinator's shape,
built from B1 up. The first step is the prelude macro to `induce`, which
keeps today's `command` claims. After it come, in order, the stored name
and revocation, the check-time contract (subject, payload types, acyclic
sends), subject-shaped actions, and retiring the premised top-level
`assert` as a standing rule ([migration](updates/migration.md)). The
decisions it waits on are in [questions](updates/questions.md). The
intentions it serves are in [use cases](updates/use-cases.md).

Writing through a concept, an `update` whose head is an ordinary
relation, is a separate and later step
([writing through](updates/writing-through.md)).
