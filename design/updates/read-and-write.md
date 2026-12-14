# F. `effect` as a macro over `induce`, and a claim's layer says whether it is retained

Retitled 2026-12-14. [The direction](#the-direction-2026-12-14) comes
first and supersedes everything after it where the two differ. The
sections after it are kept as history: the earlier F (a read and a write
definition for every relation), its correction (effects on actions,
storing as a claim's "built-in effect"), and `!` read as a write mode,
then as a one-round assertion, then as a mark of a not-retained claim.
Each is marked where the direction replaces it.

## The direction, 2026-12-14

Each statement is marked: the maintainer (quoted), the coordinator's
formulation or reading (to confirm where he has not spoken to it
directly), the agent's reading, or a fact with its source.

### What the maintainer said, in order (2026-12-14)

(a) On retraction, verbatim: "I think what we really need is a way to
express what to retract clearly something like this"

```clj
(effect (?todo :todo/toggle! {}) :name :app.todo/flip-status
  (?todo :todo/status ?s) (?s boolean/not ?next)
  (?todo :todo/status! ?next))

(_ :dialog.effect! ?effect)
(?effect
    effect/match '(?todo :todo/toggle! {})
    dialog.meta/name :audit/log-toggle)
```

and "if no one asserts that relation effect will have nothing to do and
will have no overhead".

(b) On whether an effect needs one relation as trigger, and on `!`:
"Aah good point perhaps no ? Although we kind of said that giving a
state a name isn't actually a bad idea, although that would imply that
concept should be able to have relation with ! In the body no ? And if
so how do we distinguish between instant and assertion ? Maybe effect
can then go back to having (assert (…)) and (retract (…))".

(c) "Well if we say it stick for one turn it won't have to replicate".

(d) "Does ! suffix even needed at this point ? I'm no longer sure, maybe
target layer was enough ? Specifically I find concept deriving !
suffixed kind of odd, on the other hand it's not that different from
asserting into channel I suppose".

(e) After the coordinator laid out the reduction below: "Yeah I think
effect as a macro seems visible now and arguably a better choice" (he
meant viable). This is his agreement to the reduction as a whole. A
line he has not spoken to directly stays to confirm.

### The reduction

The coordinator's formulation, agreed to as a whole in (e).

**A claim's layer says whether it is retained.** A claim placed in the
channel is an *instant*: it holds one round, is not retained, and does
not replicate. This is what `command` already expands to: `(claim
(:todo/create {…}) {:the attribute :cardinality :many :in :channel})`
(fact, `rust/dialog-notation/src/phase/expand.rs`, the module table,
the `command` row, line 13). His (c) and (d) bear on it directly: one
round means no replication, and "maybe target layer was enough".

**`command` is removed as a form**: it is a claim in the channel. How
that claim is written today, and what has to change, is
[Q27](questions.md#q27-how-a-claim-in-the-channel-is-written) (facts:
a written claim must say its attribute after its head, and one that
says `:cardinality :many` with no star is refused,
`phase/claim.rs`, `declared` and `Claim::unstarred_many`).

**`!` is not a rule of the language.** It stays a legal character in a
name, which authors may use by habit; nothing enforces or interprets
it. Consequence: the stored attribute derived from a name stops trimming
a trailing `!` (fact on today: `phase/claim.rs`, `Claim::inferred`,
line 864, `name.trim_end_matches(['*', '!'])`). A concept that reads an
instant is just a concept, and holds while its premises do; it needs no
marking, which answers his "concept deriving ! suffixed kind of odd" in
(d). This supersedes:

- "a claim absorbs it and `!` signals not retained" (2026-12-13): the
  claim still absorbs `command`, and the layer, not `!`, says it is not
  retained;
- "`!` asserts the relation" (2026-12-13, Q18's core);
- the built-in-effect wording: persisting is what `assert` on a retained
  claim does, as it is today;
- the refusal of declaring both `:r` and `:r!` (Q18's list of where the
  two `!` had to be told apart): with no rule, they are two names;
- Q22, whether a `!` on a concept's relation is refused: there is
  nothing to refuse.

**`effect` is a macro over `induce`.** A named rule with one relation in
its head as its trigger, further premises in its body, and its writes
spelled `(assert FACT)` and `(retract FACT)` in the body, a retraction
taking `_` for any value. Asserting an instant sends it; asserting a
retained claim persists it. His (b) proposed the write spelling: "Maybe
effect can then go back to having (assert (…)) and (retract (…))".
Example:

```clj
(claim (:todo/toggle {}) :in :channel)

(effect (?todo :todo/toggle {}) :name :app.todo/flip-status
  (?todo :todo/status ?s)
  (?s boolean/not ?next)
  (assert (?todo :todo/status ?next)))
```

This closes Q12 (coordinator's reading, to confirm): removal is
`retract`, the word stays, and the `void` proposal is withdrawn by it.
Agent's check of his words: nothing in (a) to (e) says otherwise. (b)
names `(retract (…))` as the form, and no message since 2026-12-13
returns to `void`.

**Several effects on one relation all fire** (his statement of
2026-12-13). An effect is stored with its name and its trigger as facts,
so retraction is by query, from (a). Needs, not built: a rule's name
stored, and a retraction that selects its targets by premises.

The coordinator's reading of (a), to confirm:

- an effect is an entity with facts about it (what it reacts to, its
  name), so removing one is an ordinary retraction found by a query: by
  name, by trigger, or both;
- a name is an attribute of each effect, so a name holds a set; this
  settles Q8 as "adds", consistent with his words of 2026-12-02 ("If
  name got assigned to another concept that does not mean previously
  held rule is gone");
- the coordinator recommends storing the trigger as the relation's name
  (`effect/on`) rather than a quoted pattern, because two patterns that
  differ only in a variable's name would not compare equal, and the
  dispatch index already keys on the attribute (fact: `dialog.rule/on`,
  `induce.rs` module doc, lines 9 to 13).

Put to him: whether `(_ :dialog.effect! ?effect)` in (a) is the
assertion that installs an effect, or a premise that reads the
installed ones ([Q23](questions.md#q23-is-_-dialogeffect-effect-an-installation-or-a-read)).
Answered the same day: "Well it was a gesture at however we store those,
I could not recall exactly how we store rules by my point was we would
want to find it by head signature and than narrow down by name
metadata". So the sketch's lower forms, `:dialog.effect!`,
`effect/match` and `dialog.meta/name`, were not a proposed spelling;
the requirement is to find an effect by its head signature, then narrow
by its name. Today's `dialog.rule/on` lists every attribute an effect's
premises read, its head's among them, so it does not single out the
head (fact, `rust/dialog-query/src/rule/statement.rs`, `on_attr` and
`on_entities`); what is stored for it is Q26.

**Keywords on a form (R40).** The maintainer, 2026-12-14: "idea is that
:foo and other keywords on forms meant to be relations asserted on the
form itself so effect entity will get :name relation and non
name-spaced relations are meant to be reserved for builtin's only. It
might be a good idea to do the same for macros, which works out for
things like view/html as not being part of the core." Requirement R40 in
`design/notation-requirements.md` on branch
`origin/docs/notation-requirements`. So `:name` after an effect's head
is a built-in relation asserted on the effect's entity, and an
application's metadata on a form is namespaced. Which attribute stores
`:name` internally is an implementation matter (Q24, closed).

**An effect has a head.** The maintainer, 2026-12-14: "I think for now
lets say it does because that is how we can revoke them." (Q25, decided
for now.)

His "no overhead" in (a) matches the engine as it is (fact): dispatch is
trigger-indexed, and rules that do not watch a touched attribute "are
never loaded, planned, or evaluated" (`induce.rs` module doc, lines 1
and 9 to 13). So an effect whose relation is never asserted is never
loaded.

**Who reacts.** An instant is local by construction: an effect on it
runs only where it was asserted. A retained claim replicates, and an
effect on it runs wherever the persisted fact arrives. Audience is said
by a field or by the layer the effect is held in (his words of
2026-12-13, "either in a field or by placing it in the layer where
recipient reacts"; Q20).

**Channels.** A claim in `channel:` is the loopback; `:in
channel:<name>` addresses an outside consumer (Q19; resolve accepts a
constant `channel:<name>` layer, fact, `phase/resolve.rs`, `placed`,
lines 590 to 606).

**An omitted subject** is derived from the relation's name and its value
(his words of 2026-12-13, Q2).

**Macros are data.** Rules about syntax are stored and synced like other
rules (requirement R33, `design/notation-requirements.md` on branch
`origin/docs/notation-requirements`, quoting him of 2026-12-14: "They
should have being so please update spec and requirements because I'm
tired of saying this"). So `effect` is a prelude macro like `concept`,
and what the engine must build is only:

- an effect's name stored;
- retraction by pattern, a retraction that selects its targets by
  premises;
- dormancy on a revoked trigger.

### Open after the direction

Closed since: Q23 (a gesture; find by head signature, then by name),
Q24 (R40: `:name` a built-in relation on the effect's entity), Q25 (a
head, for now). Still open:

- [Q26](questions.md#q26-how-an-effects-trigger-is-stored): what is
  stored so a query finds effects by head signature; the coordinator
  recommends the head's relation as `effect/on`.
- [Q27](questions.md#q27-how-a-claim-in-the-channel-is-written): how a
  claim in the channel is written; he is unsure; the coordinator
  recommends `:in :channel` after the head, by R40; its attribute and
  cardinality.
- [Q9](questions.md#q9-revoking-the-cause): dormancy, what revoking a
  trigger does to the effects on it.

The layered todo in this spelling is in
[approaches](approaches.md#f-effect-as-a-macro-over-induce-a-claims-layer-says-whether-it-is-retained):
44 forms (18 claims in the channel, 26 effects), 131 code lines.

## History: F before the direction

*Everything from here to the end of the file predates the direction of
2026-12-14 and is superseded by it where they differ: `!` as a write
mode or as an assertion, the claim's built-in effect, and the `!`-named
not-retained claim.*

This file was titled "Every relation has a read definition and a write
definition". That was the agent's generalisation, not the maintainer's
proposal. [The correction](#correction-2026-12-13-what-the-maintainer-proposed)
says what he proposed, and it supersedes the model below wherever the
two differ.

The maintainer, 2026-12-13, after the first five approaches:

> Ok I'm now thinking what if concept defined how you infer relation
> from claims and update (or maybe we call it something else) defined
> how you interpret relation. Claims simply would get those
> interpretations and inferences without declaring them. This way you
> could define something like
>
> ```clj
> (assert (?todo :todo/toggle {})
>    (?todo :todo/status ?status)
>    (?status boolean/not ?next)
>    (?todo :todo/status! ?next))
> ```
>
> I'm implying that ! suffix mutates whereas one without it queries. I
> think retract can be expressed as relation without value part or some
> concrete sentinel to make it even more explicit.

And two additions the same day: "Maybe relation name itself needs !
suffix not sure" (worked in [(j)](#j-the--suffix-part-of-the-name-or-a-mode-on-a-mention)),
and, on a write to a relation inside its own write definition, "Or like
in dedalus it happens in next tick" (worked in [(c)](#c-a-write-to-r-inside-rs-own-effect-and-the-dedalus-reading)).

This file states the model, rewrites the layered todo in it, and works
through the semantics it leaves open. The rewrite also sits in
[approaches](approaches.md#f-as-written-on-2026-12-13-superseded-2026-12-14),
beside the others, and F is a column of the [matrix](direction.md).
Everything here is the agent's reading of the idea, examined as a
column. Recommendations are marked as recommendations. Nothing is
decided.

Spelling used in the examples: the defining form is written `effect`
(the word is [(i)](#i-the-word-for-the-defining-form), open), `!` is a
mode on a mention, meaning "this is a write" (reading 2 of
[(j)](#j-the--suffix-part-of-the-name-or-a-mode-on-a-mention)), and a
retraction is a `!` write whose value is wrapped, `(?t :todo/tag*!
(retract "x"))`, with `(retract _)` for whatever is there
([(h)](#h-retraction); the wrapper's word is open, `retract` or `void`,
and the examples write `retract`, the language today). The
maintainer wrote `assert` and no `!` on the head; the examples follow
the recommendations, and each section says what the other spellings
would read like.

## Correction, 2026-12-13: what the maintainer proposed

Added after his messages of 2026-12-13. Each claim is marked: the
maintainer's statement (quoted), the coordinator's formulation or
recommendation, the agent's reading, or a fact with its source. Nothing
here is decided.

### Scope: effects on actions, and storing as a claim's built-in effect

**Maintainer statement (2026-12-13).** This file said "every relation
has a read definition and a write definition". He did not propose that:
"I'm not sure I recall proposing this"; "I did not mean to imply that
every concept has write either". What he proposed: effects are defined
on actions, and "every claim has builtin effect because well that is
what asserting claim does".

What that withdraws from this file (agent's reading):

- **Write definitions on concepts.** A concept is not given a write side
  in F. "Writing through a concept", the table's last row and (f)'s
  rows for it, is the agent's extension, outside F
  ([writing through](writing-through.md), revised again).
- **An effect as a trigger on a stored relation that intercepts its
  storing** (the `INSTEAD OF` reading). A claim's storing is its
  built-in effect, and a user-defined effect does not replace or
  intercept it. (d) already said that storing stays; it now holds as
  the maintainer's model, not as a consequence of the engine alone.
- **"A claim gets both defaults"** as a case of a general two-sided
  relation. A claim has one built-in effect, storing. Effects are
  defined on actions, and on any relation an effect is triggered by
  (below).

### Effects triggered by stored state: the queue

**The coordinator's earlier recommendation, to refuse effects triggered
by stored state, is withdrawn.** It was made to the maintainer in
conversation and is not written elsewhere in this note. The reason is
his queue case (maintainer statement, 2026-12-13): "in dedalus … you can
define queues that come to existence when certain conditions emerge";
"it seems desirable to have an ability to allow other machine to write
a something that my machine reacts to".

The queue is a concept, and draining it is an effect triggered by that
relation (the coordinator's shape):

```clj
(concept (?job :job/pending {})
  (?job :job/requested ?kind)
  (unless (?job :job/done _)))

(effect (?job :job/pending {})
  (?job :job/done! true))
```

On the head holding one condition (maintainer statement): "promoting
just one to a head seems kind of odd … maybe point you're making is you
should have a concept to define that circumstance and then it can fit
an effect framing. Which does sound principled even if sometimes
inconvenient." Whether a concept is required as an effect's trigger, or
an effect may list several conditions, was open (Q21). Decided later
the same day by the maintainer: "I'm ok requiring that you have to
define concept to describe a circumstance". One relation in the head as
the trigger, further conditions as premises in the body, and a
circumstance of several conditions named as a concept.

How the queue runs on the engine as it is (fact, as read in
`rust/dialog-repository/src/repository/branch/transaction/induce.rs`; no
test of this shape was run): a peer's `:job/requested` enters this
replica by a pull. The next local commit's first round reads it as "the
watermark lag" (`induce.rs`, the comment on the round 1 stimulus,
lines 202 to 206). `:job/pending` changed derivedly from a touched
attribute, so the effect is evaluated in full (module comment, the
paragraph on seeded and full evaluation). It writes `:job/done`. The
next round touches `:job/done`, the effect is evaluated again,
`:job/pending` no longer holds for that job, and nothing is written. So
the queue drains at this replica's next commit after the pull, not at
the pull itself.

### `!` as a one-round relation

*Superseded 2026-12-14 by [the direction](#the-direction-2026-12-14):
the one round is the channel's, said by a claim's layer, and `!` is no
rule of the language.*

**The maintainer's idea (2026-12-13):** "perhaps we could define
`:job/pending!` relations as single time stamp ones that way you could
derive them which would be like firing a command and react to them via
effect. This could potentially remove need for builtin channel?
definitely remove need for commands I think. Or maybe `:job/done!` is
just a sugar for relation on the :channel?"

**The coordinator's formulation, put to him as Q18 (its core answered
below):**

- `(s :r! v)` is a fact that lives one round. It is never stored and
  never synced.
- A claim `:r` has the built-in effect "when `:r!` is seen, store
  `:r`". So `!` has one meaning. The note had two: a write mode on a
  mention ((j), reading 2) and part of an action's name ((j), reading
  1).
- A command is a `!` relation with no stored counterpart.
- An effect is a rule triggered by any relation: a `!` relation (an
  event), a claim, or a concept.
- The channel stays the mechanism. A `!` fact is a row of `channel:` for
  one round, as a command is today (`rust/dialog-repository/src/stack.rs`,
  module comment: a command "is the stimulus of the next tick, read as a
  row of `channel:` by a rule premised on it, and gone after that
  tick").

**A caveat to record (coordinator).** A derived relation holds as long
as its premises hold. A concept deriving `:job/pending!` from conditions
would hold in every round those conditions hold, so it is not a
one-round event. A one-round event from conditions is an effect that
sends it, `(effect (?job :job/pending {}) (?job :job/pending! {}))`. It
is evaluated again whenever what it reads is touched, and it repeats
until a write makes the condition false.

**The maintainer's answer to the core (statement, 2026-12-13):** "You
are right there is no difference for the concept because it derives
whenever conditions are true so once is not a thing there. So I guess !
just means assert relation and when claim is asserted builtin effect
persists it". So:

- `(s :r! v)` asserts the relation `:r`; the assertion holds for one
  round.
- When `:r` is a claim, its built-in effect persists the fact.
- When `:r` has no storage, nothing is persisted, and the assertion
  only triggers the effects defined on it.
- A derived relation holds while its conditions do, so "once" does not
  apply to a concept.
- `!` only asserts. How a removal is spelled, and its word (`retract` or
  `void`), is unchanged and open ((h), Q12).

What follows, as the coordinator reads it (to confirm, Q18's remaining
part): `command` as a separate kind goes away, since a command is a
relation asserted with `!` that has no claim. A declaration of its
payload's types is still needed so that a send is typed at the check,
and the name of that declaring form is open. Also open: whether a
declaration names the relation with or without `!`, and so whether the
10 commands of the agreed fixtures named without `!` gain one. New with
it, a coordinator recommendation to confirm: a `!` on a relation with
neither a claim nor an effect is refused at the check, an assertion
nothing reacts to (Q22).

**The maintainer's answer to the remaining part (statement,
2026-12-13):** "Probably claim could absorb it instead and ! will signal
it's not retained"; "Without a claim shape / type will be ambiguous for
the effect so I think it needs a claim, it may not need a layer though
in the claim definition." So there is no separate `command` form. A
relation asserted with `!` is declared by a `claim`, so the effect knows
its shape and type. A `!` on the declared name signals that the relation
is not retained, and such a claim may not need a layer, or a stored
attribute, in its definition. This replaces the coordinator's reading in
the paragraph above, and Q22 narrows to a `!` on a concept's relation
(recommended: refused at the check, since a concept has no claim to
assert).

The coordinator's reading of the spelling, to confirm:

```clj
(claim (:todo/toggle! {:at float}))            ; asserted, never retained
(claim (:todo/status text) :app.todo/status)   ; retained

(?t :todo/status! "done")   ; asserts the retained claim; its built-in effect persists it
(?t :todo/toggle! {:at 1})  ; asserts the not-retained one; nothing persists it
```

`!` then appears on a declaration's name (not retained) and on a
mention (assert); for a not-retained relation the two coincide. What
depends on telling them apart is listed in [questions](questions.md),
Q18: resolve's lookup (one relation is not declared both `:r` and
`:r!`), the refusal of a mention without `!` of a not-retained relation
(Q15), an effect's trigger (`:r!` against `:r`, retained claims only),
and the attribute a not-retained claim derives from its name. Nothing
else in the note needs them told apart.

What follows from the formulation (agent's reading, written before the
answers and revised by them):

- Q10 has no two sides left. Under the maintainer's answer, a
  not-retained relation is declared with `!` in its name and asserted
  with it, and a retained claim is declared without `!` and asserted
  with it. So the 27 declarations named with `!` keep their names and
  become claims, and the 10 commands named without `!` gain one in their
  declaration, sends and handlers. (Two earlier versions of this bullet
  said first that the 27 keep their names, then that they lose them;
  the answer settles it.)
- The built-in effect need not cost a round. Compiled as today's durable
  head, a `!` fact of a claim is stored at the end of its round and read
  from the next (`induce.rs`, step 3), as an `induce` head is now.
- `command` goes; `claim` declares the payload's types (the
  maintainer, above). He had said earlier: "definitely remove need for
  commands I think".
- Whether named channels, `channel:<name>`, have uses that still need
  the explicit spelling: today they are the boundary with the host and
  other consumers outside the dispatch, and no fixture uses one (Q19,
  with the facts found). The maintainer, later the same day: "We have
  those mostly so that you could have separate channels on the rust end
  to react to, but potentially those could be reframed as same channel
  but filters you can react to", noting that asserting onto `:channel`
  is "implicitly loopback". The coordinator recommends, to confirm:
  `(s :r! v)` alone is the loopback, and a send for a particular outside
  consumer names it with the trailing layer a fact already takes,
  `(s :r! v :in channel:view)`; one channel with host-side filters is a
  later option outside this topic. Resolve accepts a constant
  `channel:<name>` layer on a fact today (`phase/resolve.rs`, `placed`,
  lines 590 to 606); no notation test pins it (Q19).
- An effect triggered by `:r!` reacts to a write where it is made. An
  effect triggered by `:r` reacts to the relation holding, whoever wrote
  it. That answers Q16 by how the trigger is spelled (below, "Who
  reacts").

### How firing works

The wording "edge-triggered", in [approaches](approaches.md) (D) and
[prior art](prior-art.md), was loose. What the engine does (fact,
`induce.rs`, module comment, steps 1 to 4 and the paragraph after them):

1. A rule is evaluated in a round only if an attribute it watches was
   touched in that round. The round's stimulus yields the touched
   attributes, which probe the `dialog.rule/on` trigger index; "Rules
   that don't watch a touched attribute are never loaded, planned, or
   evaluated".
2. It is then evaluated against everything that holds in the round's
   view, "branch ⊕ durable changes ⊕ this round's transients", either
   *seeded* (the round's rows bound into the premises that read them)
   or *in full* (a premise on an attribute that changed derivedly, or
   that reads a touched attribute directly).
3. A durable head passes a novelty check: "an instruction that leaves
   the view unchanged contributes nothing".
4. The loop ends when a round produces no novelty and no transients, or
   errors after `MAX_ROUNDS` (16) rounds. Transients "are visible to
   rule bodies for exactly one round" (`induce.rs`, the doc comment of
   `induce`).

So a rule fires while it holds, in each round in which something it
watches was touched; a write that changes nothing stops it. The
maintainer (2026-12-13): "our model is also while holds, but we simply
use channels so it holds for single run and in other cases we retract
so it again does not hold more than once"; and, on termination, "We
already have limit on induction to oscillating cases or runaway loops".
That answers the cycle question: the existing bound is the answer (Q14,
closed), and (c)'s recommendation T1 is withdrawn. Per `MAX_ROUNDS`'s
doc comment, the rules still deriving are set aside and the rounds run
again without them, and a rule the commit installs itself fails that
commit, where its writer can act. Step 4 with "exactly one round" also
bears on H1 (a rule premised on a command is not re-fired in a later
round): as read, the command's row is not in a later round's view.
H1 stays a hypothesis until a test pins it.

### Several effects on one relation, and their names

*Revised 2026-12-14: the union stands. Naming follows the maintainer's
sketch (a) in [the direction](#the-direction-2026-12-14): an effect's
name and trigger are stored facts, and a name holds a set (Q8, "adds").*

**Maintainer statement (2026-12-13):** "could we have multiple effects
on the same relation act like union effectively? It does make sense,
but it also breaks my goal of retract effect (rule) by name. It does
seem like allowing only one would really be problematic especially in
our setting where others could define effects also and then one of
them would cause other to get cancelled". So several effects on one
relation are allowed and all fire, a union; allowing only one is
rejected. This is (k)'s third point, now his.

**Coordinator recommendation, to confirm:** the name belongs to the
effect, not to the relation it reacts to, as a trailing attribute after
the head:

```clj
(effect (?todo :todo/toggle! {})
  :name :app.todo/flip-status
  (?todo :todo/status ?s)
  (?s boolean/not ?next)
  (?todo :todo/status! ?next))
```

Retracting an effect's name removes that one effect; retracting the
trigger's declaration leaves every effect on it dormant (Q9); names are
namespaced like relation names; a later effect of the same full name
replaces the earlier; an unnamed effect is named by its content. All of
it agrees with E's stored `:name` except replacement, which conflicts
with Q8's earlier recommendation ("add") and with Q7's "two documents
that give one name to two effects revoke together"; the reconciliation
is in [questions](questions.md), Q7 and Q8.

*Revised later on 2026-12-13:* the coordinator withdrew replacement.
The single recommendation on record, to confirm, not yet confirmed by
the maintainer (Q8, open): a name holds a set of effects; the same name
given to another effect adds it to the set; retracting the name removes
every effect under it; retracting one effect's own text removes that
one. That agrees with E's many-valued stored `:name` and with Q7, so
the conflict above is gone.

(The example writes `:todo/status!`; under the correction a concept has
no write side, so in F as corrected the effect would assert
`:todo/done` instead. The naming is what it illustrates.)

### Who reacts

*Restated 2026-12-14 in [the direction](#the-direction-2026-12-14): an
instant, a claim in the channel, is local by construction; a retained
claim replicates. Read `:r!` below as an instant and `:r` as a retained
claim.*

**The rule, in the maintainer's words (2026-12-13):** "I meant !
assertion is command so it isn't retained hence does not replicate and
therefor other peers can't react".

It follows (fact, from that rule and from what syncs: only persisted
facts replicate, `stack.rs` module comment on `Stack::sync`): an effect
triggered by `:r!` runs only where the assertion was made. When `:r` is
a retained claim, the persisted fact replicates, and an effect triggered
by `:r` runs wherever it arrives (at that replica's next commit, as the
queue shows).

His earlier words on the same point: "in most cases if you do
`:todo/toggle!` it would happen locally because it lives for a tick, but
if you do `:todo/toggle` then it's up to you to capture audience either
in a field or by placing it in the layer where recipient reacts". For
the retained case, then, the audience is named by a field,
`(?job :job/for ?machine)` read in the effect, or by a layer. Holding
the effect in a session layer (below) is one option for that case only,
not the rule.

Prior art, cited by name only and not checked here (from general
knowledge, unverified): the location specifiers of Bloom and Dedalus, in
which a fact names the node it lives at, and a rule whose head is at
another node is a send to it.

An option for the retained case: whether a rule can be held where only
this machine reacts (fact, from the spec and the code): yes, today. Rules, deductive and inductive, run
from the session layers `session:` and `session:<name>` and from the
memory layers, and from nowhere else (`design/notation-integration.md`
§2, L0, "Where rules run from", the maintainer's call of 2026-12-13;
`stack.rs` module comment; tests
`stack/rule_layers_tests.rs` `it_runs_an_inductive_rule_from_session_and_memory_layers_alone`
and `layer_names_tests.rs` `it_fires_an_inductive_rule_written_into_a_session_layer`).
A session layer is the stack's own, in memory (`stack.rs` module
comment), and `Stack::sync` pulls and pushes the primary and the trees
it points at, not session layers (same comment). So an effect held in a
session layer fires on this stack alone, and lasts as long as the
session store does. Not established here: whether an effect held there
fires on what a pull brings into the primary. NI says that a peer's rule
a pull brings into a durable layer "is not run over what the pull
brought, which the primary's lag catch-up covers for the primary
alone", and says nothing of a rule held in a session layer. That is
Q20.

### An action with no known entity

**Maintainer statement (2026-12-13):** "we need a way to express
:todo/create! where entity … isn't known … say that you could omit
entity"; and "I like idea of omitted entity implying derive from
relation name + value as shortcut."

```clj
(:todo/create! {:title "hello world"})

(effect (?todo :todo/create! {:title ?title})
  (?todo :todo/title! ?title))
```

The subject is derived from the relation's name and the value. Fact:
this is how a send with no subject is read today. The prelude's `:send`
rule derives the invocation's entity, `({:relation ?relation :payload
{... ?fields}} entity/from ?invocation)`
(`rust/dialog-notation/src/phase/prelude.clj`, the `:send` rules). What
the shortcut adds is that an effect may take that entity as the thing
created.

The consequence to state: two identical sends are one entity. A payload
that should make a new thing each time needs something distinct in it.
The layered todo's `:todo/add!` carries `:at`
(`(command (:todo/add! {:title text :at float}) :app.todo/add)`,
`layered-todo.clj` line 48) and derives the todo from `{:title ?title
:at ?at}`.

## The model

*Predates the correction above.* Where it gives a concept a write side,
or calls `!` a mode on a mention, the correction supersedes it.

A relation has two sides.

1. **How it is read.** A `concept` infers it from other relations: its
   definitions, as today. A claimed relation with no concept is read
   from its stored facts. That is the default a claim gets without
   declaring it.
2. **How a write to it is interpreted.** An `effect` whose head is the
   fact being written, and whose body reads state (premises without `!`)
   and writes (premises whose relation carries `!`; a retraction wraps
   its value, `(retract ?v)`). A claimed relation is stored when
   written, always: the engine persists every fact asserted to it after
   its round, whatever effects it has. That is the other default
   a claim gets without declaring it.

```clj
(effect (?todo :todo/toggle! {})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (?todo :todo/status! {:done ?next}))
```

Read: "a write of `:todo/toggle` about `?todo` means: read its status,
negate it, write the status." From the two sides, the kinds of relation
today's notation has fall out as cases:

| relation | read side | write side |
|---|---|---|
| a claim | its stored facts (default) | stored, always, after its round; effects react in addition ([(d)](#d-a-claim-with-effects-storing-stays)) |
| a concept | its definitions | none until an effect defines it; a write with none is refused at check |
| a command (an action) | none: nothing is stored ([(j)](#what-reading-an-action-relation-answers)) | its effects; the write itself lives one tick in `channel:`, as today |
| a concept with an effect | its definitions | its effects: "writing through a concept" |

So:

- **A command is a relation with a write side and no storage.** It is
  still declared by `command`, which says its name, its subject or none
  (Q2), its payload's types and its attribute, and that its writes are
  kept one tick in `channel:`. That is what `command` expands to today
  (`phase/prelude.clj`, the `:command` rules: a claim `{:cardinality
  :many :in :channel}`).
- **A send is a write to it.** `(?todo :todo/toggle! {})` in a page's
  handler, a host's post or an effect's body is the same notation as the
  effect's head, because both are a write of that relation.
- **Writing through a concept is the same mechanism**, not a later step
  ([writing through](writing-through.md), revised): an effect whose head
  is a concept's relation. *Withdrawn from F by the correction above:
  the maintainer did not propose a write side for concepts.*
- **A claim gets both defaults without declaring them**: read from
  storage, stored when written. An effect on a claim reacts in addition
  to storing and cannot replace it ([(d)](#d-a-claim-with-effects-storing-stays)).

### How it runs

An effect is an inductive rule, compiled as today's are: an `induce`
whose `:when` holds the head as a premise and the body's reads, whose
`:assert` holds the body's `!` writes (the `!` dropped) and whose
`:retract` holds those whose value is wrapped in `(retract …)`. For a command this is
exactly what runs today: the head reads the command's row of `channel:`
in the round it arrives, and the writes fold into the commit or, when
they are writes to another command, route to the next round
(`repository/branch/transaction/induce.rs`, module comment, steps 1 to
3). For a write to a concept, the write has to become a row the effect
can read: a row of `channel:` under an attribute the concept's name
derives, never stored, as the prelude already derives attributes from a
relation's name for `(max ?rank)` fields (`prelude.clj`, the
`:max-field` rule's comment). That routing is a change in resolve, since
only resolve knows a relation is derived ([writing through](writing-through.md)).

### Decomposition holds

- The relation is declared once, by `claim` or `command`, in one
  document. It is valid with no effect, and a write of a command with no
  effect is accepted and writes nothing.
- Effects are separate forms, several, from different documents, authors,
  layers and peers. Each compiles to its own rule. Several effects of one
  relation are independent: every one whose head and body match applies
  ([(k)](#k-what-a-head-matches)).
- Each is revocable on its own by a stored `:name`. The spelling of a
  revocation by name is open, as it is for every stored rule
  ([questions](questions.md), Q7).

### What F takes from E

F is compatible with E's storage work and reuses all of it:

| E's part | in F |
|---|---|
| the cause stored as data, valid alone, synced | the declaration of a relation (`claim` or `command`) stored and synced; for a command, exactly E's |
| each effect's `:name` stored, revocable alone (Q7) | the same, on an `effect` |
| effects found from their cause over `dialog.rule/on` | the same: an effect's trigger is its head's relation |
| a retracted cause's effects dormant, woken when reasserted (Q9) | the same, for any relation whose declaration is retracted |
| refusals at the check: undeclared cause, subject mismatch (F1(b)), cycle among causes | the same, the cycle graph taken over every relation with effects ([(b)](#b-chaining-a--write-to-a-relation-that-has-effects)) |
| retraction by pattern, `(retract (s :a _))` | the same, spelled `(s :a! (retract _))` in an effect's body ([(h)](#h-retraction)) |

What F adds is a surface and one capability. The surface: a form whose
head is the trigger and whose body marks its writes with `!`. The
capability: a write to a concept means something, by the same
mechanism. And it gives standing reactions a place: an effect on a
claim is one ([(d)](#d-a-claim-with-effects-storing-stays)).

## The layered todo in F

In [approaches](approaches.md#f-as-written-on-2026-12-13-superseded-2026-12-14),
whole, as B1 is, so its counts can be checked. 44 forms (18 `command`, 26
`effect`) and 131 code lines, against A's 48 and 142, E's 44 and 123, and
B's 45 and 132. The drag's cleanup is 5 effects and 14 lines.

## The semantics to pin down

### (a) A body mixes reads and writes

Example, a swap, which needs every read to see the state before any
write:

```clj
(effect (?list :list/swap! {:a ?a :b ?b})
  (?a :todo/position ?p)
  (?b :todo/position ?q)
  (?a :todo/position! ?q)
  (?b :todo/position! ?p))
```

- Every read sees the state the trigger arrived in: the round's view,
  `branch ⊕ durable changes ⊕ this round's transients`, the same for
  every effect of one write (`induce.rs`, step 2: "Sibling rules in a
  round read identical state").
- The writes are collected and applied together: one-valued writes as
  `Replace`, starred as `Assert` (`induce.rs`, step 3), all in the commit
  that carries the trigger.
- Premise order means nothing. The body stays a set, as `:when` is. A
  read of a relation the same body writes reads the value before:
  `(?a :todo/position ?p)` above is never the `?q` written beside it.
- Two writes of one one-valued cell in one round, by one effect or two,
  are settled by the commit's own election, the same on every replica
  (`design/notation-integration.md` §3, the formula row). An assert and
  a retract of one fact in one round: what the commit does is not known
  here (H11). **Recommendation:** refuse at the check an effect that
  asserts and retracts the same terms; pin the run-time case with a
  test before building. (Revised 2026-12-13, fact as read: the engine
  says what it does. `induce.rs` lines 565 to 576: "a claim one rule
  retracts and another asserts in it is retracted and asserted at once,
  and holds afterwards", and a `retract!` head's retraction of a claim
  the view holds while another asserts it is withdrawn, "so the claim
  keeps the row it had". H11 is answered as read, not by a test.)

**Recommendation:** as above. It is today's `induce`, unchanged.

### (b) Chaining: a `!` write to a relation that has effects

Example: toggle writes the status, and the status has an effect of its
own.

```clj
(effect (?todo :todo/toggle! {})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (?todo :todo/status! {:done ?next}))
(effect (?todo :todo/status! {:done ?done})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (?todo :todo/done! ?done :in ?layer))
```

- A `!` write to a relation with effects is a write that is interpreted
  where it lands, in the next round of the same commit: the status's
  effect reads the state after the toggle's round. This is how a send
  from a rule head runs today (`induce.rs`, step 3: a head landing in
  `channel:` "routes to the next round's stimulus and is never
  committed").
- So within one effect, reads see the state before its writes (a); along
  a chain, each link reads the state after the link before it. That is
  the order of rounds, and unlike a Datomic transaction function, whose
  nested calls all see the state before the transaction
  ([prior art](prior-art.md)). Expanding the chain inline at the check
  is impossible here anyway: the status's effects may come from another
  document or a peer.
- **Termination.** The graph has an edge R → S when an effect of R
  writes S and S has effects. A write to a relation with no effect (a
  plain claim) is a leaf. Today a cycle is stopped after `MAX_ROUNDS`,
  16 (`induce.rs` line 130), at run time: the commit fails for a rule it
  installs, a rule installed earlier is set aside
  (`repository/error.rs`, `InductionDivergence`). One rule covers this
  and (c); it is given there.

### (c) A write to R inside R's own effect, and the Dedalus reading

Example: `(effect (?t :todo/title! ?x) … (?t :todo/title! ?y))`.

**Storing is already a persistence rule.** The maintainer, 2026-12-13:
"all asserted facts get persisted afterwards and not visible to rules in
same round." That is how the engine runs a commit today. A round's
rules read one frozen view, `branch ⊕ durable changes ⊕ this round's
transients` (`induce.rs`, step 2); what a round's heads write is checked
for novelty and folded into the commit, so it is read from the next
round on, never in the round that wrote it (step 3); and the loop ends
when a round adds nothing (step 4). The rounds are ticks: a command "is
the stimulus of the next tick, read as a row of `channel:` by a rule
premised on it, and gone after that tick" (`stack.rs`, lines 58 to 68),
and each tick that wrote a layer mints an instant in it, so a counter
stepped twice in one dispatch is three ticks (`stack.rs`,
`it_mints_one_instant_per_tick_that_wrote_a_layer`). So Dedalus's
`p@next :- p` is what the engine does with every fact asserted to a
claimed relation: it is persisted at the end of its round, whatever
effects the relation has.

So a fact asserted to a claimed relation is stored, always, and an effect
on that relation is a reaction to it in addition to storing ((d)). It
cannot take storing's place. A write to R inside R's own effect then has
one meaning only: assert it again, persisted after this round, where R's
effects fire on it in the next round. That is the same rule as a write
to another relation (b): every `!` write lands after its round and is
interpreted in the next. The earlier draft's readings "the base store"
(a `super`) and "a base-store spelling" are dropped: there is no store
to reach past. A self-write is purely a question of termination.

Three examples:

- **A self-write that converges.** A title normalised (`text/trim` is a
  formula assumed for the example):

  ```clj
  (effect (?t :todo/title! ?x)
    (?x text/trim ?y)
    (?t :todo/title! ?y))
  ```

  Round 1 persists `" milk "` and the effect writes `"milk"`. Round 2
  persists `"milk"` and the effect writes `"milk"` again, which leaves
  the view unchanged and contributes nothing (`induce.rs`, step 3, the
  novelty check). The loop ends. It converges because `trim` is
  idempotent, which the check cannot know. Note what it does not do: the
  untrimmed title was stored for a round, and a reader of the layer's
  instants sees it.
- **A self-write that does not converge.**

  ```clj
  (effect (?c :counter/count! ?n)
    ({:of ?n :with 1} math/sum ?m)
    (?c :counter/count! ?m))
  ```

  Every round writes a new value. It is stopped after 16 rounds and
  fails the commit, after the check accepted it.
- **Progress through time that is meant.** The stack test's counter,
  stepping through a successor table, `(?s :succ/from ?n) (?s :succ/to
  ?m)` in the body: it stops when the table ends. It is the same shape as
  the runaway: a table with `4 → 2` in it runs away. Whether it
  terminates is in the data.

Termination, the options:

| option | the converging title | the runaway counter | the successor table | atomicity | what is accepted runs |
|---|---|---|---|---|---|
| T1. Refuse a cycle at the check, self-writes included | refused: written as a relation without storage whose effect stores the trimmed value (below) | refused | refused: each step a send of its own, by the host or a timer, one commit each | kept | 🟢 holds |
| T2. Accept, bound by rounds (today, 16) | runs | fails the commit after acceptance; a peer's rule is set aside | runs while the table ends | kept | 🔴 broken for the runaway |
| T3. A tick per commit | runs, in two commits | never fails, never stops: a commit after a commit | runs, a commit a step | lost: the untrimmed title is committed and synced before the trimmed one | 🟡 nothing fails, but a runaway writes forever |
| T4. Accept a cycle the author marks as stepping, bounded by rounds | runs, if marked | fails after acceptance, if marked | runs, if marked | kept | 🟡 broken for what the author marked |

**What the model cannot express on a claimed relation.** Interpreting a
write instead of storing it: normalising the value before it is stored,
or rejecting it. A write to a claim is stored; an effect can only react
afterwards, by writing again or retracting in a later round, and the
first value was stored meanwhile. Where those go:

- **Rejecting** belongs to the claim's type, refused at the check where
  the writer can act ("What is accepted runs"); a peer's value the type
  refuses is set aside on read ("Data never breaks a working system").
- **Transforming** belongs on a relation without storage, whose effect
  stores the result: a command,

  ```clj
  (effect (?t :todo/rename! {:title ?x})
    (?x text/trim ?y)
    (?t :todo/title! ?y))
  ```

  or a concept with a write definition, read from the stored claim and
  written through to it:

  ```clj
  (concept (?t :todo/name {:text ?x}) (?t :todo/title ?x))
  (effect (?t :todo/name! {:text ?x})
    (?x text/trim ?y)
    (?t :todo/title! ?y))
  ```

  Writers write `:todo/name`; the stored `:todo/title` only ever holds
  values one effect trimmed, as long as nothing writes it directly.

*Superseded 2026-12-13.* The maintainer answered termination: "We
already have limit on induction to oscillating cases or runaway loops".
The existing bound, T2, is the answer, and the recommendation below is
withdrawn ([the correction](#how-firing-works); Q14, closed).

**Recommendation (agent's opinion, withdrawn): T1.** Every `!` write is persisted
(for a claim) after its round and interpreted in the next, the effect's
own relation included, so (b) and (c) are one rule. A cycle in the graph
of relations with effects, a self-write included, is refused at the
check, naming the relations on it; the check reads the effects stored on
the branch as well as the document's, since a cycle can close across
documents. Progress through time is written across commits, each step a
send. `MAX_ROUNDS` stays as the guard for a peer's effects that close a
cycle this replica did not check: set aside and reported, as today.
Normalising and rejecting go where the list above puts them. T4 is the
extension to take if a real notebook needs a bounded loop inside one
commit; it breaks "what is accepted runs" for what is marked, which is
the maintainer's call. An effect on a claim fires in the round where the
new value is visible, so it reads the value after the write; an audit
of "from → to" is written on a relation without storage, whose effect
reads the stored value before it writes through.

### (d) A claim with effects: storing stays

*2026-12-14: still holds, with the wording of the direction: persisting
is what `assert` on a retained claim does, not a "built-in effect".*

Example: one document claims `:todo/title`; another attaches an audit
effect to writes of it.

```clj
(effect (?t :todo/title! ?x)
  :name :audit/title
  ({:todo ?t :title ?x} entity/from ?entry)
  (cfg:audit :audit/entry*! ?entry))
```

This is not a choice between adding and replacing. The earlier draft
put it as one; the engine settles it ((c)): a fact asserted to a claimed
relation is persisted after its round, whatever effects exist. The
title is stored, and the audit fires in addition. So:

- Attaching an effect never changes what a write of a claimed relation
  stores. A document by another author, or a peer's, cannot stop a claim
  from being stored by attaching one, which "Data never breaks a working
  system" would forbid anyway.
- An effect on a claim is a standing reaction: `(assert (?n :note/echo
  ?t) (?n :note/title ?t))` from `tests/layers.rs` is `(effect (?n
  :note/title! ?t) (?n :note/echo! ?t))`. A standing reaction over a join
  fires on a change of any premise; as effects it is one per premise that
  can change, or it stays an `induce`.
- What a claim cannot have is a write interpreted instead of stored; that
  goes on a relation without storage ((c), "What the model cannot
  express").

### (e) Read your write

The read side and the write side of one relation need not agree. Lenses
(Foster and others, 2007; [prior art](prior-art.md)) name the laws a
well-behaved pair keeps:

- **GetPut:** writing back what was read changes nothing.
- **PutGet:** reading after a write gives what was written.

In the layered todo, the status's effect writes `:todo/done` into the
editing layer. If a higher shown layer says false, writing `{:done
true}` reads back false: PutGet fails. Writing back the shown status
adds a fact to the editing layer though the status read is unchanged:
GetPut holds for the read and not for the store. Both are right for this
notebook.

**Recommendation:** check neither; both depend on data. The check warns
where an effect of a concept writes no relation the concept reads, since
PutGet cannot hold at all there. The guide states the laws, and an
effect that breaks them says so in its `:description`.

### (f) Layers

- A `!` write names its layer as a head does: `(?todo :todo/title!
  ?title :in ?layer)`. Every write resolves to one exact eligible layer
  per firing (`notation-integration.md` §2, L5); a claim's own layer
  needs no `:in`.
- An interpreted write's own fact lives one tick in `channel:`, for a
  command as today, and for a write to a concept under the attribute its
  name derives. It is never committed. What is committed is what its
  effects write, each in its own layer.
- A write to a relation with no storage has no layer of its own. An
  `:in` on it is an input to its effects only where the effect's head
  names one: `(effect (?todo :todo/status! {:done ?d} :in ?layer) …)`
  binds `?layer` to the layer written. Elsewhere, an `:in` on such a
  write is refused at the check.
- A deduced fact is in no layer (`notation-integration.md`, "Which layer
  a deduced fact is in"), so a concept's write side is where a layer is
  chosen, from data, as the status's effect chooses the editing layer.

### (g) Starred relations

A `!` write of a starred relation adds a value, as an `induce` head does
(`Assert` for many, `induce.rs` step 3): `(?t :todo/tag*! "x")` adds
`"x"` and removes nothing. A one-valued write replaces (`Replace`). A
keyed entry, `(?l :list/item! {?k ?t})`, adds the entry; a positional
one, `(?c :chat/message*! {?at ?m})`, adds the member at that position.
Removing one value of a starred relation is a retraction (h).

### (h) Retraction

*Superseded 2026-12-14: an effect writes `(retract FACT)` in its body,
`_` for any value (the maintainer's (b), "go back to having (assert (…))
and (retract (…))"); the wrapper inside a `!` mention and `void` are
withdrawn (Q12 closed on the coordinator's reading, to confirm).*

Eight spellings, against one-valued, starred, keyed and record relations
and against "retract whatever value is there":

| spelling | one-valued, a known value | one-valued, whatever is there | starred, one value | starred, every value | keyed entry | record value |
|---|---|---|---|---|---|---|
| no value, `(?todo :todo/status!)` | no form | `(?todo :todo/status!)` | no form | `(?t :todo/tag*!)` | `(?l :list/item!)`, every entry | as one-valued |
| a sentinel value, `(?todo :todo/status! :dialog/none)` | no form | the sentinel | no form | the sentinel, or ambiguous | no form for one entry | no form |
| a wildcard after `!`, `(?todo :todo/status! _)` | no form | as meant | no form | as meant | no form | no form |
| nested `(retract …)` | `(retract (?todo :todo/status ?s))` | `(retract (?todo :todo/status _))` | `(retract (?t :todo/tag* "x"))` | `(retract (?t :todo/tag* _))` | `(retract (?l :list/item {?k ?t}))`, `{_ ?t}` for every key | `(retract (?c :doc/card {:title ?x}))` |
| a wrapper in the value, `(not …)` (the maintainer) | `(?todo :todo/status! (not ?s))` | `(?todo :todo/status! (not _))` | `(?t :todo/tag*! (not "x"))` | `(?t :todo/tag*! (not _))` | `(?l :list/item! (not {?k ?t}))`, `(not {_ ?t})` for every key | `(?c :doc/card! (not {:title ?x}))` |
| the same wrapper, `(retract …)` | `(?todo :todo/status! (retract ?s))` | `(?todo :todo/status! (retract _))` | `(?t :todo/tag*! (retract "x"))` | `(?t :todo/tag*! (retract _))` | `(?l :list/item! (retract {?k ?t}))`, `(retract {_ ?t})` for every key | `(?c :doc/card! (retract {:title ?x}))` |
| the same wrapper, `(void …)` (the maintainer's proposal) | `(?todo :todo/status! (void ?s))` | `(?todo :todo/status! (void _))` | `(?t :todo/tag*! (void "x"))` | `(?t :todo/tag*! (void _))` | `(?l :list/item! (void {?k ?t}))`, `(void {_ ?t})` for every key | `(?c :doc/card! (void {:title ?x}))` |
| a separate suffix, `~` here (the maintainer, rejected) | `(?todo :todo/status~ ?s)` | `(?todo :todo/status~ _)` | `(?t :todo/tag*~ "x")` | `(?t :todo/tag*~ _)` | `(?l :list/item~ {?k ?t})`, `{_ ?t}` for every key | `(?c :doc/card~ {:title ?x})` |

- **No value.** It covers only "whatever is there". It cannot retract
  one value of a starred relation, which the layered todo does
  (`:todo/item*` on remove). And `(?todo :todo/toggle!)` with no payload
  reads exactly as a send of an action with no payload does in B, so the
  same spelling would mean "send" for a command and "retract" for a
  claim.
- **A sentinel.** A reserved value in the value's place, typed as no
  claim's value is, so the check needs an exception in every type. A
  peer can write the sentinel as data, so the read side has to set it
  aside. It is a value that means something other than itself, the
  objection NI's A1 ("No sentinel") made to its own, different sentinel,
  a ranked variant steering an election (`notation-integration.md` §3,
  A1 and A2).
- **A wildcard after `!`.** `(?todo :todo/status! _)` reads as "write
  anything": it says the opposite of what it means.
- **Nested `(retract …)`.** It covers every case, with `_` for whatever
  is there, the retraction by pattern of E, and reads as today's
  top-level `retract`. Its cost: a write is `!` and a retraction a form,
  two notations for a write, and the fact inside drops its `!`.
- **A wrapper term in the value** (the maintainer's candidate). Every
  write is one notation, `(s :r! v)`, with no nested form. The wrapper
  carries the value, so one value of a starred relation, a keyed entry
  and a record are all said; `_` inside it covers whatever is there. It
  is a term wrapper, as `(max ?x)` and `(option ?x)` are, read by the
  notation where the value stands, not a value stored or compared, so
  NI's "No sentinel" objection does not apply: no type gains a member and
  no peer can write it as data. An effect's head takes the same shape,
  `(effect (?t :todo/status! (… _)) …)`, for the interpretation of a
  retraction. A record's field cannot be wrapped alone, `{:done (… ?d)}`,
  since a record is one value: that is refused at the check.

  **The word.** `not` invites the wrong reading exactly where it
  matters. On a boolean relation, `(?todo :todo/done! (not ?done))` reads
  as "set done to the negation of `?done`", which is the toggle, and the
  notation has a formula for negation, `boolean/not`, that an author
  reaches for there. On other types it reads as "not this value", which
  is closer, but a boolean is where a misreading writes the opposite of
  what was meant. Other words for the same shape, two of them the
  candidates:
  - `(retract ?s)`, `(retract _)` (a candidate): the top-level form's
    word, so it reads as a retraction and cannot be read as a value, and
    one word stays one concept with nothing renamed. The same word in two
    positions (a form at top level, a term in a value) is told apart by
    where it stands, as `max` is.
  - `(void ?s)`, `(void _)` (a candidate, the maintainer's proposal). It
    names an act on what was claimed, cannot be read as a value or a
    negation, and is a word the notation does not use yet. (HTML's "void
    element", which `dialog-html` names `policy::void`, is a tag's
    property, never written in the notation, so the two do not meet.)
    Chosen, it brings the vocabulary with it: "voiding" for what is
    called "retracting", the top-level form included, at the cost in
    [What choosing `void` would rename](#what-choosing-void-would-rename);
    and "voiding a claim" collides with the `claim` declaration (Q17).
  - `(no ?s)`: short; reads as an English negation, nearly as `not`.
    Rejected.
  - `(none ?s)`: reads as a value, "none", which is the sentinel reading.
    Rejected.
  - `(drop ?s)`: clear, and a new word the notation does not use.
    Rejected: a second word for an act the notation already names.

- **A separate suffix** (the maintainer's other candidate): a second
  mark beside `!`, so a write that retracts is `(?todo :todo/status~ ?s)`
  (`~` stands for whichever character would be chosen). Considered and
  rejected:
  - One punctuation character is all that tells asserting from retracting,
    `:todo/status! ?s` against `:todo/status~ ?s`: a misread or a typo
    writes the opposite, and both are accepted, since both are writes of
    a declared relation.
  - It is a third suffix to combine with `*`: `:todo/tag*!`,
    `:todo/tag*~`, and the order rules for each.
  - "Whatever is there" still needs `_`: `(?todo :todo/status~ _)`,
    so the wrapper's one advantage that a suffix would remove, a nested
    term, comes back in the value anyway.
  - An effect interpreting a retraction has its own head mark,
    `(effect (?t :todo/status~ _) …)`, where the wrapper keeps the head
    of every effect a `!` write.

**Recommendation: the wrapper shape, `(?todo :todo/status! (WORD ?s))`**,
`(WORD _)` for whatever is there, `(?t :todo/tag*! (WORD "x"))` for one
value of a starred relation. Every write is then one notation, the head
of an effect interpreting a retraction is the same notation, and the
word cannot be read as a value. **The word is open**, the maintainer's
to choose: `retract`, the existing word, with nothing renamed; or
`void`, his proposal, with the language changing from retracting to
voiding. He proposed `void` on 2026-12-13, then said he is not yet
convinced of changing the language. Not `not`, `no`, `none`, `drop` or
a separate suffix, for the reasons above. If the `!` surface is not
adopted, the top-level `retract` stays.

A retraction of a relation with effects is interpreted only by an effect
whose head is a retraction, `(effect (?t :todo/status! (retract _)) …)`.
A retraction of a concept with no such effect is refused at the check,
as a write of a concept with no effect is. A retraction of a command is
refused: nothing is stored.

### (i) The word for the defining form

*Settled 2026-12-14: `effect`, the word the maintainer wrote in (a) and
(e).*

Today `(assert FACT premise…)` means "write FACT when the premises
hold": the effect is the head and the trigger a premise. F's `(assert
CAUSE body…)` means the opposite direction with the same word: the head
is the trigger and the writes are in the body. Next to `concept`:

```clj
(concept (?todo :todo/status {:done ?done}) …)   ; how it is read

(assert    (?todo :todo/status! {:done ?done}) …)  ; 1
(update    (?todo :todo/status! {:done ?done}) …)  ; 2
(effect    (?todo :todo/status! {:done ?done}) …)  ; 3
(on        (?todo :todo/status! {:done ?done}) …)  ; 4
(interpret (?todo :todo/status! {:done ?done}) …)  ; 5
```

1. **`assert`, redefined** once the premised top-level `assert` is
   retired (the survey found every such rule is triggered by a command).
   For as long as both meanings are read, the same text means two
   opposite things: `(assert (:demo/ping {:n ?n}) (?x :demo/go ?n))`
   (`tests/commands.rs`) is today a send whenever `go` holds, and in F
   an effect of `ping` that reads `go` and writes nothing. A document
   from before the change would be accepted under the new meaning and
   do something else. It also reads as "assert this", which is what a
   send is, not what a definition is.
2. **`update`.** The maintainer's first word, Elm's for this function,
   B's word. Next to `concept`, a verb beside a noun. "Update toggle"
   reads oddly for a command.
3. **`effect`.** A noun, as `concept` is: the concept of a relation and
   the effect of writing it. It is already this note's word for one rule
   that reacts to one cause ([glossary](glossary.md)).
4. **`on`.** Reads as an event handler, which fits a command, and reads
   well for a concept too ("on a write of the status"). Short, and the
   word most likely to be wanted for something else.
5. **`interpret`.** Exact, and long; it names the mechanism, not the
   thing.

**Recommendation:** `effect`, with `update` as the second choice. Not
`assert`.

### (j) The `!` suffix: part of the name, or a mode on a mention

*Superseded 2026-12-14: neither. `!` is a legal character in a name and
nothing interprets it; the derived attribute stops trimming it.*

Today `!` is a naming convention. The layered todo and `table-views.clj`
name their 27 commands with it, `(command (:todo/add! {…})
:app.todo/add)`; the other 10 commands of the agreed fixtures have none,
`(command (:grocery/toggle {:item entity}) …)`. Sends are written with
the name as declared, `(:todo/add! {…})`, `(:grocery/toggle {…})`.
No fixture declares both `:x` and `:x!` (checked by script over
`tests/fixtures/*.clj`).

The grammar today:

- The reader takes `:` and everything after it to the next delimiter as
  one label (`rust/dialog-notation/src/form.rs`, `atom`, lines 521 to
  535). `!` and `*` are characters of the label; `:todo/tag*!` and
  `:todo/tag!*` both read, as one label each.
- Meaning comes later, from the claims. A trailing `*` is many
  (`phase/claim.rs` line 783). A use of a name no claim declares but that
  differs from a declared one by a trailing `!` or `*` is refused as
  `Error::Misnamed`, naming the declared one; the near names tried are
  `bare`, `bare!`, `bare*` and `bare!*` (`phase/claim.rs`, `undeclared`,
  lines 1050 to 1056). So today a starred command would be `!*`. An
  inferred claim's attribute drops both (`phase/claim.rs` line 864).
- The stored attribute never carries either. A command's attribute is
  written apart, `:app.todo/add`, and a stored name's part allows only
  lowercase letters, digits and `-` (`syntax.rs`, `unspelled`, line 544).

**Reading 1: `!` is part of the name.** `:todo/toggle!` is an action
relation, distinct from any `:todo/toggle`.

```clj
(command (entity :todo/toggle! {}) :app.todo/toggle)
(effect (?todo :todo/toggle! {})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (assert (?todo :todo/status {:done ?next})))   ; a write needs a form
(view … :onchange (?todo :todo/toggle! {}) …)
```

- Then `!` marks no write. In a body, `(?todo :todo/status ?next)` is a
  query, and so is `(?todo :todo/toggle! {})`: a read of the action's
  row. A write needs another mark: `(assert …)` around it, which is B.
- Writing through a concept pairs two names: the read name
  `:todo/status` and a write name, `:todo/status!` or `:todo/set-status!`,
  related by a convention or by a declaration that says so. The model's
  "one relation, two sides" becomes two relations and a link.
- Porting: nothing for the 27 `!`-named commands. The other 10 keep
  their names or gain a `!` by convention only.
- The maintainer's own example, `(?todo :todo/status! ?next)`, is a write
  to `:todo/status`, which only reading 2 gives.

**Reading 2: `!` is a mode on a mention: "this is a write".** The
relation is `:todo/toggle`.

```clj
(command (entity :todo/toggle {}) :app.todo/toggle)
(effect (?todo :todo/toggle! {})                 ; the head describes a write
  (?todo :todo/status {:done ?done})             ; a read
  (?done boolean/not ?next)
  (?todo :todo/status! {:done ?next}))           ; a write
(view … :onchange (?todo :todo/toggle! {}) …)    ; a send is a write
```

- One name per relation, with a read side and a write side. The head,
  the send and the body's write are the same notation.
- Writing through a concept needs no second name: `:todo/status` read,
  `:todo/status!` written.
- A pure action is a relation nothing reads. What a read of it answers
  is below.
- The star belongs to the name and `!` to the mention, so `!` comes
  last: `(?t :todo/tag*! "x")` is a write of `:todo/tag*`. Resolve strips
  one trailing `!` and finds the name as declared, star included.
  `:todo/tag!*` is refused, `Misnamed`, naming `:todo/tag*!`. The near
  names `undeclared` tries change from `bare!*` to `bare*!`.
- In markup, a handler is a write, so it carries `!`: `:onclick
  (?layer :todo/raise-layer! {})`. The host's event map keeps its
  `:assert` key, `{:assert (?onto :todo/drop-layer! {}) :prevent-default
  true}`; with `!` it is redundant and harmless. A handler without `!`
  is refused at the check, naming the write.
- Porting: the 27 declarations lose their `!`, `(command (:todo/add!
  {…}) …)` → `(command (:todo/add {…}) …)`, and every send, handler and
  effect head keeps its text, `(:todo/add! {…})`, since it is a write.
  The 10 commands without `!` keep their declarations, and their sends
  and handlers gain one: `(:grocery/toggle {…})` → `(:grocery/toggle!
  {…})`. A premise reading a command, `(_ :todo/add! {…})` in an
  `assert`, becomes the head of an effect, where it keeps its text. In
  the transition, resolve can accept a declaration written with `!` as
  the name without it, so documents port one at a time.
- The stored attribute does not change in either reading: it is
  `app.todo/add` today, written apart from the short name, and stays so.

#### What reading an action relation answers

Under reading 2, `(_ :todo/add {…})` without `!` is a read of a relation
nothing stores.

- *Refused at the check*: "`:todo/add` is a command, which holds nothing
  to read; an effect of it is written `(effect (:todo/add! {…}) …)`".
  Nothing accepted answers empty forever.
- *The row of this tick*, as a premise reads a command today. Then a
  premise on a command stays a second way to write an effect.

**Recommendation:** refused, once effects exist; in the transition, a
premise on a command keeps today's meaning, so the 50 rules run while
they are ported.

*Predates the correction.* The maintainer answered Q18's core: "`!`
just means assert relation", so `!` has one meaning, an assertion of
the relation. Read literally, that is reading 2 above, the relation
named without `!`; whether a declaration carries `!` is Q18's open
part ([the correction](#-as-a-one-round-relation)).

**Recommendation on (j):** reading 2, `!` as a mode on a mention, with
`*!` when both apply. The coordinator leaned this way; it holds up on
the examples. It keeps one name per relation, makes the head, the send
and the body's write one notation, gives writing through a concept with
no second name, and costs a mechanical rename of 27 declarations and a
`!` on the sends of 10 commands. Reading 1 is B with a naming convention.

### (k) What a head matches

- **A record pattern matches any record with those fields**, as a read
  of a record does: `(?todo :todo/check! {:done ?done})` binds `:done`,
  and `{}` matches any payload. So `{}` and a head written with no
  payload would match alike; `{}` is the spelling, so that a head never
  reads as the no-value form of (h).
- **Constants are cases**: `(effect (?t :todo/check! {:done true}) …)`
  and `(effect (?t :todo/check! {:done false}) …)` are two effects, each
  firing on its value.
- **Several effects of one relation are independent**, not exclusive
  cases: every one whose head and body match applies, as every
  definition of a concept contributes (A1). Exclusive cases guard with
  `unless`, as today. This is what decomposition needs: an audit effect
  in another document does not compete with the status effect.
- **A variable in the value binds what was written**, including a whole
  payload, `(effect (?t :todo/check! ?payload) …)`.

### (l) Incremental maintenance

An effect is an inductive rule: it runs at commit, on writes, seeded by
the delta and found through the trigger index (`induce.rs`, step 1).
Subscriptions maintain deductions only, and F adds none: a concept's
read side is unchanged. Whether a write is interpreted is known at the
check for a local document, since a relation in a write is a constant.
Nothing here is evaluated on a subscription's path. The one per-firing
cost is E's dormancy test (H10).

### (m) Sync, peers, set-aside, and what is accepted runs

- Effects are stored rules, synced as rules are, named as in E. A write
  of a command lives in `channel:` and never syncs; what its effects
  wrote syncs.
- A peer's effect that does not decode, type or plan is quarantined, as
  a rule is (`dialog.rule/quarantined`). One whose relation is not
  declared here, or retracted, is dormant and reported (Q9). One that
  closes a cycle this replica did not check is set aside after
  `MAX_ROUNDS` and reported, as today.
- **An effect on a claim fires on a peer's writes too.** A commit's
  first round reads "the watermark lag — facts that entered the branch
  since the last inducing instant (a pull, a raw commit …)" (`induce.rs`,
  lines 202 to 206). So a standing reaction runs here on data a peer
  wrote, on the next local commit. If the peer runs the same effect, it
  runs twice, once on each replica: an audit entry with an identity
  derived from its inputs dedups; one with a fresh identity doubles. This
  is today's behaviour for any synced standing reaction; F makes it
  common, since every effect on a claim is one (Q16). *Revised by the
  correction:* an effect triggered by `:r!` reacts only where the write
  is made, since a `!` fact never syncs; one triggered by `:r` reacts to
  what a peer wrote, which is what the queue wants ([who
  reacts](#who-reacts)).
- What is accepted runs, refused at the check: a `!` write to a relation
  with no write side (a concept with no effect), naming `effect`; a read
  of a command (j); a write mention in a read position, or a handler
  without `!`; a cycle among relations with effects (c); a retraction of
  a command; an effect that writes nothing; a subject or payload that
  does not match the declaration (F1(b)); an `:in` on a write of a
  relation with no storage whose effects take none (f). Not checked, by
  design: whether the read side gives back the write (e). *Predates the
  correction:* the cycle refusal is withdrawn (the existing bound
  answers it, Q14), and the refusals about a concept's write side go
  with that write side.

## What choosing `void` would rename

*Moot 2026-12-14: `void` is withdrawn with Q12's closing (coordinator's
reading, to confirm). Kept as the record of what it would have cost.*

This applies only if `void` is chosen as the wrapper's word ([(h)](#h-retraction),
open). It is the cost of that choice. The maintainer, 2026-12-13: "We
can update language to call it voiding a claim instead of retracting a
claim", then "Ok I'm not fully convinced on changing language to
voiding yet." The point of the change would be one word for one
concept: if the wrapper is `(void …)`, the top-level form, the core
form's key and every message say `void` too, so an author never meets
two words for one act. Like the wrapper, it is conditional on the `!`
surface being adopted. Nothing outside this note is renamed.

What would be renamed, counted with `rg` over the tree at this note's
base (`b94aaccc3`), case-insensitive where it says "mentions":

| what | where | count |
|---|---|---|
| top-level forms `(retract …)`, `(retract* …)` | `rust/dialog-notation/tests/fixtures/*.clj` | 22 lines in 6 fixtures (`layered-todo.clj` 11, `notebook.clj` 4, `core-form.clj` 3, `core-form-keys.clj` 2, `table.clj` 1, `table-views.clj` 1) |
| the same, in tests' notation strings | `rust/dialog-notation/tests/*.rs` | 119 occurrences (some are `(retract rule:…)`, the rule retraction of Q7, which is renamed with them) |
| the same, in source docs and unit tests | `rust/dialog-notation/src` | 44 occurrences |
| the core form's key, `induce {:retract …}` | `rust/dialog-notation` | 29 occurrences, 6 of them in the prelude |
| prelude rules | `phase/prelude.clj` | 4 rules whose pattern is a retraction: `:retract` (line 84), `:retract*` (lines 102, 107), and the older word's `(rule (retract …))`; 14 mentions in all, comments included |
| error and diagnostic messages | string literals in `rust/dialog-notation/src` | 47 literals in 12 files (`compile.rs` 13, `expand.rs` 12, `primitive.rs` 7, `pattern.rs` 4, `expand/query.rs` 3, `phase/core.rs` 2, and one each in 6 more) |
| a former word | `expand.rs` line 472, `FORMER_WORDS` | `retract!` is refused as the former spelling of `retract` today; `retract` would not join it: a removed form gets no special refusal and fails as any unknown form does (the maintainer, 2026-12-13, on removing `query`) |
| Rust API of `dialog-notation` | `primitive.rs` `Head::Retract`; `compile.rs` `Step::Retract`, `retracted` (crate-private); `apply.rs` `Did::Retracted`, `Stage::retract` | 5 names; `Head`, `Step`, `Did` and `Stage` are public, so renaming them is a breaking Rust API change (a minor bump while 0.x) |
| all mentions in `dialog-notation` | `src` / `tests` | 255 / 415 (38 test files) |
| docs | `design/notation-integration.md` (NI) 41; `design/views/differential-subscriptions.md` (DS) 3; `design/views/event-bindings.md` (EB) 0; `notes/notation.md` 3; `design/macros/` 133 in 12 files; `notes/inductive-rules.md` 56; `guide/src` 20 in 5 files (`facts.md`, `sync.md`, `history.md`, `file.md`, `storage.md`) | mentions |
| CHANGELOG | `## Unreleased` 162 mentions; dated sections 73 | dated sections are never edited (`versioning-and-changelog.md`); a new Unreleased entry says the word changed, and Unreleased text describing the notation's surface says `void` |

What says "retract" and is not the notation's word:

| what | count | stays? |
|---|---|---|
| the engine's word for removing a fact: `dialog-corpus` `Instruction::Retract`, `Update::Retract`, `Update::retract`, `withdraw_retractions`, `history::Record::Retract`; `dialog-query` `Retraction`, `StatementExt::revert`, `RetractInDeduction`, `InductiveRule::retracting`, `fixpoint::retract`; `dialog-repository` `Transaction::retract`, `StackTransaction::retract`, `Attempt::retract` and `Invocation::retract` (`stack/invoke.rs`), `RetractError` | `dialog-repository` 2438 mentions in 106 files, `dialog-query` 342 in 34, `dialog-corpus` 318 in 22, `dialog-search-tree` 148 in 11 | stays |
| the stored rule descriptor's head key `retract!` (`dialog-repository` `rules/layer_names.rs` line 201, `HEADS`; `dialog-query` `error.rs` lines 26 to 32), which `rust/dialog-notation/src/compile.rs` line 1172 writes (not `phase/compile.rs`; checked 2026-12-13, and the engine applies it: `induce.rs` lines 2139 to 2143) | part of every stored inductive rule that retracts | stays: it is what a replica stores and syncs, so renaming it is a storage change, owed compatibility with what v0.5.0 stored |
| removals of other things: `RetractDelegation`, `RetractBlob`, `memory::Retract` (a cell) | | stays: not claims |
| a view's row that stopped holding: `view::mount::LevelChange::Retracted`, `leveled.rs` `Changed::Retracted` (in `dialog-notation`) | 2 names | stays: it is a row of a view's diff, not a voided fact; a rename there, if any, is a separate change |

**Recommendation on scope, if `void` is chosen (agent's opinion).**

- **The notation's surface and its docs: rename, if the surface is
  adopted.** The forms `retract` and `retract*` become `void` and
  `void*`; the core form's key `:retract` becomes `:void`; the prelude
  rules, every message, the fixtures and tests, the notation's docs (NI,
  DS, `notes/notation.md`, `design/macros/`), and Unreleased CHANGELOG
  text about the surface. `retract` is then removed with no special
  refusal: a document written before fails at the check as any unknown
  form does, not run with another meaning.
  The notation's own Rust names follow (`Head::Void`, `Step::Void`,
  `Did::Voided`), since they name the forms; that is a breaking change of
  `dialog-notation`'s API, recorded as one.
- **The engine: keep `retract`.** There it is the word for removing a
  fact from a tree, used for things that are not claims (delegations,
  blobs, cells), and it is Datomic's and the literature's term.
  `retract!` is a key of stored rule descriptors: renaming it changes
  what a replica stores and syncs, for no gain an author sees, since no
  document writes it. The seam is one place: `compile.rs` turns a
  `void` into the engine's retraction (line 1172 today), and the guide's
  storage, sync and history chapters, which describe the engine, keep
  "retract".
- **A consideration for that choice (Q17).** In the notation, "claim" already
  names a declaration, `(claim (:todo/title text) :app.todo/title)`.
  "Voiding a claim" could then be read as retracting that declaration,
  which is Q9's revoking of a cause, a different act. The engine calls
  an asserted fact a claim (`Statement`'s `claim` argument,
  `Record::Retract(Claim)`). Either the notation's docs say "voiding a
  fact" (and keep "claim" for the declaration), or "claim" is used for
  both and the glossary says so.

