# Open questions for the maintainer

Each question has an example, the trade-off and a recommendation. The
recommendations are the agent's opinion. None is decided.

Revised 2026-12-13 after the maintainer's answer to the first draft: "I
want to be able to decompose so you can define causes separately from
their effects." That answer is taken as a requirement. Q3 changed (the
cause is always a declared `command`), Q7 is now about revoking one
effect, and Q9 about revoking the cause. Q1, Q5 and Q6 now matter only
if `update` is adopted.

Revised again the same day for approach F, every relation with a read
and a write definition ([read and write](read-and-write.md)). Q10 to
Q16 are new and matter only if F is taken; Q10 comes first, since the
others are spelled by its answer. Q7's spelling is open again. Q12, Q13
and Q14 were revised later the same day, after the maintainer pointed out
that storing is already a persistence rule and proposed a wrapper for
retraction.

Revised again the same day after the maintainer's messages correcting
F's scope ([the correction](read-and-write.md#correction-2026-12-13-what-the-maintainer-proposed)).
Closed: Q10 (into Q18), Q14 and Q16, each by a statement of his; the
cycle part of Q4 with Q14. Changed: Q2 (an omitted subject is derived
from the relation's name and value). New and open: Q18 to Q21. Q13 and
Q15 predate this revision and are marked where it bears on them.

| question | state after this revision |
|---|---|
| Q1, Q3, Q5 to Q9, Q11, Q12, Q17 | open, unchanged |
| Q2 | open; the maintainer's shortcut for an omitted subject recorded |
| Q4 | open on before-state or after-state; the cycle refusal closed with Q14 |
| Q10 | closed into Q18 |
| Q13, Q15 | open; predate this revision |
| Q14 | closed: the existing bound |
| Q16 | closed: the trigger's spelling decides |
| Q18 to Q21 | new, open |

Revised a third time the same day: the maintainer answered Q18's core,
"`!` just means assert relation and when claim is asserted builtin
effect persists it". Q18 stays open on its remaining part (the form
that declares a payload once `command` goes, and whether a declaration
carries `!`). Q22 is new: is a `!` on a relation with neither a claim
nor an effect refused. Q12, how a removal is spelled, is unchanged: `!`
only asserts.

| question | state after this revision |
|---|---|
| Q18 | core answered; remaining part open |
| Q22 | new, open |
| the rest | as in the table above |

Revised a fourth time the same day, after three more messages of the
maintainer. Several effects on one relation all fire, a union (his
statement); how an effect is named and revoked is the coordinator's
recommendation, to confirm, recorded under Q7 and Q8, where it
conflicts with Q8's earlier recommendation. Q21 is answered by the
coordinator's reading of his words, to confirm. Q19 gains his account
of named channels and a recommendation, to confirm.

| question | state after this revision |
|---|---|
| Q7 | open; the coordinator's naming recommendation recorded |
| Q8 | open; the coordinator recommends replace by full name, against the earlier "add" |
| Q19 | open; the coordinator's recommendation recorded |
| Q21 | answered by the coordinator's reading, to confirm |
| the rest | as in the tables above |

Revised a fifth time the same day, after more of the maintainer's
answers. Q18's remaining part is answered: a `claim` declares a relation
asserted with `!`, and a `!` on the declared name says it is not
retained; there is no `command` form. Q21 is decided by him. Who reacts
is restated in his words. Q22 narrows to a `!` on a concept's relation.
Q8: the coordinator withdraws "replace by full name" and recommends a
name that holds a set of effects.

| question | state after this revision |
|---|---|
| Q8 | open; one recommendation on record: a name holds a set of effects |
| Q18 | answered by the maintainer; the coordinator's reading of the spelling to confirm |
| Q21 | decided by the maintainer |
| Q22 | narrowed: a `!` on a concept's relation |
| the rest | as in the tables above |

Revised a sixth time, 2026-12-14, with the direction
([read and write](read-and-write.md#the-direction-2026-12-14)): `effect`
is a macro over `induce` with `(assert …)` and `(retract …)` in its
body; a claim's layer says whether it is retained, a claim in the
channel replacing `command`; `!` is no rule of the language. The
maintainer agreed to it as a whole ("effect as a macro seems visible now
and arguably a better choice", meaning viable); the closings below that
rest on a line he has not spoken to directly are the coordinator's
reading, to confirm.

| question | state after this revision |
|---|---|
| Q1 | open, unchanged: `effect` is a macro beside `assert`, which the direction does not retire |
| Q2 | answered in the direction: an omitted subject is derived from the relation's name and value; whether a declared subject is checked against sends stays open |
| Q3 | changed: the cause is a claim in the channel, not a `command`; the refusal of an effect over an undeclared relation stays recommended |
| Q4 | open on before-state or after-state |
| Q5 | closed: the writes are in the body, `(assert …)` and `(retract …)` (his (b)) |
| Q6, Q11 | closed: the word is `effect` (he wrote it, (a) and (e)) |
| Q7 | changed: an effect is removed by a retraction found by a query on its stored name or trigger, from (a); needs retraction by pattern and a stored name |
| Q8 | closed as "adds": a name is an attribute of each effect and holds a set (coordinator's reading of (a), to confirm) |
| Q9 | open: dormancy on a revoked trigger |
| Q12 | closed: `retract`, in the body; `void` withdrawn (coordinator's reading, to confirm) |
| Q13 | closed: persisting is what `assert` on a retained claim does; an effect on a claim reacts in addition |
| Q15 | closed: reading an instant answers within its round; a concept reading one is just a concept |
| Q17 | moot: `void` withdrawn |
| Q18, Q22 | superseded: `!` is no rule of the language, so there is nothing to tell apart and nothing to refuse |
| Q19 | the coordinator's formulation, to confirm: a claim in `channel:` is the loopback, `:in channel:<name>` an outside consumer |
| Q20 | open on audience, by a field or by the layer an effect is held in; its sub-question about a pull into the primary is set aside as not relevant to the direction (the coordinator) |
| Q21 | decided, and kept by Q25's reading |
| Q23 to Q27 | new, open |

Revised a seventh time, 2026-12-14, after the maintainer's answers to
Q23, Q24, Q25 and Q27.

| question | state after this revision |
|---|---|
| Q23 | closed: his sketch's form was a gesture; the requirement is to find an effect by its head signature, then narrow by its name |
| Q24 | closed by his rule (R40): `(effect HEAD :name :app.todo/flip-status premise… (assert …))`, `:name` a built-in relation on the effect's entity |
| Q25 | decided for now by him: an effect has a head |
| Q26 | open, restated: what is stored must let a query find effects by head signature; `dialog.rule/on` is not enough |
| Q27 | open; his doubt recorded; the coordinator's recommendation by R40 and an alternative |
| the rest | as in the tables above |

## Q1. Does the premised top-level `assert` stay?

Example: `(assert (?n :note/echo ?t) (?n :note/title ?t))` from
`tests/layers.rs`, a standing reaction to state. And `(assert (?todo
:todo/title ?title :in ?layer) (_ :todo/rename! {…}) …)`, an effect of
a command. Both are the same form today.

- *Keep it.* It stays the form for an effect and for a standing
  reaction. Nothing breaks. A top-level `assert` keeps two meanings,
  told apart by its premises.
- *Retire it, with `update` as the effect form.* Top-level `assert` and
  `retract` then write once. Effects are written as `update`, standing
  reactions as `induce`.

Trade-off: all 50 effects in the fixtures react to a command, and
standing reactions appear only in tests. With causes separate, `update`
adds little beyond a spelling ([approaches](approaches.md), "Does
`update` still earn its place?").

**Recommendation:** keep it now. Revisit only if `update` is adopted.

## Q2. Actions without a natural subject

*2026-12-14: the direction keeps the shortcut: an omitted subject is derived from the relation's name and value (coordinator's formulation, from his words of 2026-12-13). Whether a declared subject is checked against sends stays open.*

Example: the host posts `(:page/begun! {})` when it sends a page its
stream from `Begin`. It knows the command's name, not what the notebook
calls its root.

- *Subject optional, declared by the cause.* `(command (entity
  :todo/toggle! {}) …)` declares a subject, and `(command (:page/begun!
  {}) …)` declares none. A send or an effect's premise that does not
  match is refused at check. This closes F1(b).
- *Subject always required.* The host would have to know an entity to
  name. That moves notebook knowledge into the host, which milestone 1.5
  avoided.

**Recommendation:** subject optional, declared by `command`.

**Revised 2026-12-13.** The maintainer: "we need a way to express
:todo/create! where entity … isn't known … say that you could omit
entity"; and "I like idea of omitted entity implying derive from
relation name + value as shortcut." So `(:todo/create! {:title "hello
world"})` has a subject derived from the relation's name and the value.
That is how a send with no subject is read today (fact: the prelude's
`:send` rules, `({:relation ?relation :payload …} entity/from
?invocation)`, `phase/prelude.clj`); the shortcut lets an effect take
that entity as the thing created, `(effect (?todo :todo/create!
{:title ?title}) (?todo :todo/title! ?title))`. Consequence: two
identical sends are one entity, so a payload that should make a new
thing each time carries something distinct, as the layered todo's
`:todo/add!` carries `:at`. What stays open is whether a declared
subject, when there is one, is checked against sends (F1(b)).

## Q3. The cause is a declared `command`

*2026-12-14: the cause is a claim in the channel; `command` goes. Read `command` below as that claim. The refusal of an effect over an undeclared relation stays the recommendation; today it is refused as a read of an undeclared relation.*

Changed. The first draft proposed inferring the payload's types from
`update` heads. That is withdrawn: a cause inferred from its effects
cannot exist without one, and the maintainer wants causes that stand
alone. It also failed on `:todo/add!`'s `:at`, which reaches only
`entity/from`.

What stays open is what an effect over an undeclared action does.
Example: a document holds `(assert (?t :todo/done true) (_ :todo/finish!
{:item ?t}))` and no `command` of `:todo/finish!`.

- *Refused at check, naming `command`.* Today it is refused as a read of
  an undeclared relation. Only the message changes, to name `command` as
  the remedy.
- *Accepted and dormant until a cause is declared.* This lets an effect
  be installed before its cause, in another document. But an author's
  typo then installs a rule that never fires, which breaks "what is
  accepted runs".

**Recommendation:** refuse at check, naming `command`. The document that
attaches an effect declares, or imports, the cause it attaches to, so
the check can type the effect against it. Data from a peer is the other
case: a peer's effect whose cause this replica has not stored is
dormant (Q9).

## Q4. Chaining: may an effect send another action, and what does it see?

Example: a drop ends the drag. Today, `(assert (:sidebar/clear-drag!
{}))` in an effect.

- *Next round, after-state (today).* The sent action is the next
  round's stimulus in the same commit, and reads what earlier rounds
  wrote. A cycle is caught after 16 rounds, at run time.
- *Inline, before-state (Datomic).* This is engine work, and the two
  actions cannot see each other's writes.
- Either way, which causes an effect sends is in its head. So the graph
  of causes is known at check, and a cycle can be refused there. That
  holds for `assert` rules as much as for `update`.

**Recommendation:** keep the next round. Refuse a cycle among causes at
check, naming the causes on it.

**Revised 2026-12-13.** The cycle refusal is closed with Q14: the
maintainer, "We already have limit on induction to oscillating cases or
runaway loops". The next round stays the recommendation.

## Q5. If `update` is adopted: effects in the body (B) or in the head (C)?

*Closed 2026-12-14: the body. `effect` writes `(assert FACT)` and `(retract FACT)` among its premises, as B did; the maintainer, (b): "Maybe effect can then go back to having (assert (…)) and (retract (…))".*

```clj
(update (?todo :todo/rename! {:title ?title})
  (cfg:sidebar :sidebar/editing {:layer ?layer})
  (assert (?todo :todo/title ?title :in ?layer)))

(update (?todo :todo/rename! {:title ?title})
  [(assert (?todo :todo/title ?title :in ?layer))]
  (cfg:sidebar :sidebar/editing {:layer ?layer}))
```

- *Body.* It reads from state to change, as in the maintainer's sketch.
  A send among the effects needs the rule that an update reads only its
  head's action.
- *Head.* It reads as `assert*` does. An effect is known by its place.

**Recommendation:** body, if adopted at all.

## Q6. If `update` is adopted: the word

*Closed 2026-12-14: the word is `effect`, which the maintainer wrote in his sketch (a) and in (e).*

`update` is Elm's word for this and the maintainer's. `on` and `handle`
read as event handlers. `when` is a former word, refused in the older
spelling. **Recommendation:** `update`.

## Q7. Revoking one effect

*Changed 2026-12-14, from the maintainer's sketch (a): an effect is an entity with facts about it, its name and its trigger, so one effect is removed by an ordinary retraction found by a query, by name, by trigger, or both (coordinator's reading, to confirm). Needs a stored name and a retraction that selects its targets by premises, neither built. Whether `(_ :dialog.effect! ?effect)` in his sketch installs or reads is Q23.*

Changed. Example: the audit-log effect of `:todo/toggle!`, `:name
:audit/toggle`, is removed, and the status effect stays.

- *By its identity*, `(retract rule:<hash>)`, which is built. The author
  has to find the hash, which a query over `dialog.rule/on` can give.
- *By its name.* Store `:name` beside the rule (`dialog.rule/name`,
  outside its identity, many-valued), and retract every rule holding
  it. The spelling is open. The first draft proposed `(retract (rule
  :audit/toggle))`, but the word `rule` was removed from the notation,
  so it is not available. Candidates: `(retract :audit/toggle)`, short,
  but it looks like retracting a relation; or the retraction naming the
  form that made the rule, `(retract (effect :audit/toggle))` under F,
  `(retract (concept :todo/status))` for a concept's definitions. It is
  the same question as how any stored rule, a concept's definition
  included, is retracted by name, and is answered once for all of them.
- Two documents that give one name to two effects revoke together. The
  name belongs to whoever uses it, as a concept's name does
  (maintainer, 2026-12-02: "Giving same concept two names is totally
  fine").

**Recommendation:** by name, spelling open. A name no rule holds is
refused at apply, as `(retract rule:…)` of an unknown rule is
(`apply.rs`: "no rule is stored under …").

**Added 2026-12-13: several effects on one relation.** The maintainer:
"could we have multiple effects on the same relation act like union
effectively? It does make sense, but it also breaks my goal of retract
effect (rule) by name. It does seem like allowing only one would really
be problematic especially in our setting where others could define
effects also and then one of them would cause other to get cancelled".
Recorded as his statement: several effects on one relation are allowed
and all fire, a union; allowing only one is rejected. This is what (k)
of [read and write](read-and-write.md#k-what-a-head-matches) and the
decomposition requirement already assumed.

**The coordinator's recommendation on naming, to confirm:**

- The name belongs to the effect, not to the relation it reacts to,
  written as a trailing attribute after the head:
  `(effect (?todo :todo/toggle! {}) :name :app.todo/flip-status (?todo
  :todo/status ?s) (?s boolean/not ?next) (?todo :todo/status! ?next))`.
- Retracting an effect's name removes that one effect.
- Retracting the trigger's declaration leaves every effect on it dormant
  (Q9, unchanged).
- Names are namespaced like relation names.
- A later effect of the same full name replaces the earlier (Q8).
- An unnamed effect's name is derived from its content.

Reconciled with what this note already says (agent):

- *The name belongs to the effect*: agrees with E (each effect's own
  stored `:name`, `dialog.rule/name`, outside the rule's identity) and
  with the withdrawal of the first draft, which named an effect by its
  action and so revoked every document's effects together.
- *Unnamed, named by content*: agrees with today. A rule's entity is a
  hash of its body, and `(retract rule:<hash>)` removes it
  ([approaches](approaches.md), B1, "Revoking one effect by its name").
- *Namespaced*: new. The note's examples used short names
  (`:audit/toggle`); with namespacing they are written in full,
  `:app.audit/toggle`, as a relation's attribute is.
- *Replace by full name*: **conflicts** with two things above. This
  question's third bullet says two documents giving one name to two
  effects revoke together, which presumes a name may be held by several
  rules (E's `dialog.rule/name` "many-valued"); and Q8 recommends
  "add", citing the maintainer on concepts (2026-12-02): "If name got
  assigned to another concept that does not mean previously held rule
  is gone". Under the coordinator's recommendation a name is held by one
  effect at a time, and two documents using one full name replace each
  other's effect rather than revoke together. Which holds is the
  maintainer's call; it is put in Q8.

*Revised later on 2026-12-13:* the coordinator withdrew "a later effect
of the same full name replaces the earlier". The recommendation on
record is now that a name holds a set of effects (Q8), which agrees with
E's many-valued `dialog.rule/name` and with this question's third
bullet, so the conflict above is gone. "Retracting an effect's name
removes that one effect" becomes "removes every effect under it".

## Q8. Does defining an effect again add or replace?

*Closed 2026-12-14 as "adds" (coordinator's reading of the maintainer's sketch (a), to confirm): a name is an attribute of each effect, so a name holds a set, as recommended below; consistent with his words of 2026-12-02.*

Example: an edited document applied again holds a changed status
effect. A rule is named by its content, so the edited one is a new
rule, and the old one still fires.

- *Add (today).* Replacing takes a revocation by name first.
- *Replace by name.* An effect installed under a name another rule
  holds retires that rule. This is closer to redefining a function, and
  keyed by the author's name rather than the document. But the
  maintainer, on concepts (2026-12-02): "If name got assigned to another
  concept that does not mean previously held rule is gone".

**Recommendation:** add. Following the maintainer's position on
concepts, a name reassigned does not remove what held it.

**Revised 2026-12-13: the coordinator now recommends replace by full
name, to confirm** (Q7, "Added 2026-12-13"). Names are namespaced like
relation names, and a later effect of the same full name replaces the
earlier, so an edited document applied again retires its old effect
without a separate revocation. The earlier recommendation, add, rested
on the maintainer's 2026-12-02 statement about concepts. That statement
was about a concept's name; whether it carries over to an effect's name
is what he is asked. Against replace: a peer's or another author's
effect under the same full name silently retires this one, the
cancellation he named as the problem with one effect per relation,
moved from the relation to the name; namespacing makes a collision a
deliberate act rather than an accident. Open.

**Revised again 2026-12-13: replace by full name is withdrawn by the
coordinator.** The single recommendation on record, to confirm, not yet
confirmed by the maintainer:

- a name holds a set of effects;
- the same name given to another effect adds it to the set;
- retracting the name removes every effect under it;
- retracting one effect's own text removes that one (today's
  `(retract rule:<hash>)`, since a rule is named by its content).

This is "add", as recommended above, with the name as a handle on a
set: it agrees with E's many-valued `dialog.rule/name`, with Q7's two
documents that share a name revoking together, and with the
maintainer's 2026-12-02 words on concepts. An edited document applied
again leaves its old effect firing until the author retracts it by its
text or retracts the name and applies again. Q8 stays open.

## Q9. Revoking the cause

*2026-12-14: open, and one of the three things the engine must build under the direction (dormancy on a revoked trigger). The maintainer, (a): "if no one asserts that relation effect will have nothing to do and will have no overhead"; fact: an effect whose relation is never asserted is never loaded (`induce.rs` module doc, lines 1 and 9 to 13). Read `command` below as a claim in the channel.*

New. The maintainer liked the "ability to revoke :todo/toggle! removing
the rule". With effects attached apart, the cause and its effects are
separate definitions.

Example: the base document retracts `(command (:todo/toggle! …))`, and
two documents have attached effects to it.

- *Dormant (recommended).* Every effect of a retracted cause stops
  firing and is kept. Reasserting the cause brings them back. This
  follows the maintainer's position on concepts (2026-12-02): rules
  whose concept is retracted are skipped, and "Skipping has benefit of
  rules coming back online if concept is reasserted again later". It
  also follows "If you retract concept … then rules stop", and "If name
  got assigned to another concept that does not mean previously held
  rule is gone".
- *Delete.* Retracting the cause retracts every rule that reacts to it,
  on this replica and on every replica that pulls. It is simple, but it
  reaches into other authors' documents, and reasserting the cause does
  not bring them back.

What dormant means in each place:

- **A send of a retracted cause.** In a document or a view checked
  after the retraction, it is refused at check, as a send of an
  undeclared action is. One that reaches a dispatch anyway (a page
  rendered before the retraction, a host's `(:page/begun! {})`, a chained
  send from an effect) writes nothing. It is set aside and reported, and
  nothing fails.
- **A peer.** Commands never sync, so a peer's send never arrives. What
  arrives is the peer's effects (rules) and, once causes are stored,
  its declarations and retractions. An effect whose cause this replica
  has retracted, or never stored, is dormant, reported where a query can
  ask why (beside `dialog.rule/quarantined`). A peer's retraction of a
  cause makes the effects here dormant too.
- **What it takes.** Causes stored as data, which they are not today
  (claims live only in the analyzer, `notation-integration.md` §5).
  Dormancy itself is nearly free: an effect fires only on its cause's
  facts, and a retracted cause takes no sends. The work is in storing
  the cause, refusing and setting aside its sends, and reporting the
  dormant effects.

**Recommendation:** dormant, with delete as the alternative.

## Q10. If F: is `!` part of a relation's name, or a mode on a mention?

*Superseded 2026-12-14: `!` is no rule of the language, neither part of a name's meaning nor a mode.*

**Closed 2026-12-13, into Q18.** The maintainer's idea of `!` relations
as "single time stamp ones" gives `!` one meaning: `(s :r! v)` is a fact
that lives one round, and a claim `:r` stores `:r` when it sees `:r!`.
Under it, `:r!` is a relation of its own and a fact of it is how `:r` is
written, so the two readings below no longer compete. Whether that
formulation is the one he means is Q18. Kept below as it was.
(Later the same day he answered Q18's core: "`!` just means assert
relation". Read literally, the relation is `:r` and `!` marks its
assertion, which is reading 2 below; whether a declaration carries `!`
is Q18's remaining part.)

The maintainer: "Maybe relation name itself needs ! suffix not sure".
Both readings on one example ([read and write](read-and-write.md#j-the--suffix-part-of-the-name-or-a-mode-on-a-mention)):

```clj
; 1. part of the name: the action is :todo/toggle!, a write needs a form
(command (entity :todo/toggle! {}) :app.todo/toggle)
(effect (?todo :todo/toggle! {})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (assert (?todo :todo/status {:done ?next})))

; 2. a mode on a mention: the action is :todo/toggle, `!` says "write"
(command (entity :todo/toggle {}) :app.todo/toggle)
(effect (?todo :todo/toggle! {})
  (?todo :todo/status {:done ?done})
  (?done boolean/not ?next)
  (?todo :todo/status! {:done ?next}))
```

- *Part of the name.* No porting for the 27 `!`-named commands. `!`
  marks no write, so a body needs `(assert …)` around a write (that is
  B), and writing through a concept pairs a read name with a second,
  write name.
- *A mode on a mention.* One name per relation; the head, the send and
  the body's write are one notation; writing through a concept needs no
  second name. 27 declarations lose their `!`, and the sends and
  handlers of 10 commands gain one. `*!` when both apply, `:todo/tag*!`;
  `!*` refused, naming `*!`. A read of a command without `!` is refused
  (Q15). The stored attribute, `app.todo/add`, is the same in both.

**Recommendation:** a mode on a mention.

## Q11. If F: the word for the defining form

*Closed 2026-12-14: `effect`, the maintainer's word in (a) and (e).*

Example: `(effect (?todo :todo/status! {:done ?done}) …)` beside
`(concept (?todo :todo/status {:done ?done}) …)`.

- `assert`, the maintainer's word, means the opposite direction today:
  head the write, premises the trigger. Redefining it after retiring the
  premised `assert` (Q1) leaves a time when one text has two opposite
  meanings, and a document from before is accepted and does something
  else.
- `update`: his first word and Elm's; a verb beside the noun `concept`.
- `effect`: a noun beside `concept`, and this note's word for one rule
  reacting to one cause.
- `on` reads as an event handler; `interpret` is exact and long.

**Recommendation:** `effect`; `update` second; not `assert`.

## Q12. If F: how a retraction is written

*Closed 2026-12-14 (coordinator's reading, to confirm): removal is `(retract FACT)` in an effect's body, `_` for any value; the word stays `retract`, and the `void` proposal is withdrawn by this. The maintainer's (b) names `(retract (…))`; nothing he has said since 2026-12-13 returns to `void`.*

The shape is recommended, the word is open. The maintainer's wrapper,
`(s :r! (WORD v))`, `(WORD _)` for whatever is there, remains the
recommended spelling of removal in a `!` write. For its word he proposed
`void`, with the language changing to "voiding a claim instead of
retracting a claim", then said he is not yet convinced of changing the
language (2026-12-13). What `void` would rename is in
[read and write](read-and-write.md#what-choosing-void-would-rename).

The spellings weighed, on removing a todo from the list (one value of a
starred relation) and clearing the drag (whatever value is there):

```clj
(cfg:sidebar :todo/item*! (retract ?todo))    (cfg:sidebar :sidebar/dragging! (retract _))   ; the existing word
(cfg:sidebar :todo/item*! (void ?todo))       (cfg:sidebar :sidebar/dragging! (void _))      ; the maintainer's proposal
(cfg:sidebar :todo/item*! (not ?todo))        (cfg:sidebar :sidebar/dragging! (not _))       ; his first word, rejected
(cfg:sidebar :todo/item*~ ?todo)              (cfg:sidebar :sidebar/dragging~ _)             ; a separate suffix, rejected
(retract (cfg:sidebar :todo/item* ?todo))     (retract (cfg:sidebar :sidebar/dragging _))    ; nested, the first recommendation
```

- *The wrapper.* Every write is one notation, `(s :r! v)`; it carries
  the value, so one value of a starred relation, a keyed entry and a
  record are said; `_` covers whatever is there; an effect interpreting
  a retraction has the same head shape. It is a term wrapper, as `(max ?x)`
  and `(option ?x)` are, not a stored value, so NI's "No sentinel"
  objection does not apply.
- *Its word, the candidates.*
  - `retract`: the existing word, the top-level form's. One word for one
    concept with no rename; it cannot be read as a value.
  - `void`: the maintainer's proposal. It cannot be read as a value or a
    negation; choosing it means one word for the act everywhere, so the
    top-level form, the core form's key, the messages and the docs are
    renamed too, at the cost counted in
    [read and write](read-and-write.md#what-choosing-void-would-rename).
    A consideration if it is chosen: "voiding a claim" collides with the
    `claim` declaration form (Q17).
- *Rejected words.* `not` reads on a boolean as the toggle, `(?todo
  :todo/done! (not ?done))`; `no` reads nearly as `not`; `none` reads as
  a value, the sentinel reading; `drop` is clear, but a new word for an
  act the notation already names.
- *A separate suffix* (his other candidate), rejected: one punctuation
  character is all that tells asserting from retracting, and a typo
  writes the opposite, accepted; it is a third suffix to combine with
  `*`; "whatever is there" still needs `_`.
- *Nested `(retract …)`*: two notations for a write.

The layered todo's counts do not change with the spelling (44 forms,
131 lines).

**Recommendation:** the wrapper shape. The word is open: `retract` or
`void`, the maintainer's to choose.

**Unchanged and open after 2026-12-13.** The maintainer's answer to
Q18's core, "`!` just means assert relation", makes `!` an assertion
only. How a removal is spelled, and its word, are still this question.
One thing it now has to weigh: the wrapper puts a retraction inside a
`!` mention, which an assertion-only `!` does not obviously carry; the
nested `(retract (s :r v))` keeps `!` for assertions alone.

## Q13. If F: an effect on a claim reacts in addition to storing

*Closed 2026-12-14: persisting is what `assert` on a retained claim does, as today; an effect on a claim reacts in addition. The "built-in effect" wording below is superseded.*

*Predates the 2026-12-13 correction, and agrees with it:* the
maintainer's "every claim has builtin effect because well that is what
asserting claim does" makes storing a claim's built-in effect, which a
user-defined effect does not replace or intercept. The "concept with a
write definition" offered below as a place for transformation is the
agent's extension, not part of F; a command is the place.

Revised the same day: this is no longer a choice. The maintainer: "all
asserted facts get persisted afterwards and not visible to rules in same
round." The engine already does so: a round reads one frozen view, and
what its heads write is folded into the commit and read from the next
round on (`induce.rs`, steps 2 and 3). So a fact asserted to a claimed
relation is stored whatever effects it has, and an effect on a claim is
a reaction in addition: an audit attached by another document cannot
stop titles from being stored, and a standing reaction is an effect on a
claim.

What the model then cannot express on a claimed relation is a write
interpreted instead of stored: normalising a value before it is stored,
or rejecting it. Rejection belongs to the claim's type, at the check
(and a peer's value the type refuses is set aside on read).
Transformation belongs on a relation without storage, whose effect
stores the result: a command (`:todo/rename!` trimming before it writes
`:todo/title`), or a concept with a write definition (`:todo/name`, read
from `:todo/title` and written through to it, trimmed).

**Recommendation:** nothing to decide; record it as the rule, and
confirm that transformations go on relations without storage.

## Q14. If F: a write to a relation inside its own effect, and chains

**Closed 2026-12-13: the existing bound is the answer.** The maintainer:
"We already have limit on induction to oscillating cases or runaway
loops", and "our model is also while holds, but we simply use channels
so it holds for single run and in other cases we retract so it again
does not hold more than once". Next round for self-writes and chains, as
below; no cycle refusal at the check; `MAX_ROUNDS` as it is (fact,
`induce.rs`, its doc comment: the rules still deriving are set aside and
the rounds run again without them, and a rule the commit installs
itself fails that commit). How a rule fires is in
[read and write](read-and-write.md#how-firing-works). The
recommendation below, a cycle refused at the check, is withdrawn.

The maintainer: "Or like in dedalus it happens in next tick." Example:
`(effect (?c :counter/count! ?n) ({:of ?n :with 1} math/sum ?m) (?c
:counter/count! ?m))`.

- Storing is already Dedalus's persistence: a fact asserted to a claim
  is persisted after its round (Q13). So a self-write means only "assert
  it again next round", where the relation's effects fire on it. "The
  base store" and a base-store spelling are dropped: there is no store
  to reach past. A write to another relation is the same rule (`stack.rs`:
  a command "is the stimulus of the next tick"). A self-write is purely
  a question of termination.
- Termination: refuse a cycle at the check (it forbids a bounded loop in
  one commit, such as stepping a counter through a table, which is then
  a send a step); or bound the rounds (a runaway fails after
  acceptance); or a commit a tick (never fails, loses atomicity, and a
  runaway writes forever); or accept a cycle the author marks as
  stepping (fails after acceptance for what is marked).
- A converging self-write (a title trimmed again) stops on the novelty
  check, but the untrimmed value was stored for a round; it is written
  instead on a relation without storage (Q13).

**Recommendation:** next round, for self-writes and chains alike; a
cycle refused at the check, self-writes included, reading the branch's
stored effects too; `MAX_ROUNDS` kept as the guard for a peer's
effects, set aside and reported. The marked stepping cycle is the
extension to take if a notebook needs a bounded loop in one commit; it
is the maintainer's call, since it breaks "what is accepted runs" for
what is marked.

## Q15. If F: what a read of a command answers

*Closed 2026-12-14 (coordinator's formulation, to confirm): a cause is a claim in the channel, and a read of it answers within its round; a concept that reads an instant is just a concept and holds while its premises do. Nothing is refused.*

*Predates the 2026-12-13 correction.* Under Q18's formulation an effect
is triggered by any relation, so `(_ :todo/add! {…})` read in a premise
is the row of this round, the same thing an effect's head names; what
is left of this question is a read of `:todo/add` without `!`, a
relation nothing stores.

Example: `(?task :todo/add {:title ?t})`, with no `!`, in a concept.

- *Refused at the check*: a command holds nothing to read; its effects
  are written as effects.
- *The row of this tick*, as a premise reads a command today: a second
  way to write an effect stays.

**Recommendation:** refused, once `effect` exists; in the transition a
premise on a command keeps today's meaning, so the 50 rules run while
they are ported.

## Q16. If F: an effect on a claim fires on a peer's writes

**Closed 2026-12-13.** Firing on what a peer wrote is wanted: "it seems
desirable to have an ability to allow other machine to write a
something that my machine reacts to" (maintainer). And who reacts is
said by the relation: "in most cases if you do `:todo/toggle!` it would
happen locally because it lives for a tick, but if you do `:todo/toggle`
then it's up to you to capture audience either in a field or by placing
it in the layer where recipient reacts" (maintainer). So an effect
triggered by a `!` relation reacts only where the write is made, since a
`!` fact is never stored or synced; one triggered by a stored relation
reacts on every replica where it holds, at that replica's next commit
after the pull (`induce.rs`, the watermark lag), and an author who wants
one recipient names it by a field or a layer. The guide's note on
deriving identities from inputs, recommended below, still applies to
effects triggered by stored relations. Kept below as it was.

The main rule, in his words (2026-12-13): "I meant ! assertion is
command so it isn't retained hence does not replicate and therefor
other peers can't react". It follows (fact, by that rule and the
engine's sync of what is persisted): an effect triggered by `:r!` runs
only where the assertion was made; when `:r` is a retained claim, the
persisted fact replicates, and an effect triggered by `:r` runs wherever
it arrives. Placing an effect in a session layer (Q20) is only an option
for the retained case, to keep a reaction to a replicated fact on one
machine.

Example: two replicas both hold an audit effect on `:todo/title`. A
title written on one is audited there, syncs, and the other's next
commit reads it in its first round, as "the watermark lag — facts that
entered the branch since the last inducing instant (a pull …)"
(`induce.rs`, lines 202 to 206), so it is audited there too.

- *Fire on every write that enters the branch (today).* An entry whose
  identity is derived from its inputs is written twice and stands once;
  one with a fresh identity stands twice.
- *Fire on local writes only.* A peer's write arrives with what its own
  effects wrote. This needs the engine to tell a pulled fact from a
  local one in the lag.

**Recommendation:** keep today's, and say in the guide that an effect on
a claim derives the identities it writes from its inputs. This is
already so for every synced standing reaction; F makes such effects
common.

## Q17. A consideration under `void` (Q12): voiding a claim, or a fact?

*Moot 2026-12-14: `void` is withdrawn with Q12.*

Not a decision to make now: it arises only if `void` is chosen for
Q12's word, and weighs on that choice. The maintainer's proposal: "call
it voiding a claim instead of retracting a claim". In the notation,
"claim" already names a declaration,
`(claim (:todo/title text) :app.todo/title)`, so "voiding a claim" can
be read as retracting the declaration, which is Q9's revoking of a cause,
a different act. The engine calls an asserted fact a claim
(`Record::Retract(Claim)`, `Statement`s passed as `claim`).

- *"Voiding a fact"* in the notation's docs, "claim" kept for the
  declaration. One word for each thing.
- *"Claim" for both*, with the glossary saying which is meant where.

**If `void` is chosen:** "voiding a fact"; the declaration stays a claim.

## Q18. Is `!` a fact that lives one round?

*Superseded 2026-12-14 by the direction: the claim absorbs `command` as answered, but the layer, not `!`, says a claim is not retained, and `!` is no rule of the language. The list below of where a declaration's `!` and a mention's `!` must be told apart no longer applies.*

*Answered 2026-12-13, below: `!` asserts the relation; a `claim`
declares a relation asserted with `!`, and a `!` on the declared name
says it is not retained. Open only: confirming the spelling.*

New 2026-12-13. The maintainer: "perhaps we could define `:job/pending!`
relations as single time stamp ones that way you could derive them
which would be like firing a command and react to them via effect. This
could potentially remove need for builtin channel? definitely remove
need for commands I think. Or maybe `:job/done!` is just a sugar for
relation on the :channel?" The coordinator's formulation, to confirm:

- `(s :r! v)` is a fact that lives one round, never stored, never
  synced;
- a claim `:r` has the built-in effect "when `:r!` is seen, store
  `:r`", so `!` has one meaning;
- a command is a `!` relation with no stored counterpart;
- an effect is a rule triggered by any relation;
- the channel stays the mechanism: a `!` fact is a row of `channel:` for
  one round.

Caveat: a derived relation holds as long as its premises, so a
one-round event from conditions is not a concept but an effect that
sends it, evaluated again when what it reads is touched, repeating
until a write makes the condition false.

Points inside it, open:

- Is this the formulation he means, or is `:r!` "sugar for relation on
  the :channel", a relation the channel holds?
- Does `command` stay as the form that declares a `!` relation with no
  stored counterpart ("definitely remove need for commands I think")?
  If not, what declares its payload's types, which the check needs.
- The 10 commands of the agreed fixtures named without `!`: under this
  formulation they gain one, in declaration and sends.

Worked in [read and write](read-and-write.md#-as-a-one-round-relation).
**Recommendation:** confirm it as written. It gives `!` one meaning,
needs no new engine mechanism, and closes Q10.

**Core answered 2026-12-13 (maintainer statement):** "You are right
there is no difference for the concept because it derives whenever
conditions are true so once is not a thing there. So I guess ! just
means assert relation and when claim is asserted builtin effect
persists it". So:

- `(s :r! v)` asserts the relation `:r`, and the assertion holds for one
  round;
- when `:r` is a claim, its built-in effect persists the fact;
- when `:r` has no storage, nothing is persisted, and the assertion only
  triggers the effects defined on it;
- a derived relation holds while its conditions do, so "once" does not
  apply to a concept.

`!` only asserts. How a removal is spelled, and its word (`retract` or
`void`), is unchanged and open (Q12).

**Still open: the remaining part (coordinator's reading, to confirm).**

- `command` as a separate kind goes away: a command is a relation
  asserted with `!` that has no claim. A declaration of its payload's
  types is still needed, so that a send is typed at the check. The name
  of that declaring form is open.
- Whether a declaration names the relation with or without `!`. Read
  literally, "`!` just means assert relation" makes `!` the mark of an
  assertion and the relation `:r` (Q10's reading 2; agent's reading).
  Then the 27 declarations named with `!` lose it, and the sends and
  handlers of the 10 commands named without `!` gain one; the
  declarations of those 10 keep their names. If instead a declaration
  keeps `!` in the name, those 10 gain one in their declarations too.

The first two sub-points of the list above (sugar on `:channel`;
whether `command` stays) are answered by the core and the first bullet.

**Remaining part answered 2026-12-13 (maintainer statement):** "Probably
claim could absorb it instead and ! will signal it's not retained"; and
"Without a claim shape / type will be ambiguous for the effect so I
think it needs a claim, it may not need a layer though in the claim
definition." So:

- there is no separate `command` form;
- a relation asserted with `!` is declared by a `claim`, so its shape
  and type are known to the effect;
- a `!` on the declared name signals that the relation is not retained;
- such a claim may not need a layer, or a stored attribute, in its
  definition.

This replaces the coordinator's reading in the two bullets just above
(a separate payload form; the 27 declarations losing their `!`).

**The coordinator's reading of the spelling, to confirm:**

```clj
(claim (:todo/toggle! {:at float}))            ; asserted, never retained
(claim (:todo/status text) :app.todo/status)   ; retained

(?t :todo/status! "done")   ; asserts the retained claim; its built-in effect persists it
(?t :todo/toggle! {:at 1})  ; asserts the not-retained one; nothing persists it
```

What it settles (agent): the 27 command declarations named with `!`
keep their names and become claims; the 10 commands named without `!`
gain one in their declaration, their sends and their handlers. Fact:
today `command` already expands to a claim, `(claim (:todo/create {…})
{:the attribute :cardinality :many :in :channel})` (`phase/expand.rs`,
module table, line 13), and a claim named with `!` is accepted today,
`(claim (:todo/toggle! {:item entity}) {:the :app.todo/toggle :in
:channel})`, as a claim that is no command (`tests/star.rs`, around line
152). What changes is that the `!` on the name says "not retained", so
the `:in :channel` and the attribute can go.

**What `!` means where (agent's reading).** `!` appears in two places:
on a declaration's name, where it says "not retained", and on a
mention, where it says "assert". For a not-retained relation the two
coincide: `:todo/toggle!` is both its declared name and every assertion
of it, and there is nothing retained to read without `!`. For a
retained claim they differ: `:todo/status` is declared without `!`, and
`:todo/status!` is an assertion of it. What in the note depends on
telling them apart:

- *Resolve's lookup.* A mention `:r!` finds the claim `:r!` (not
  retained) or the claim `:r` (retained, asserted). One relation cannot
  be declared both ways: a document declaring both `:r` and `:r!` is
  refused at the check, which today's fixtures never do (no fixture
  declares both, per this note's survey).
- *A mention without `!`.* Of a retained claim it is a read. Of a
  not-retained relation there is nothing to read, so it is refused at
  the check (Q15), naming the `!` spelling. Today's `Misnamed`
  near-name refusal is the place for it.
- *An effect's trigger.* `(effect (?t :todo/title! ?x) …)` reacts to an
  assertion of the retained claim, and `(effect (?t :todo/title ?x) …)`
  to it holding (Q16). For a not-retained relation only the first
  exists.
- *A not-retained claim's storage.* With no layer and no attribute in
  its definition, the assertion still needs an attribute for its row of
  `channel:`; derived from the name, as an inferred claim's attribute
  is today (`phase/claim.rs`, `inferred`, line 864, which trims a
  trailing `!` or `*`). A not-retained `:r!` and a retained `:r` would
  then derive the same attribute; the one-name rule above prevents
  that.

Nothing else in the note needs the two told apart.

**Recommendation (coordinator, to confirm):** the spelling above. Q18
is closed by the maintainer's answer except for confirming the
spelling.

## Q19. Do named channels have uses that still need the explicit spelling?

*2026-12-14, in the direction (coordinator's formulation, to confirm): a claim in `channel:` is the loopback; `:in channel:<name>` addresses an outside consumer.*

New 2026-12-13. If `!` facts are rows of `channel:`, does anything still
need `channel:<name>` written out? What was found (facts, with sources):

- **Fixtures:** none uses a named channel layer. The only `:in
  :channel` is `haiku-todo.clj`'s `(claim (:command/status [:done
  :failed]) {… :in :channel})`, the loopback. `core.clj` names
  `channel:` in comments only. `channel:general` in `chat.clj` (a
  comment) and `channel:random` in `tests/chat.rs` are chat channels,
  entities of the chat, not layers.
- **The spec:** NI §2, L0, lists `channel:` and `channel:<name>` as "a
  one-tick channel" that exists on its first write or when the host
  opens it, and says a rule body written into one is the channel's data,
  never run ("Where rules run from"). EB and DS name no layer channel.
- **The code:** a named channel has two ends (`stack.rs` module
  comment). Its outside end is how something outside the dispatch reads
  or writes: a dispatch writing into `channel:box` lands rows on its
  outside end for a reader (`it_lands_what_a_dispatch_wrote_into_a_channel_on_its_outside_end`);
  what the outside end of `channel:box` sends is read by the next
  dispatch's first tick (`it_reads_a_send_at_the_next_dispatchs_first_tick_alone`);
  a renderer sends view events into `channel:view`, which a rule maps to
  a command on `channel:` (`it_dispatches_a_command_from_an_event_on_the_view_channel`);
  `channel:host` is "a layer for a consumer outside the invoke loop".
  A channel's log keeps each tick for every reader
  (`it_keeps_a_channels_ticks_for_every_reader`).

So named channels are used today at the boundary with the host and
other consumers, not in notebooks. A `!` fact is local and lives one
round inside the dispatch; it does not give an outside end. **Open:**
whether `:r!` written `:in channel:<name>` stays the spelling of a
message to an outside consumer, or that boundary gets its own form.
**Recommendation (agent's opinion):** keep named channels as the
host boundary, written explicitly; `!` without a layer is the loopback.

**Added 2026-12-13.** The maintainer: "We have those mostly so that you
could have separate channels on the rust end to react to, but
potentially those could be reframed as same channel but filters you can
react to. Although one nice thing about current version is that
asserting onto :channel is implicitly loopback meaning there is
external effect that asserts it back on the :channel so you can read
back, react. If we settle on same channel we'd have to come up with
some other way to denote this".

**The coordinator's recommendation, to confirm:** `(s :r! v)` alone is
the loopback. A send for a particular outside consumer names it with
the trailing layer a fact already takes, `(s :r! v :in channel:view)`.
One channel with host-side filters is a later option: it changes the
host API, and is outside this topic.

Whether a trailing `:in channel:<name>` on a written fact is accepted
today (facts, checked 2026-12-13):

- **The notation accepts it.** Resolve takes a constant layer on a
  fact, read or written, when its name is under `memory:`, `session:`
  or `channel:`, and refuses any other with `Error::UnknownLayer`
  (`rust/dialog-notation/src/phase/resolve.rs`, `placed`, lines 590 to
  606; `rust/dialog-notation/src/primitive.rs`, `LAYER_SCHEMES` and
  `is_layer`, lines 108 to 117). So `:in channel:view` passes resolve.
- **The engine lands it** through a stack: a write into a named channel
  creates it (NI §2 L0), and what a dispatch writes into one, directly
  or through a rule's head, lands on its outside end
  (`stack.rs` `it_lands_what_a_dispatch_wrote_into_a_channel_on_its_outside_end`).
  On a bare branch it is refused, `UnboundLayer`, when the commit
  stages it, and set aside when a rule derives it (NI §2 L0,
  `layer_names_tests.rs` `it_refuses_a_named_layer_on_a_branch_without_a_stack`).
- **Not pinned by a notation test.** No test or fixture in
  `rust/dialog-notation` writes `:in channel:<name>`; the nearest is a
  core-form write into `session:notes` (`tests/layers.rs`, around line
  445). Also not checked: whether a send with no subject keeps a
  trailing `:in` through the prelude's `:send` rules, which rewrite it
  into `(?invocation ?relation …)`. Today a command's layer is set on
  its declaration instead, `(command (:todo/create {…} :in layer)
  attribute)` (`phase/expand.rs`, the module table, line 13).

So the recommended spelling is accepted by resolve and runs on a stack,
but a test should pin it, a subjectless send included, before it is
relied on.

## Q20. Can an effect be held where only this machine reacts?

*2026-12-14: open on how an audience is said, by a field or by the layer an effect is held in. The sub-question below about what a pull brings into the primary is set aside by the coordinator as not relevant to the direction.*

*Scope, 2026-12-13:* the main rule for who reacts is the maintainer's,
"! assertion is command so it isn't retained hence does not replicate
and therefor other peers can't react" (Q16). This question is only
about the retained case: an option for keeping a reaction to a
replicated fact on one machine.

New 2026-12-13, from "Who reacts". Facts: rules, deductive and
inductive, run from `session:`, `session:<name>` and the memory layers
(NI §2, L0, "Where rules run from", the maintainer's call of
2026-12-13; `stack/rule_layers_tests.rs`
`it_runs_an_inductive_rule_from_session_and_memory_layers_alone`;
`layer_names_tests.rs` `it_fires_an_inductive_rule_written_into_a_session_layer`).
A session layer is the stack's own, in memory, and `Stack::sync` moves
the primary and the trees it points at, not session layers (`stack.rs`
module comment). So an effect held in a session layer fires on this
stack alone, for as long as its session store lives.

**Unknown, not established here:** whether such an effect fires on what
a pull brings into the primary (NI says a peer's rule that a pull brings
into a durable layer "is not run over what the pull brought, which the
primary's lag catch-up covers for the primary alone", and says nothing
of a rule held in a session layer), and whether a session layer is
the spelling to recommend for "only I react", or a field naming the
recipient is. A test of a session-held effect over a pulled fact
decides the first.

## Q21. Must an effect's trigger be one relation?

*2026-12-14: the maintainer reopened it in (b), "perhaps no ?", then "giving a state a name isn't actually a bad idea". Recorded as: a head is required (coordinator's reading, to confirm), Q25.*

**Decided by the maintainer, 2026-12-13:** "I'm ok requiring that you
have to define concept to describe a circumstance". An effect has one
relation in its head as its trigger; further conditions are premises in
its body; a circumstance of several conditions is named as a concept.
(First answered the same day by the coordinator's reading of
"principled even if sometimes inconvenient"; he confirmed it.) That is
the first option below, which was also the agent's recommendation.

New 2026-12-13. The queue's effect has one condition in its head, a
concept naming the circumstance:

```clj
(concept (?job :job/pending {})
  (?job :job/requested ?kind)
  (unless (?job :job/done _)))
(effect (?job :job/pending {})
  (?job :job/done! true))
```

The maintainer: "promoting just one to a head seems kind of odd … maybe
point you're making is you should have a concept to define that
circumstance and then it can fit an effect framing. Which does sound
principled even if sometimes inconvenient."

- *One relation in the head.* A circumstance of several conditions is a
  concept, named, queryable and reused. The trigger is known at the
  check and is what `dialog.rule/on` indexes. Inconvenient for a
  one-off.
- *Several conditions.* `(effect [(?job :job/requested ?kind) (unless
  (?job :job/done _))] …)`, or the head's relation plus premises in the
  body, as today's `induce` has. Shorter; the circumstance has no name.

Note that the body already reads state, so "one relation in the head"
still lets the body narrow it; the question is only what the trigger is.
**Recommendation (agent's opinion):** one relation, a concept where the
circumstance has several conditions, as he called principled.

## Q22. Is a `!` on a relation with neither a claim nor an effect refused?

*Superseded 2026-12-14: with `!` no rule of the language, there is nothing to refuse.*

**Narrowed 2026-12-13, after Q18's remaining part.** Every relation
asserted with `!` is declared by a claim (the maintainer: "I think it
needs a claim"), so every `!` mention has a claim or names an
undeclared relation, which the check refuses as it does today. A
declared relation with no effect yet stays accepted: its effects may
live in another document or arrive from a peer (decomposition). What
remains is a `!` on a concept's relation, `(?todo :todo/status! {:done
true})` where `:todo/status` is a concept: a concept has no claim to
assert, and it holds while its conditions do.

**Recommendation (coordinator, to confirm):** refused at the check, with
a specific error saying a concept is derived and has no claim to
assert, naming the claims it reads as where a write goes. The text below
predates this narrowing.

New 2026-12-13, after Q18's core. Example: `(?todo :todo/archive! {})`
in a handler, where nothing claims `:todo/archive` and no effect is
triggered by it. The assertion holds one round; nothing persists it and
nothing reacts to it.

- *Refused at the check* (coordinator recommendation, to confirm): an
  assertion nothing reacts to is refused with a specific error naming
  both remedies, a claim or an effect. Under "what is accepted runs",
  an accepted assertion that can do nothing is the typo case.
- *Accepted and inert*, as a send of a cause with no effect is today
  (migration step 5 keeps "no rule reads this command" a warning,
  since the effects may live in another document or arrive from a
  peer).

The two pull against each other on decomposition, which is a
requirement: a cause declared in one document and its effect in
another. So "has an effect" would be judged over the branch's stored
effects as well as the document's, and a relation whose payload is
declared (Q18's declaring form) but has no effect yet would count as
declared. The refusal then catches a relation with no claim, no
declaration and no effect. Also open here: what a `!` on a concept's
relation does, since a concept has no claim and its relation is
derived.

**Recommendation (coordinator, to confirm):** refuse at the check.

## Q23. Is `(_ :dialog.effect! ?effect)` an installation or a read?

**Closed 2026-12-14 by the maintainer:** "Well it was a gesture at
however we store those, I could not recall exactly how we store rules by
my point was we would want to find it by head signature and than narrow
down by name metadata". So `(_ :dialog.effect! ?effect)`, `effect/match`
and `dialog.meta/name` were not a proposed form. The requirement is that
an effect is found by its head signature, then narrowed by its name.
What is stored for that is Q26; the name is Q24. The text below
predates the answer.

New 2026-12-14. Put to the maintainer by the coordinator; not yet
answered. In his sketch (a):

```clj
(_ :dialog.effect! ?effect)
(?effect
    effect/match '(?todo :todo/toggle! {})
    dialog.meta/name :audit/log-toggle)
```

- *An installation.* The two forms assert an effect as data: an entity
  that is an effect, its trigger and its name. `effect` the macro would
  then write these facts, and a document or a peer could write them
  directly.
- *A read.* The two forms are premises that find installed effects, by
  trigger and by name, so that a retraction can select them: his
  framing, "a way to express what to retract clearly".

Agent's reading: the second fits the sentence that introduces it, and
the first is what the stored facts would be in either case; both need
an effect stored as an entity with its name and trigger. No
recommendation until he answers.

## Q24. How `:name` is written after the head

**Closed 2026-12-14 by the maintainer's rule:** "Ok this is frustrating
that we still have not captured this and I have to repeat this once
more but idea is that :foo and other keywords on forms meant to be
relations asserted on the form itself so effect entity will get :name
relation and non name-spaced relations are meant to be reserved for
builtin's only. It might be a good idea to do the same for macros, which
works out for things like view/html as not being part of the core."
This is requirement R40 (`design/notation-requirements.md` on branch
`origin/docs/notation-requirements`). The rule:

- a keyword written on a form is a relation asserted on the form's own
  entity;
- `:name` is a built-in, un-namespaced relation on the effect's entity;
- an application's or a library's metadata on a form is namespaced.

So an effect is written:

```clj
(effect (?todo :todo/toggle {}) :name :app.todo/flip-status
  (?todo :todo/status ?s)
  (?s boolean/not ?next)
  (assert (?todo :todo/status ?next)))
```

`dialog.meta/name` in his sketch was not a spelling an author writes
(Q23), and this note no longer proposes it as one. Which attribute
stores `:name` internally (`dialog.rule/name`, as E wrote, or another)
is an implementation matter, not the author's. The text below predates
the answer.

New 2026-12-14. His sketch writes the name as an attribute after the
head, `(effect (?todo :todo/toggle! {}) :name :app.todo/flip-status
…)`, which is how a definition's attribute is written today: "a keyword
and a value written right after the head, `:name :grocery/flip`" (fact,
`phase/expand.rs`, module doc). The same sketch stores it as
`dialog.meta/name`, where approach E wrote `dialog.rule/name`.

Open: whether `:name` after the head is the spelling (the
coordinator's example uses it), and which attribute stores it,
`dialog.meta/name` (his sketch) or a rule-specific one. **Recommendation
(agent's opinion):** `:name` after the head, as every definition's
attribute is written today; the stored attribute is his to pick.

## Q25. Must an effect have a head?

**Decided for now by the maintainer, 2026-12-14:** "I think for now lets
say it does because that is how we can revoke them." An effect has a
head. The text below predates the answer.

New 2026-12-14. The maintainer, (b): "Aah good point perhaps no ?
Although we kind of said that giving a state a name isn't actually a bad
idea". Recorded as: a head is required (the coordinator's reading, to
confirm), one relation as the trigger, which keeps Q21's decision.

- *Head required.* The trigger is known at the check and stored as the
  effect's trigger (Q26); a circumstance of several conditions is a
  concept, named and reused.
- *No head.* An effect of premises alone, which is today's `induce`
  written out; nothing would name what it reacts to, so it is not
  found by trigger.

## Q26. How an effect's trigger is stored

**Restated 2026-12-14 after Q23's answer.** The requirement (the
maintainer): an effect is found "by head signature and than narrow down
by name metadata". So what is stored must let a query find the effects
whose head has a given signature.

How a rule's trigger is stored today (fact):

- `dialog.rule/on` holds "one claim per attribute an inductive rule's
  premises read, valued `on:<domain>/<name>`"
  (`rust/dialog-query/src/rule/statement.rs`, `on_attr`, lines 53 to
  57). `on_entities` (lines 254 to 262) files a rule under every
  attribute any premise reads, `when` and `unless` alike.
- `dialog.rule/induces` holds one entry per relation the rule's writes
  assert or retract (`induces_entities`, the same file).
- An `effect` expands to an `induce` with its head among its premises
  (the direction), so its head's relation is one of its `dialog.rule/on`
  entries, beside every relation its body reads.

So `dialog.rule/on` is not enough to find effects by head (agent's
reading of the facts): it does not say which premise was the head, so a
query for "effects on `:todo/toggle`" also finds every effect that
merely reads it in its body; and it is keyed by attribute alone, not
the head's shape. Something must mark the head: a fact of the effect's
entity naming its trigger.

**The coordinator's recommendation, to confirm:** store the head's
relation as that fact, `effect/on`, not a quoted pattern, because two
patterns that differ only in a variable's name would not compare equal,
and the dispatch index already keys on the attribute.

Does "signature" need more than the relation's name? Agent's reading:
the relation, resolved, and nothing of the head's variables. A claim is
identified by its name and its value's type, and two claims of one name
and different types are both kept (fact, `phase/claim.rs` module doc,
the maintainer's call of 2026-12-06); a head resolves to one of them.
Storing the attribute the head resolves to (its `:the`) rather than the
short name keeps that distinction, if two such claims have distinct
attributes; whether they always do was not checked here. A head's
subject or payload pattern (`?todo`, `{}`) is not part of the signature
on this reading: it is the effect's to bind, and two effects on one
relation with different patterns are both effects of that relation
(the union). Whether he means the payload's shape too is his to say.

The text below predates the restatement.

New 2026-12-14. His sketch stores a quoted pattern, `effect/match
'(?todo :todo/toggle! {})`. **The coordinator recommends**, to confirm,
storing the relation's name, `effect/on`: two patterns that differ only
in a variable's name, `'(?todo :todo/toggle {})` and `'(?t :todo/toggle
{})`, would not compare equal, so a retraction found by trigger would
miss one; and the dispatch index already keys on the attribute (fact,
`dialog.rule/on`, `induce.rs` module doc, lines 9 to 13).

## Q27. How a claim in the channel is written

**Open. The maintainer, 2026-12-14:** "Yeah I'm not sure what the right
spelling for this should be if I'm honest elsewhere :in is in the head
and meant to be parameter for the entity, but in here there is no
entity so that does not exactly feel right".

**The coordinator's recommendation, to confirm:**
`(claim (:todo/toggle {}) :in :channel)`. Reasoning: by R40 a keyword
*after* the head is a relation asserted on the form itself, so `:in
:channel` there says of the claim that it lives in the channel, while
`:in` *inside* a fact's head stays a parameter of that fact. Under his
rule the two positions already mean different things.

**The alternative he may prefer:** a different built-in, un-namespaced
keyword for a claim's layer, after the head, so it cannot be confused
with a fact's `:in`, for example `(claim (:todo/toggle {}) :layer
:channel)` (the word is illustrative, not proposed by anyone).

A fact that bears on it: today a claim's layer may already end its head,
`(claim (:grocery/done boolean :in :memory) :demo.grocery/done)`
(`phase/claim.rs`, module doc and lines 544 to 558), the position he
reads as a parameter for an entity. Both spellings above put a claim's
layer after its head; whether the in-head form stays accepted is part
of this question.

New 2026-12-14, the agent's, from the code. The direction's example is
`(claim (:todo/toggle {}) :in :channel)`. Facts about today:

- a written claim must say its attribute after its head; a claim of the
  head alone, or of the head followed by `:in :channel`, is refused as
  no claim (`phase/claim.rs`, `declared`, around line 532);
- a claim's layer may end its head, `(claim (:todo/toggle {} :in
  :channel) :app.todo/toggle)`, or sit in its map (the same file, the
  module doc and lines 544 to 558);
- `command`'s claim says `:cardinality :many`, and a claim a document
  writes with `:cardinality :many` and no star is refused
  (`Claim::unstarred_many`, named in the doc comment above `declared`);
- a concept's own claim, where no claim declares the name, gets an
  inferred attribute under `concept.` (`Claim::inferred`, line 864;
  `INFERRED`, line 367), which today trims a trailing `!`.

So the example needs two changes, or the author writes more:

- *The attribute.* Inferred, as a concept's is, when a claim in the
  channel names none; or required, as today.
- *The cardinality.* Many by the layer, as `command`'s claim is; or one,
  as any claim with no star, so two instants of one relation and one
  subject in a round supersede each other.

**Recommendation (agent's opinion):** accept `:in :channel` after the
head; infer the attribute when none is said; a claim in the channel is
many by its layer, as `command`'s is, so the port changes nothing that
runs.
