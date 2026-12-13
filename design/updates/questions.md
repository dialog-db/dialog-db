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

## Q3. The cause is a declared `command`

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

## Q5. If `update` is adopted: effects in the body (B) or in the head (C)?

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

`update` is Elm's word for this and the maintainer's. `on` and `handle`
read as event handlers. `when` is a former word, refused in the older
spelling. **Recommendation:** `update`.

## Q7. Revoking one effect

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

## Q8. Does defining an effect again add or replace?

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

## Q9. Revoking the cause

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

## Q13. If F: an effect on a claim reacts in addition to storing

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

Example: `(?task :todo/add {:title ?t})`, with no `!`, in a concept.

- *Refused at the check*: a command holds nothing to read; its effects
  are written as effects.
- *The row of this tick*, as a premise reads a command today: a second
  way to write an effect stays.

**Recommendation:** refused, once `effect` exists; in the transition a
premise on a command keeps today's meaning, so the 50 rules run while
they are ported.

## Q16. If F: an effect on a claim fires on a peer's writes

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
