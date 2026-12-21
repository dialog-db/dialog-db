# C4 dormancy: decisions

R61 says: "revoking the trigger's claim makes its effects dormant
(stopped, reported, woken if the claim is asserted again)". OQ7 decided
it "as per rec" (`questions.md` Q9 on `design/updates`: dormant, not
deleted). C5-1's amendment of D2 says declarations are not written when
a rule is installed. Only `Transaction::declare` and the C5-4 upgrade
write them. So most attributes have no stored declaration today, and "no
declaration" cannot mean dormant.

Each call below gives what was taken, why, and the prior art. Calls
marked "to confirm" are the maintainer's to settle. The coordinator
accepted all eleven after review 1, which then asked for the fixes
recorded under calls 2, 4, 5, 6 and 8 ("Amended after review 1").

## 1. Dormant means revoked, and a revoke writes a revocation

A revoke writes `dialog.attribute/revoked` on the attribute's entity
(`the:<reference>`), valued with the identifier as text, the same text
`dialog.attribute/identifier` holds. At the same time it withdraws the
declaration facts held there. A missing declaration never makes an
effect dormant.

The other ways of telling "revoked" from "never declared" were weighed
and set aside:

- **Retraction facts.** The tree drops a retracted entry and leaves no
  tombstone a read can find, so "declared, then retracted" leaves the
  same tree as "never declared".
- **Revision history.** It would have to be walked at dispatch, at a
  cost that grows with history. A pull with minimal ranges does not
  carry the whole history, so two replicas holding the same facts could
  disagree.
- **A tombstone the revoke writes.** Taken. It is one fact, synced like
  any other, and it reads the same on every replica.

A claim that was never stored can still be revoked. Under D2's
amendment nearly every claim is unstored, so a revoke that needed a
stored declaration first would do nothing for nearly every claim. That
would be accepted and not run. What makes a claim revoked is the
revocation fact, written by an explicit act, never the absence of a
fact.

Prior art: Postgres `ALTER TABLE … DISABLE TRIGGER` stores the disabled
state on the trigger's catalog row, a flag set by an explicit statement
and not inferred from anything missing.

## 2. Three states per identifier; a standing declaration wins

Each identifier is in one of three states:

- **declared**: a declaration under it decodes;
- **revoked**: a revocation names it and no declaration under it stands;
- **neither**: never declared, or withdrawn.

Only "revoked" is dormant.

- `Transaction::revoke` puts an identifier in the revoked state.
- `Transaction::declare` puts it in the declared state.
- `Transaction::undeclare` puts it in the neither state. It withdraws
  the declaration, so the effects fire again, as they do on any
  undeclared attribute. It is a correction ("forget this declaration"),
  not a stop.

Amended after review 1: a revocation is of an identifier, so both
`declare` and `undeclare` withdraw every `dialog.attribute/revoked`
naming the identifier, on whichever entity it is held, as dispatch
counts it. Before, they withdrew only the one on the attribute's own
entity. So revoking one type, declaring another and withdrawing that
left the effect asleep, and a peer's revocation on another entity could
be lifted only by a standing declaration.

Within one transaction, last wins per attribute entity. A `revoke` of
one type beside a `declare` of another keeps both: the revocation on
its entity, the declaration on the other. The declaration standing
keeps the effect awake, and the revocation stays listed until a later
declaration or withdrawal under the identifier lifts it.

A revocation held on an entity that is not the identifier's own
attribute entity (`id:stray`, or another attribute's) is honoured, not
set aside as misplaced. A peer's revoke is a revoke, and the identifier
the fact names is what dormancy is about (call 3). Setting it aside
would let a peer's revoke written in an older or another
implementation's shape go unseen as a revoke while still being held.
It is listed with its entity in `Revoked::revocations`, so it is
visible, and dispatch, `dialog.rule/dormant` and `revoked()` all count
it.

When a revocation and a decodable declaration both stand, the
identifier counts as declared. This happens when two writers revoke and
reassert at once and both facts survive the merge. Each replica decides
from the facts it holds, so every replica holding the same facts
agrees. This also follows R61's "woken if the claim is asserted again":
an assertion that arrived wakes the effect.

This is the add-wins rule of an observed-remove set (OR-Set): when an
add and a concurrent remove of one element meet, the add wins, because
the remove removes only what it observed (Shapiro, Preguiça, Baquero and
Zawirski, "A comprehensive study of Convergent and Commutative
Replicated Data Types", INRIA RR-7506, 2011). Here the declaration is
the add and the revocation the remove.

## 3. Dormancy is per identifier (to confirm)

An effect stores only its trigger's identifier (`dialog.rule/trigger`,
R61, #1140). Dormancy is therefore decided per identifier, not per
attribute (identifier, type and cardinality).

Suppose two claims share one identifier with two types, one revoked and
one declared. The effects stay live, because a claim under that
identifier is in force. The other reading would put the effects to
sleep as soon as any claim under the identifier is revoked. That
reading cannot be built without storing the trigger's type, and storing
it would move every effect's identity.

## 4. Computed at dispatch, never a marker on the rule

Commit-time induction computes dormancy as it loads a candidate rule.
It reads the primary the commit builds on, with the declarations,
revocations and withdrawals the commit itself writes laid over it. It
is never stored on the rule.

This follows the coordinator's leaning, and the facts support it:

- **A marker can drift from the facts.** A marker on each rule
  (`dialog.rule/dormant` written at revoke time) would need rewriting
  whenever a revocation or a declaration arrives from a peer, and
  whenever a rule arrives after its trigger was revoked. Rules and
  revocations reach a replica in any order, so every pull would need a
  repair pass. A computed state cannot drift, and every replica agrees
  on it.
- **It is cheap.** A rule with no trigger, which is every rule but an
  effect, costs one `Option` test. For an effect, the identifiers the
  committed revocations name are scanned once per head and kept in the
  rule cache, beside the trigger footprint. Like the footprint, the set
  is carried to the new head over every commit that declares, withdraws
  and revokes nothing, so a branch with no revocation pays a set lookup
  per distinct trigger per induction and no tree probe. The precise
  probe and the declarations under the identifier are read only when a
  revocation names it.

  Amended after review 1, which measured the first version, with one
  value-index probe per trigger per induction, at about 1% of a commit
  firing four effects.

  Amended after review 2. The cached set is a superset filter, not an
  exact set. A commit carries the same set to the head it mints, with
  the identifiers it revokes added; a declaration or a withdrawal
  removes nothing from it. That is safe because dispatch confirms an
  identifier the set holds with the exact probe before it calls an
  effect dormant. Only a head no commit reached (a pull, a merge, an
  open) is scanned, once, and that scan reads the current facts, so it
  also prunes. Before this, every commit that declared, withdrew or
  revoked rescanned every revocation the branch held, which a peer
  could inflate at will (review 2 measured about 2.4 µs per revocation
  held, per declaring commit). The set is read once per induction, and
  where it is empty and the commit revokes nothing, an effect costs one
  test, with no verdict recorded. Where it is not, a trigger the set
  does not hold as written, and the commit does not revoke, is passed
  with one lookup and no reading of its spelling. A test counts the scans: after the
  pull of 500 revocations, the pulled head is scanned once, and no
  declaring, withdrawing or revoking commit scans again.
- **A revoke in the triggering commit counts.** A revoke staged in the
  same transaction as the trigger's write stops that commit's firing, as
  a rule retracted in its triggering commit does not fire. A declaration
  staged with the write lets it fire.

Lazy computation (marking at read time) was not needed: the dispatch
computation is already lazy, run per candidate and memoized.

Prior art: quarantine and `dialog.rule/invalid` are computed from the
rules a branch holds, never stored (C5-2 notes; `statement.rs`).

## 5. Reported as `dialog.rule/dormant`, beside quarantine

`dialog.rule/dormant` is answered by the branch and never stored, like
`dialog.rule/quarantined`, `dialog.rule/invalid` and `dialog.rule/error`.
Each row is one effect the layers hold whose trigger is revoked: the
rule's entity, valued with the trigger as a symbol. A rule is told by
its decoded body, never by the `dialog.rule/trigger` index fact beside
it, which a peer may have written (#1140's call 7).

A dormant effect is not an error. It is the state its author's revoke
asked for, so it is not answered under `dialog.rule/error`.

`BranchAttributes::revoked()` lists the identifiers that are revoked,
every revocation that names an identifier with the entity holding it
(call 2), and each revocation set aside with why (see call 10).

The Rust `Transaction::revoke` returns the transaction, as `declare`
does, so what a revoke put to sleep is read from `dialog.rule/dormant`
after the commit. The notation report (a `Did` listing the effects made
dormant) belongs with the notation spelling (call 8).

## 6. Waking does not replay what an induction saw asleep

A woken effect fires on what is written from the commit that wakes it.
A fact that an induction saw while the effect slept never fires.

This follows R61's "stopped", the coordinator's leaning, and Postgres:
a row changed while `DISABLE TRIGGER` is in force never fires the
trigger after `ENABLE`. A revoke means stopped, not paused with a
backlog. Replaying would also make a wake write an unbounded amount of
work at a time its author cannot see.

It falls out of the engine without special handling:

- A wake writes no rule fact, so the effect is not "installed" again,
  and the installing instant's full evaluation over current state does
  not run.
- Declaration writes are not induction stimulus (`induction_ignores`).

Amended after review 1, and narrowed: the rule is about what an
induction has seen, not about when a fact was written. A fact that
arrived by pull and that no induction has seen when the effect wakes
fires at the next induction. That may be the waking commit itself,
which catches up the pull's lag with its declaration applied.

The review weighed patching the waking commit so that it judges the lag
by the committed state. That would cover the waking commit only: lag
left un-induced past it would fire at any later commit anyway, and the
semantics would be mixed. The narrowed rule is the honest one. It is
consistent with each replica inducing at its own commits, and the
one-pull case falls under it: a pull bringing both a trigger fact and
the reassertion fires the fact at the next induction, though on the
peer that wrote them it may not have fired. Both halves are pinned by
tests on both providers: a pulled fact induced (`Branch::induce`)
before the wake never fires, and one not yet induced fires at the wake.

The mirror holds and is pinned the same way (review 2): a fact pulled
while the effect was awake, and not yet induced when a local revoke
commits, never fires. The revoking commit's induction catches up the
lag with the revocation applied, and so sees the fact asleep.

## 6b. A trigger and a revocation are read one way (review 2)

`labeled()` checks that a trigger parses as a relation, and
`revocation()` reads a revocation's value only where it names an
identifier spelled exactly as written. If dispatch compared the raw
trigger text while the report read revocations through `revocation()`,
a peer's body with a trigger spelled in a way `revocation()` refuses,
next to a revocation spelled the same way, could sleep at dispatch and
go unreported.

This release labels no such trigger: a trigger must equal the `on:`
entity of a premise's attribute, which is spelled canonically. A peer's
body could still hold one, though, so this is closed by construction
rather than argued. Dispatch and `dialog.rule/dormant` both read a
trigger through `trigger_identifier`, which is `revocation()` applied
to the trigger's text. A trigger it reads no identifier from is never
revoked on either side, and an identifier it reads is the exact text a
revocation must hold. A unit test checks that the two readings agree on
canonical, collection, padded, upper-case, malformed and reserved
spellings.

## 7. No identity moves

Revoking and waking write only `dialog.attribute/*` facts on the
attribute's entity. No `dialog.rule/*` fact is written, retracted or
rewritten, and a rule's identity is the hash of its body, which does not
change. The test asserts that `this()`, the stored body and
`dialog.rule/trigger` are unchanged across a revoke and a wake.

## 8. The notation spelling is a follow-up; this PR tests through the Rust API

No spelling for revoking a claim exists. The smallest one consistent
with Q7's call (revoking by retracting the form as written, no new word)
and with #1140's call 8 (the revoke word is `dialog.n.revoke`, named
through `dialog_query::notation`) would be:

```clj
(retract (claim (:todo/toggle {:item entity}) :app.todo/toggle))
```

It would expand to `(dialog.n.revoke :app.todo/toggle)`, with one
operand for a claim and two for an effect, routed to
`Transaction::revoke`, with a `Did` listing the effects made dormant.

It is left for a follow-up because the other half does not exist in the
notation. A document's `claim` writes no declaration today: the notation
calls no `Transaction::declare`, and D2's amendment kept writes off rule
install. A notation revoke without a notation reassert would accept a
document whose effects no document can wake. That is a trap, the
opposite of "what is accepted runs".

Waking from a document needs a call on whether an applied `claim`
writes its declaration, at one read per claim per apply. That call
belongs with C5-4. My recommendation: an applied `claim` declares (a
claim held exactly writes nothing), and `(retract (claim …))` revokes,
both in one PR after C5-4 (to confirm).

A question for when the spelling lands (review 1): in the notation,
"revoke" already means deleting an effect (#1140, `(retract (effect …))`
takes the rule away). A one-operand `dialog.n.revoke` that suspends
rather than deletes would give one word two meanings. Whether a claim's
revoke takes another primitive word, or whether the two are reconciled
some other way, is to settle then.

Until then, dormancy is built and tested through `Transaction::revoke`,
`Transaction::declare` and `Transaction::undeclare`.

## 9. What is refused, and what is accepted

Refused before anything is written:

- An application's write of `dialog.attribute/revoked` is refused at
  the commit (`DialogCorpusError::ReservedRelation`), like every
  `dialog.` name.
- A revoke of an attribute under `dialog.` is refused when it is staged
  (`DeclarationError::Reserved`).

Accepted:

- An effect whose trigger is revoked is accepted and installed dormant.
  It is reported under `dialog.rule/dormant`, and a declaration wakes
  it. Refusing it would need the branch's state at check time, and a
  peer can revoke after the effect is installed anyway. Dormancy is the
  decided, reported state the revoke asked for, not a failure that
  shows up later.

## 10. A peer's dormancy data is tolerated and reported

This follows "data never breaks a working system":

- A revocation that does not name an identifier revokes nothing. That
  covers a value that is not text, text naming no relation, text that
  is not the identifier's own spelling, and an identifier under
  `dialog.`. Each is set aside with its reason in
  `Revoked::set_aside`.
- A declaration under the identifier that does not decode declares
  nothing, as a read of declarations treats it, so it does not wake the
  effect.
- A peer's revocation or reassertion takes effect at the replica's next
  inducing instant after the pull. An effect that arrives after the
  revocation is dormant as it arrives.
- Nothing panics or loops. The branch opens, commits and reads, and
  rules with no trigger answer as before.
- Revocations in a durable layer are not read: declarations live in the
  primary, which is what a stack's commit reads.

Tested by writing the bad data through `arrive` into a remote branch
and pulling it, on the volatile and filesystem providers.

## 11. Compatibility

- **Older releases.** An older release holds no revocation. Given one
  through sync, it ignores it, as it ignores any `dialog.` name it does
  not read: C5-1's declaration reader looks only at `ATTRIBUTE_STORAGE`.
  An older release does not know dormancy, so it fires the effect. That
  is the tolerated divergence of R2, the same as for any newer rule
  feature.
- **On upgrade.** Nothing is rewritten.
- **Identities.** No rule's identity moves.
