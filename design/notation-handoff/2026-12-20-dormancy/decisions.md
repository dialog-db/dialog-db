# C4 dormancy: decisions

R61 says: "revoking the trigger's claim makes its effects dormant
(stopped, reported, woken if the claim is asserted again)". OQ7 decided
it "as per rec" (`questions.md` Q9 on `design/updates`: dormant, not
deleted). C5-1's amendment of D2 says declarations are not written when
a rule is installed. Only `Transaction::declare` and the C5-4 upgrade
write them. So most attributes have no stored declaration today, and "no
declaration" cannot mean dormant.

Each call below gives what was taken, why, and the prior art. Calls
marked "to confirm" are the maintainer's to settle.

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
- `Transaction::declare` puts it in the declared state. It also
  withdraws any revocation on that entity, because a declaration's
  entity holds exactly the declaration.
- `Transaction::undeclare` puts it in the neither state. It withdraws
  the declaration and the revocation, so the effects fire again, as they
  do on any undeclared attribute. It is a correction ("forget this
  declaration"), not a stop.

When a revocation and a decodable declaration both stand, the
identifier counts as declared. This happens when two writers revoke and
reassert at once and both facts survive the merge. Each replica decides
from the facts it holds, so every replica holding the same facts
agrees. This also follows R61's "woken if the claim is asserted again":
an assertion that arrived wakes the effect.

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
  effect, costs one `Option` test. An effect costs one probe of the
  value index (`dialog.attribute/revoked` = its identifier) per distinct
  trigger per induction, remembered for the induction's rounds. The
  declarations under the identifier are read only when a revocation
  names it.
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
and each revocation set aside with why (see call 10).

The Rust `Transaction::revoke` returns the transaction, as `declare`
does, so what a revoke put to sleep is read from `dialog.rule/dormant`
after the commit. The notation report (a `Did` listing the effects made
dormant) belongs with the notation spelling (call 8).

## 6. Waking does not replay

A woken effect fires on what is written from the commit that wakes it.
Facts written while it slept do not fire.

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

To confirm: suppose a pull brings both a trigger fact and the
reassertion. The replica induces the pull at its next inducing instant,
when the trigger is live, so the fact fires there. On the peer that
wrote them, it may not have. This is the existing property that each
replica induces at its own instants, not a new one.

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
