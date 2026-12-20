//! Dormancy: an effect whose trigger's claim is revoked fires on nothing.
//!
//! An effect is an inductive rule written with a trigger, the attribute
//! its `dialog.rule/trigger` names. It is dormant while its trigger is
//! revoked: a `dialog.attribute/revoked` fact names the identifier
//! ([`Transaction::revoke`](crate::Transaction::revoke)) and no
//! declaration under the identifier stands. An identifier no declaration
//! names and no revocation names is not revoked: a branch stores few
//! declarations, so a missing one says nothing, and the effects on it
//! fire.
//!
//! Dormancy is computed where a rule is dispatched, from the facts the
//! commit builds on and the declarations the commit itself writes, never
//! stored on the rule: a marker could part from the facts it was derived
//! from once a peer's revocation or declaration arrives, and a computed
//! state cannot, so every replica holding the same facts agrees on which
//! effects sleep. A rule with no trigger, which is every rule but an
//! effect, is not looked at, and an effect's trigger is read once an
//! induction.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use dialog_corpus::tree::{ATTRIBUTE_STORAGE, is_reserved};
use dialog_corpus::{Selector, Value};
use dialog_query::InductiveRule;
use dialog_query::attribute::Declaration;
use dialog_query::attribute::declaration::{identifier_attr, revoked_attr};

use super::{RuleEnv, committed};
use crate::CommitError;
use crate::repository::branch::attributes::Declarations;
use crate::repository::source::View;

/// Which effects of an induction sleep: each trigger's verdict, read once
/// over the primary the commit builds on and the declarations the commit
/// writes.
pub(super) struct Dormancy<'d> {
    /// The declarations, withdrawals and revocations the commit writes:
    /// what it asks of an attribute replaces what the branch holds.
    pending: &'d Declarations,
    /// Each trigger read so far, and whether it sleeps.
    verdicts: HashMap<String, bool>,
}

impl<'d> Dormancy<'d> {
    /// The dormancy of an induction whose commit writes `pending`.
    pub(super) fn new(pending: &'d Declarations) -> Self {
        Dormancy {
            pending,
            verdicts: HashMap::new(),
        }
    }

    /// Whether `rule` is dormant: an effect whose trigger is revoked over
    /// `view`, the primary the commit builds on, and what the commit
    /// writes. A rule with no trigger never is, and costs nothing here.
    pub(super) async fn sleeps<Env: RuleEnv>(
        &mut self,
        rule: &InductiveRule,
        view: &View<'_>,
        env: &Env,
    ) -> Result<bool, CommitError> {
        let Some(trigger) = &rule.label().trigger else {
            return Ok(false);
        };
        if let Some(verdict) = self.verdicts.get(trigger) {
            return Ok(*verdict);
        }
        let verdict = revoked(view, self.pending, trigger, env).await?;
        self.verdicts.insert(trigger.clone(), verdict);
        Ok(verdict)
    }
}

/// Whether `identifier` is revoked: a revocation names it, on whichever
/// entity, and no declaration under it stands, over `view` with
/// `pending`, what the commit writes, laid over it. A revocation and a
/// declaration both standing (two writers, one revoking and one
/// declaring the claim at once) leave it declared: a declaration standing
/// is a claim in force.
///
/// The identifiers the committed revocations name are scanned once a head
/// and kept in the rule cache, carried over every commit that writes no
/// declaration, so a branch holding none, nearly every branch, pays no
/// probe here.
async fn revoked<Env: RuleEnv>(
    view: &View<'_>,
    pending: &Declarations,
    identifier: &str,
    env: &Env,
) -> Result<bool, CommitError> {
    // No revocation names an identifier under `dialog.` (see
    // `revocation`): the engine's own attributes are never revoked.
    if is_reserved(identifier) {
        return Ok(false);
    }
    let asked = pending.asks(identifier);
    if asked.declares {
        return Ok(false);
    }
    // A declaration or a withdrawal of an attribute under the identifier
    // withdraws every revocation of it the branch holds.
    let marked = asked.revokes
        || (!asked.withdraws
            && revocations(view, env).await?.contains(identifier)
            && committed(
                view,
                Selector::new()
                    .the(revoked_attr())
                    .is(Value::String(identifier.to_owned())),
                env,
            )
            .await?
            .iter()
            .any(|fact| !pending.touches(&fact.of)));
    if !marked {
        return Ok(false);
    }
    // A declaration a peer wrote is trusted no more than a read of it
    // would trust it: one that does not decode declares nothing.
    let named = Value::String(identifier.to_owned());
    for fact in committed(view, Selector::new().the(identifier_attr()).is(named), env).await? {
        if pending.touches(&fact.of) {
            continue;
        }
        let held = committed(view, Selector::new().of(fact.of.clone()), env).await?;
        let facts = held
            .iter()
            .filter(|held| ATTRIBUTE_STORAGE.contains(&held.the.as_str()))
            .map(|held| (&held.the, &held.is));
        if Declaration::read(&fact.of, facts).is_ok() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The identifiers the revocations committed at `view`'s head name, each
/// as text: from the rule cache when the head was scanned or carried
/// there, else scanned once and recorded.
async fn revocations<Env: RuleEnv>(
    view: &View<'_>,
    env: &Env,
) -> Result<Arc<BTreeSet<String>>, CommitError> {
    let Some(head) = view.revision() else {
        return Ok(Arc::default());
    };
    let cache = view.rule_cache();
    if let Some(revoked) = cache.revocations(head) {
        return Ok(revoked);
    }
    let mut revoked = BTreeSet::new();
    for fact in committed(view, Selector::new().the(revoked_attr()), env).await? {
        if let Value::String(identifier) = fact.is {
            revoked.insert(identifier);
        }
    }
    let revoked = Arc::new(revoked);
    cache.record_revocations(head.clone(), revoked.clone());
    Ok(revoked)
}
