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
//! effects sleep.
//!
//! What it costs: a rule with no trigger, every rule but an effect, is
//! not looked at. An induction reads, once, a superset of the identifiers
//! the branch holds revoked from the rule cache (scanned only at a head no
//! commit reached; a commit carries it, see `carry_revocations`). Where
//! it is empty and the commit revokes nothing, nearly always, an effect
//! costs a test of that. Only a trigger the set holds is probed exactly,
//! once an induction.
//!
//! A trigger and a revocation are compared by one spelling on both sides:
//! [`trigger_identifier`] reads a trigger as [`revocation`] reads a
//! revocation's value, so `dialog.rule/dormant`, which reads both through
//! these, and dispatch agree on every effect. A trigger [`revocation`]
//! would not read as an identifier (none this release labels; a peer's
//! body could hold one) is never revoked, so it never sleeps unreported.
//!
//! [`trigger_identifier`]: dialog_query::attribute::declaration::trigger_identifier
//! [`revocation`]: dialog_query::attribute::declaration::revocation

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use dialog_corpus::tree::ATTRIBUTE_STORAGE;
use dialog_corpus::{Selector, Value};
use dialog_query::InductiveRule;
use dialog_query::attribute::Declaration;
use dialog_query::attribute::declaration::{identifier_attr, revoked_attr, trigger_identifier};

use super::{RuleEnv, committed};
use crate::CommitError;
use crate::repository::branch::attributes::Declarations;
use crate::repository::source::View;

/// Which effects of an induction sleep: what the branch holds revoked,
/// read once, and each trigger's verdict, read once, over the primary the
/// commit builds on and the declarations the commit writes.
pub(super) struct Dormancy<'d> {
    /// The declarations, withdrawals and revocations the commit writes:
    /// what it asks of an attribute replaces what the branch holds.
    pending: &'d Declarations,
    /// A superset of the identifiers the branch holds revoked, once read;
    /// `None` until an effect is dispatched.
    held: Option<Arc<BTreeSet<String>>>,
    /// Whether nothing can sleep in this induction: the branch holds no
    /// revocation and the commit revokes nothing. Read with `held`.
    quiet: bool,
    /// Each trigger read so far, and whether it sleeps.
    verdicts: HashMap<String, bool>,
}

impl<'d> Dormancy<'d> {
    /// The dormancy of an induction whose commit writes `pending`.
    pub(super) fn new(pending: &'d Declarations) -> Self {
        Dormancy {
            pending,
            held: None,
            quiet: false,
            verdicts: HashMap::new(),
        }
    }

    /// Whether `rule` is dormant: an effect with a trigger that is revoked
    /// over `view`, the primary the commit builds on, and what the commit
    /// writes. One that needs two commands is, where either is revoked
    /// ([`InductiveRule::triggers`]). A rule with no trigger never is, and
    /// costs nothing here.
    pub(super) async fn sleeps<Env: RuleEnv>(
        &mut self,
        rule: &InductiveRule,
        view: &View<'_>,
        env: &Env,
    ) -> Result<bool, CommitError> {
        if rule.label().trigger.is_none() {
            return Ok(false);
        }
        let held = match &self.held {
            Some(held) => held.clone(),
            None => {
                let held = revocations(view, env).await?;
                self.quiet = held.is_empty() && self.pending.revoked().next().is_none();
                self.held = Some(held.clone());
                held
            }
        };
        if self.quiet {
            return Ok(false);
        }
        for trigger in rule.triggers() {
            if self.revokes(trigger, &held, view, env).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether `trigger` is revoked, read once an induction.
    async fn revokes<Env: RuleEnv>(
        &mut self,
        trigger: &str,
        held: &BTreeSet<String>,
        view: &View<'_>,
        env: &Env,
    ) -> Result<bool, CommitError> {
        // An identifier `trigger_identifier` reads is spelled as the
        // trigger is, so a trigger neither held nor revoked by this commit
        // as written is not revoked, and costs no reading.
        if !held.contains(trigger) && !self.pending.revoked().any(|at| at == trigger) {
            return Ok(false);
        }
        if let Some(verdict) = self.verdicts.get(trigger) {
            return Ok(*verdict);
        }
        let verdict = match trigger_identifier(trigger) {
            Some(identifier) => revoked(view, self.pending, held, &identifier, env).await?,
            None => false,
        };
        self.verdicts.insert(trigger.to_string(), verdict);
        Ok(verdict)
    }
}

/// Whether `identifier` is revoked: a revocation names it, on whichever
/// entity, and no declaration under it stands, over `view` with
/// `pending`, what the commit writes, laid over it, and `held`, a
/// superset of the identifiers `view` holds revoked. A revocation and a
/// declaration both standing (two writers, one revoking and one
/// declaring the claim at once) leave it declared: a declaration standing
/// is a claim in force.
async fn revoked<Env: RuleEnv>(
    view: &View<'_>,
    pending: &Declarations,
    held: &BTreeSet<String>,
    identifier: &str,
    env: &Env,
) -> Result<bool, CommitError> {
    let asked = pending.asks(identifier);
    if asked.declares {
        return Ok(false);
    }
    // A declaration or a withdrawal of an attribute under the identifier
    // withdraws every revocation of it the branch holds. The set is a
    // superset: an identifier it holds is confirmed by the exact probe.
    let marked = asked.revokes
        || (!asked.withdraws
            && held.contains(identifier)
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

/// A superset of the identifiers the revocations committed at `view`'s
/// head name, each as text: from the rule cache where a commit carried it
/// there or the head was scanned before, else scanned once and recorded.
/// The scan reads what the head holds, so it also drops what declarations
/// lifted since the set was last scanned.
pub(super) async fn revocations<Env: RuleEnv>(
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
    #[cfg(test)]
    cache.scanned_revocations();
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
