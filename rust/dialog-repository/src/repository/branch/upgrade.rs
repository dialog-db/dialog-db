//! Re-installing rules an earlier release stored, under the identity
//! this release gives them.
//!
//! The release before canonical rule identities stored a rule under
//! the hash of its encoded bytes. This release reads a rule only under
//! its canonical identity (see [`DeductiveRule::stored_as`]), so a rule
//! stored the older way is inert: no read finds it and no commit fires
//! it. There is no permanent compatibility path, which no read would
//! otherwise stop paying for.
//!
//! [`Branch::upgrade_rules`] is the migration. It reads every rule body
//! the branch holds, and each one stored under an entity that is not
//! its identity is retracted from that entity and asserted again, which
//! writes it under its identity with every index a current install
//! writes.
//!
//! It also rewrites every body still in an earlier format, under its
//! identity or not, into the format this release writes for it (see
//! [`dialog_query::rule::body`]): the stored body is retracted by its
//! bytes and the rule asserted again. After one run every body is in
//! the format this release writes for its rule, format 4 for a rule of
//! terms and format 5 for a rule that holds a pattern, which holds the
//! rule's canonical spelling, so a later retraction finds the body by
//! encoding the rule. A body in format 4 or 5 under its identity is left
//! as it is when it is the bytes this release writes for its rule; no
//! earlier format wrote a pattern, so no body is rewritten into format 5.
//!
//! The release before this one wrote a typed variable's type, and the
//! `type` constraint's, as the bit mask of the query's type lattice
//! (`{"primitive": {"bits": 2}}`); this release writes the names of its
//! members (see [`dialog_query::type_system::wire`]) in the same formats.
//! Such a body still decodes, as the rule it was, but its identity is
//! computed from the names, so it is not the entity the body is stored
//! under: the rule is inert until the upgrade reinstalls it, in the
//! bytes this release writes, under its identity.
//!
//! The earlier releases also gave every attribute and concept other
//! identities (see [`dialog_query::migration`]), and keyed a concept's
//! `dialog.concept/transient` marker by them. For the concept every rule
//! on the branch concludes, a marker under either of the concept's
//! earlier identities is moved to its current one.
//!
//! The release before this one (0.3 and 0.4) read every attribute under
//! a pick, and stored its rules spelling one. This release refuses an
//! attribute spelled with a pick, so such a body does not decode and its
//! rule is inert. The upgrade rewrites it with
//! [`dialog_query::migration::rewrite_body`]: an attribute read under
//! `last` is cardinality one and one read under `all` cardinality many,
//! which is what each pick read and wrote. The rewritten rule is
//! asserted under its identity now, and every rule fact the earlier
//! release wrote is retracted. A rule reading an attribute under `max`,
//! `min` or `top` (which a listed `as` without a pick meant), or over a
//! chain of relations, has no rewriting with the same meaning: a ranked
//! read is now a rule folding with that aggregator, which the author
//! writes. Such a rule is left as it is, inert, and reported in
//! [`RulesUpgraded::unmapped`] with why.
//!
//! The release before this one left the layer a rule reads or writes
//! (`in:`) out of its identity, so rules that differ only in it shared
//! one entity, that of the rule reading in any layer, and one entity may
//! hold several bodies. Each is reinstalled under its own identity; a
//! body that belongs under the entity stays, with its indexes.
//!
//! A rule may keep its entity and be stored in another body than an
//! earlier release wrote for it. Retracting it on this release withdraws
//! this release's body and the rule's indexes, and leaves the earlier
//! body, which no read finds without them. The upgrade withdraws such a
//! body rather than rewriting it ([`RulesUpgraded::withdrawn`]), so a
//! retracted rule is not installed again.
//!
//! The upgrade is idempotent and convergent: a second run finds
//! nothing, and two replicas that upgrade concurrently write the same
//! facts, since every identity is a function of what it identifies.
//!
//! A replica still on the earlier release can write such rules again,
//! and sync brings them in. They stay inert until the upgrade runs
//! again; when to run it, once after a full replication or on every
//! pull, is the embedder's decision.
//!
//! [`DeductiveRule::stored_as`]: dialog_query::rule::DeductiveRule::stored_as

use crate::rules::transient_attr;
use crate::{Branch, CommitError, RemoteSite, Revision, Transient};
use dialog_capability::{Fork, Provider};
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Entity, Relation as CorpusRelation, Selector, Value};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Import, Put};
use dialog_effects::authority::{Attest, Identify};
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::{Import as BlobImport, Read as BlobRead, Size as BlobSize};
use dialog_effects::memory::{Publish, Resolve};
use dialog_query::attribute::Relation;
use dialog_query::migration::{
    Rewritten, Unmapped, concept_identity_v0, concept_identity_v1, rewrite_body,
};
use dialog_query::rule::body::{TERMS_FORMAT, format_of};
use dialog_query::rule::statement::{conclusion_attr, induces_attr, source_attr};
use dialog_query::rule::{DeductiveRule, InductiveRule};
use dialog_query::{AttributeStatement, Cardinality, ConceptDescriptor};
use dialog_search_tree::nodes;
use futures_util::TryStreamExt as _;

/// What [`Branch::upgrade_rules`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RulesUpgraded {
    /// Each rule re-installed: the entity it was stored under, and its
    /// identity now.
    pub reinstalled: Vec<(Entity, Entity)>,
    /// Each rule already under its identity whose body was in an
    /// earlier format and is now rewritten in the current one.
    pub rewritten: Vec<Entity>,
    /// Each entity under its rule's identity that held only a body an
    /// earlier release wrote, without the conclusion index an installed
    /// rule has: what a retraction on this release leaves of a rule the
    /// earlier release stored in another body. The body is withdrawn,
    /// not rewritten, so a retracted rule stays retracted.
    pub withdrawn: Vec<Entity>,
    /// Rule entities whose stored body this release cannot decode as
    /// either kind of rule, in its own format or rewritten from an
    /// earlier one. They are left as they are.
    pub undecodable: Vec<Entity>,
    /// Rule entities an earlier release stored whose body reads some
    /// attribute in a way no cardinality reproduces: under `max`, `min`
    /// or `top`, or over a chain of relations. Each is left as it is,
    /// inert, with what keeps it from being rewritten. A ranked read is
    /// now a rule folding with that aggregator, for the author to write.
    pub unmapped: Vec<(Entity, Vec<Unmapped>)>,
    /// Each transient marker moved: the concept identity the earlier
    /// release keyed it by, and the concept's identity now.
    pub remarked: Vec<(Entity, Entity)>,
    /// The revision the upgrade committed, or `None` when there was
    /// nothing to re-install.
    pub revision: Option<Revision>,
}

impl Branch {
    /// Re-install every rule this branch stores under an entity that is
    /// not its identity, as an earlier release stored rules, and rewrite
    /// every body stored in an earlier format, the bodies spelling picks
    /// among them. See the
    /// [module documentation](self) for when to run it.
    pub fn upgrade_rules(&self) -> UpgradeRules<'_> {
        UpgradeRules { branch: self }
    }
}

/// Command created by [`Branch::upgrade_rules`].
pub struct UpgradeRules<'a> {
    branch: &'a Branch,
}

/// A rule body decoded from what a branch stores.
enum Decoded {
    Deductive(DeductiveRule),
    Inductive(InductiveRule),
}

/// What reading a stored rule body came to.
enum Read {
    /// The rule, decoded as stored or rewritten from an earlier format.
    Rule(Decoded),
    /// A body an earlier release stored that no rewriting reads with
    /// its meaning.
    Unmapped(Vec<Unmapped>),
    /// A body that decodes as no rule.
    Undecodable,
}

impl Decoded {
    fn decode(bytes: &[u8]) -> Option<Self> {
        if let Ok(rule) = DeductiveRule::decode(bytes) {
            return Some(Decoded::Deductive(rule));
        }
        InductiveRule::decode(bytes).ok().map(Decoded::Inductive)
    }

    /// The rule `bytes` hold. A body in an earlier format is rewritten
    /// first ([`rewrite_body`]): its attributes may spell the picks 0.3
    /// and 0.4 wrote, or list values without one, which those releases
    /// read under `top` and this one reads as an enumerated type, so such
    /// a body is never decoded as it stands. A body in format 4 or 5,
    /// the two this release writes, is decoded as it is.
    fn read(bytes: &[u8]) -> Read {
        if !format_of(bytes).is_some_and(|format| format >= TERMS_FORMAT) {
            match rewrite_body(bytes) {
                Ok(Rewritten::Rewritten(rewritten)) => {
                    return match Decoded::decode(&rewritten) {
                        Some(rule) => Read::Rule(rule),
                        None => Read::Undecodable,
                    };
                }
                Ok(Rewritten::Unmapped(unmapped)) => return Read::Unmapped(unmapped),
                Ok(Rewritten::Unchanged) | Err(_) => {}
            }
        }
        match Decoded::decode(bytes) {
            Some(rule) => Read::Rule(rule),
            None => Read::Undecodable,
        }
    }

    fn identity(&self) -> Entity {
        match self {
            Decoded::Deductive(rule) => rule.this(),
            Decoded::Inductive(rule) => rule.this(),
        }
    }

    fn encode(&self) -> Vec<u8> {
        match self {
            Decoded::Deductive(rule) => rule.encode(),
            Decoded::Inductive(rule) => rule.encode(),
        }
    }

    fn conclusion(&self) -> &ConceptDescriptor {
        match self {
            Decoded::Deductive(rule) => rule.conclusion(),
            Decoded::Inductive(rule) => rule.conclusion(),
        }
    }
}

impl UpgradeRules<'_> {
    /// Read the branch's rule bodies, re-install those stored under
    /// another entity than their identity and rewrite those in an
    /// earlier format, in one commit, and publish it.
    pub async fn perform<Env>(self, env: &Env) -> Result<RulesUpgraded, CommitError>
    where
        Env: Provider<BlobSize>
            + Provider<BlobImport>
            + Provider<Get>
            + Provider<BlobRead>
            + Provider<Put>
            + Provider<Import>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<Resolve>
            + Provider<Publish>
            + Provider<Identify>
            + Provider<Attest>
            + Provider<ArchiveLoad>
            + Provider<nodes::Write<CorpusNode>>
            + ConditionalSync
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + ConditionalSync
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<dialog_corpus::Speculation>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let branch = self.branch;
        let sources: Vec<_> = branch
            .claims()
            .select(Selector::new().the(source_attr()))
            .perform(env)
            .await?
            .try_collect::<Vec<_>>()
            .await?;

        let mut upgraded = RulesUpgraded::default();
        let mut transaction = branch.transaction();
        let mut conclusions: Vec<ConceptDescriptor> = Vec::new();
        let mut decoded = Vec::with_capacity(sources.len());
        for view in sources {
            let stored = view.to_owned()?;
            let Value::Bytes(bytes) = &stored.is else {
                continue;
            };
            match Decoded::read(bytes) {
                Read::Rule(rule) => decoded.push((stored, rule)),
                Read::Unmapped(unmapped) => {
                    if !upgraded.unmapped.iter().any(|(of, _)| *of == stored.of) {
                        upgraded.unmapped.push((stored.of.clone(), unmapped));
                    }
                }
                Read::Undecodable => upgraded.undecodable.push(stored.of.clone()),
            }
        }
        // The entities that hold a body stored under its identity. The
        // release before this one gave rules that differ only in the
        // layer they read one entity, that of the rule reading in any
        // layer, so such an entity may hold that rule beside others
        // that belong elsewhere: those move, and the rule that belongs
        // there keeps its facts.
        let kept: Vec<Entity> = decoded
            .iter()
            .filter(|(stored, rule)| rule.identity() == stored.of)
            .map(|(stored, _)| stored.of.clone())
            .collect();
        // Every rule to install, asserted only once every withdrawal is
        // in: an entity the upgrade empties may be the identity of a
        // rule it moves there, and rules that conclude alike share index
        // facts, so a withdrawal after the install would take the
        // installed rule's indexes with it, depending on which entity
        // the upgrade reached first. Withdrawn first, they are written
        // back whatever the order.
        let mut installs: Vec<Decoded> = Vec::new();
        for (stored, rule) in decoded {
            let Value::Bytes(bytes) = &stored.is else {
                continue;
            };
            let identity = rule.identity();
            if !conclusions
                .iter()
                .any(|known| known.this() == rule.conclusion().this())
            {
                conclusions.push(rule.conclusion().clone());
            }
            if identity == stored.of {
                // Under its identity: rewritten if its body is in an
                // earlier format, which is any body other than the one
                // this release writes.
                if rule.encode() == *bytes {
                    continue;
                }
                transaction = transaction.retract(statement(
                    source_attr(),
                    stored.of.clone(),
                    stored.is.clone(),
                ));
                // A body whose entity holds no conclusion index is a rule
                // retracted here: retracting a rule withdraws the body
                // this release writes and the indexes, and leaves one an
                // earlier release wrote otherwise. Rewriting it would
                // install the rule again, so it is withdrawn instead.
                let mut installed = false;
                for index in [conclusion_attr(), induces_attr()] {
                    let held: Vec<_> = branch
                        .claims()
                        .select(Selector::new().the(index).of(stored.of.clone()))
                        .perform(env)
                        .await?
                        .try_collect::<Vec<_>>()
                        .await?;
                    if !held.is_empty() {
                        installed = true;
                        break;
                    }
                }
                if !installed {
                    if !upgraded.withdrawn.contains(&stored.of) {
                        upgraded.withdrawn.push(stored.of.clone());
                    }
                    continue;
                }
                installs.push(rule);
                if !upgraded.rewritten.contains(&stored.of) {
                    upgraded.rewritten.push(stored.of.clone());
                }
                continue;
            }
            // Where a rule stays under the entity, every body that moves
            // is withdrawn from it, each on its own: one rule may have
            // left more than one body there (in two formats, say), and a
            // body left behind beside the rule that stays makes two
            // bodies under its entity, so neither fires. The entity keeps
            // the indexes the rule that stays reads by.
            let kept_here = kept.contains(&stored.of);
            if kept_here {
                transaction = transaction.retract(statement(
                    source_attr(),
                    stored.of.clone(),
                    stored.is.clone(),
                ));
            }
            if upgraded
                .reinstalled
                .contains(&(stored.of.clone(), identity.clone()))
            {
                continue;
            }
            // Every rule fact the earlier release wrote under an entity
            // no rule stays under, withdrawn, once; an entity may hold
            // more than one body, each reinstalled under its own identity.
            if !kept_here
                && !upgraded
                    .reinstalled
                    .iter()
                    .any(|(from, _)| *from == stored.of)
            {
                let facts: Vec<_> = branch
                    .claims()
                    .select(Selector::new().of(stored.of.clone()))
                    .perform(env)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?;
                for fact in facts {
                    let fact = fact.to_owned()?;
                    if !fact.the.as_str().starts_with("dialog.rule/") {
                        continue;
                    }
                    transaction = transaction.retract(statement(fact.the, fact.of, fact.is));
                }
            }
            installs.push(rule);
            upgraded.reinstalled.push((stored.of.clone(), identity));
        }
        for rule in &installs {
            transaction = match rule {
                Decoded::Deductive(rule) => transaction.assert(rule),
                Decoded::Inductive(rule) => transaction.assert(rule),
            };
        }
        // A transient marker under a concluded concept's earlier
        // identities, moved to its current one.
        for concept in conclusions {
            let current = concept.this();
            for earlier in [concept_identity_v0(&concept), concept_identity_v1(&concept)] {
                if earlier == current {
                    continue;
                }
                let marked = branch
                    .claims()
                    .select(Selector::new().the(transient_attr()).of(earlier.clone()))
                    .perform(env)
                    .await?
                    .try_collect::<Vec<_>>()
                    .await?;
                if marked.is_empty() {
                    continue;
                }
                transaction = transaction
                    .retract(Transient(earlier.clone()))
                    .assert(Transient(current.clone()));
                upgraded.remarked.push((earlier, current.clone()));
            }
        }
        if upgraded.reinstalled.is_empty()
            && upgraded.rewritten.is_empty()
            && upgraded.withdrawn.is_empty()
            && upgraded.remarked.is_empty()
        {
            return Ok(upgraded);
        }
        // Built from what this upgrade read: a lost race fails, for the
        // caller to upgrade again over the new head.
        upgraded.revision = Some(transaction.commit().publish().once(env).await?);
        Ok(upgraded)
    }
}

/// A rule fact as a statement, under cardinality many, the cardinality
/// rule facts are written under.
fn statement(the: CorpusRelation, of: Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(the),
        of,
        is,
        cause: None,
        cardinality: Some(Cardinality::Many),
    }
}
