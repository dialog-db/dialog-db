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
//! encoding the rule. A body in format 4 or 5 is left as it is: no
//! earlier format wrote a pattern, so no body is rewritten into format
//! 5, and a format 4 body is the bytes this release writes for its rule.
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
//! The earlier releases named their loopback `control:`, which this
//! release names `channel:`, and a commit refuses a rule naming
//! `control:`. A rule naming `control:` or a `control:<name>` as a layer,
//! in a descriptor's `in` or in the term a premise binds a descriptor's
//! layer variable to, is rewritten naming `channel:` or
//! `channel:<name>` in its place: the old body is retracted and the
//! renamed rule asserted, and the rule is listed in
//! [`RulesUpgraded::renamed`]. A `control:` entity a rule reads or writes
//! as a value is left as it is. A rule's identity does not include the
//! layers it names yet, so the renamed rule is stored under the entity
//! of the old body, which the upgrade retracts: a reader takes one body
//! per rule entity, the first in the tree's order, and beside the old
//! body the renamed one would not fire. A replica that already holds the
//! renamed body beside the old one, written again by its author, ends
//! with the renamed body alone.
//!
//! A rule naming any other layer under no layer scheme, a layer an
//! earlier release declared under another name, such as `mail:box`, is
//! refused by any commit that installs it. The upgrade leaves such a
//! rule as it is, rewriting neither its body nor its identity, nor a
//! `control:` it also names, and reports it in
//! [`RulesUpgraded::unknown_layers`] with the layer it names; the rest
//! of the upgrade goes on. The rule reads and writes nothing in that
//! layer until its author retracts it and asserts it again naming a
//! layer by its scheme.
//!
//! The upgrade is idempotent and convergent: a second run commits
//! nothing, and two replicas that upgrade concurrently write the same
//! facts, since every identity is a function of what it identifies. A
//! second run reports again what it leaves as it is,
//! [`RulesUpgraded::unknown_layers`], [`RulesUpgraded::unmapped`] and
//! [`RulesUpgraded::undecodable`], every time it runs, so a caller that
//! upgrades until nothing is left stops on
//! [`RulesUpgraded::revision`] being `None`, not on an empty report.
//!
//! A replica still on the earlier release can write such rules again,
//! and sync brings them in. They stay inert until the upgrade runs
//! again; when to run it, once after a full replication or on every
//! pull, is the embedder's decision.
//!
//! [`DeductiveRule::stored_as`]: dialog_query::rule::DeductiveRule::stored_as

use crate::rules::error::{Hydrated, unknown_layer};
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
use dialog_query::rule::statement::source_attr;
use dialog_query::rule::{DeductiveRule, InductiveRule};
use dialog_query::{AttributeStatement, Cardinality, ConceptDescriptor};
use dialog_search_tree::nodes;
use futures_util::TryStreamExt as _;
use serde_json::Value as Json;

use crate::CHANNEL;

/// The loopback of the releases before layers were named by scheme, and
/// the scheme of the channels they named after it, which this release
/// names [`CHANNEL`].
const LEGACY_LOOPBACK: &str = "control:";

/// What [`Branch::upgrade_rules`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RulesUpgraded {
    /// Each rule re-installed: the entity it was stored under, and its
    /// identity now.
    pub reinstalled: Vec<(Entity, Entity)>,
    /// Each rule already under its identity whose body was in an
    /// earlier format and is now rewritten in the current one.
    pub rewritten: Vec<Entity>,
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
    /// Rule entities whose body named an earlier release's loopback,
    /// `control:`, or a `control:<name>`, as a layer, in a head or a
    /// premise, and is now asserted naming `channel:` or
    /// `channel:<name>` in its place, by the entity the body was stored
    /// under. The old body is retracted. Each is also listed in
    /// [`rewritten`](Self::rewritten), when it was stored under its
    /// identity, or in [`reinstalled`](Self::reinstalled), when it was
    /// not.
    pub renamed: Vec<Entity>,
    /// Rule entities whose body names, in a head or a premise, a layer
    /// under no layer scheme (`memory:`, `session:`, `channel:`) other
    /// than `control:`, which is renamed ([`renamed`](Self::renamed)),
    /// with the first such layer: a rule an earlier release stored naming
    /// a layer it declared under another name, such as `mail:box`. A
    /// commit refuses such a rule ([`CommitError::UnknownLayer`]), so the
    /// upgrade does not install it again: it is left as it is, and reads
    /// and writes nothing in that layer, until its author writes it
    /// naming a layer by its scheme. A rule naming both is left as it is
    /// too, `control:` unrenamed.
    pub unknown_layers: Vec<(Entity, Entity)>,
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
    /// among them, and every body naming the earlier loopback,
    /// `control:`, as a layer, renamed `channel:`. See the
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

    /// The rule, as a commit judges it.
    fn hydrated(&self) -> Hydrated {
        match self {
            Decoded::Deductive(rule) => Hydrated::Deductive(rule.clone()),
            Decoded::Inductive(rule) => Hydrated::Inductive(rule.clone()),
        }
    }

    fn conclusion(&self) -> &ConceptDescriptor {
        match self {
            Decoded::Deductive(rule) => rule.conclusion(),
            Decoded::Inductive(rule) => rule.conclusion(),
        }
    }

    /// This rule naming `channel:` wherever it names an earlier release's
    /// loopback, `control:`, as a layer, and `channel:<name>` wherever it
    /// names `control:<name>`: in an attribute descriptor's `in`, and in
    /// the term a premise binds a descriptor's layer variable to. `None`
    /// when it names neither, or when the rule renamed does not compile.
    /// A `control:` entity the rule reads or writes as a value, not as a
    /// layer, is left as it is.
    fn renamed(&self) -> Option<Self> {
        let mut spelled = match self {
            Decoded::Deductive(rule) => serde_json::to_value(rule),
            Decoded::Inductive(rule) => serde_json::to_value(rule),
        }
        .ok()?;
        if !rename_layers(&mut spelled) {
            return None;
        }
        match self {
            Decoded::Deductive(_) => serde_json::from_value(spelled).ok().map(Decoded::Deductive),
            Decoded::Inductive(_) => serde_json::from_value(spelled).ok().map(Decoded::Inductive),
        }
    }
}

/// The layer an earlier release named `control:` or `control:<name>`, by
/// the name this release gives it: `channel:` or `channel:<name>`.
fn renamed_layer(layer: &str) -> Option<String> {
    layer
        .strip_prefix(LEGACY_LOOPBACK)
        .map(|name| format!("{CHANNEL}{name}"))
}

/// Rename, in place, `term` naming `control:` or `control:<name>` to
/// name its channel. Whether it did.
fn rename_layer(term: &mut Json) -> bool {
    let Some(renamed) = term.as_str().and_then(renamed_layer) else {
        return false;
    };
    *term = Json::String(renamed);
    true
}

/// Rename every layer `spelled`, a rule's descriptor as JSON, names
/// `control:` or `control:<name>`: an attribute descriptor's constant
/// `in` (an object holding `the` beside it), and a premise's `where`
/// term bound to the variable a field of its concept names as its `in`.
/// Whether it renamed any.
fn rename_layers(spelled: &mut Json) -> bool {
    let mut renamed = false;
    match spelled {
        Json::Array(items) => {
            for item in items {
                renamed |= rename_layers(item);
            }
        }
        Json::Object(map) => {
            // The layer variables of the concept a premise reads, which
            // its `where` binds.
            let variables: Vec<String> = map
                .values()
                .filter_map(|value| value.get("with")?.as_object())
                .flat_map(|with| with.values())
                .filter_map(|field| {
                    let name = field.get("in")?.get("?")?.get("name")?.as_str()?;
                    Some(name.to_owned())
                })
                .collect();
            if let Some(Json::Object(terms)) = map.get_mut("where") {
                for variable in variables {
                    if let Some(term) = terms.get_mut(&variable) {
                        renamed |= rename_layer(term);
                    }
                }
            }
            if map.contains_key("the")
                && let Some(layer) = map.get_mut("in")
            {
                renamed |= rename_layer(layer);
            }
            for (key, value) in map.iter_mut() {
                // A premise's terms are values, renamed above where one
                // is a layer and left as they are elsewhere.
                if key != "where" {
                    renamed |= rename_layers(value);
                }
            }
        }
        _ => {}
    }
    renamed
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
        for view in sources {
            let stored = view.to_owned()?;
            let Value::Bytes(bytes) = &stored.is else {
                continue;
            };
            let read = match Decoded::read(bytes) {
                Read::Rule(rule) => rule,
                Read::Unmapped(unmapped) => {
                    if !upgraded.unmapped.iter().any(|(of, _)| *of == stored.of) {
                        upgraded.unmapped.push((stored.of.clone(), unmapped));
                    }
                    continue;
                }
                Read::Undecodable => {
                    upgraded.undecodable.push(stored.of.clone());
                    continue;
                }
            };
            // A rule naming the earlier loopback, `control:`, or a
            // `control:<name>`, names the channel it is now.
            let (rule, renamed) = match read.renamed() {
                Some(rule) => (rule, true),
                None => (read, false),
            };
            // A rule naming a layer under no layer scheme is refused by
            // the commit that would install it again, and with it the
            // whole upgrade: it is left as it is, and reported.
            if let Some(layer) = unknown_layer(&rule.hydrated()) {
                if !upgraded
                    .unknown_layers
                    .iter()
                    .any(|(of, _)| *of == stored.of)
                {
                    upgraded.unknown_layers.push((stored.of.clone(), layer));
                }
                continue;
            }
            if renamed && !upgraded.renamed.contains(&stored.of) {
                upgraded.renamed.push(stored.of.clone());
            }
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
                transaction = match &rule {
                    Decoded::Deductive(rule) => transaction.assert(rule),
                    Decoded::Inductive(rule) => transaction.assert(rule),
                };
                if !upgraded.rewritten.contains(&stored.of) {
                    upgraded.rewritten.push(stored.of.clone());
                }
                continue;
            }
            if upgraded
                .reinstalled
                .iter()
                .any(|(from, _)| *from == stored.of)
            {
                continue;
            }
            // Every rule fact the earlier release wrote under the
            // entity, withdrawn.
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
            transaction = match &rule {
                Decoded::Deductive(rule) => transaction.assert(rule),
                Decoded::Inductive(rule) => transaction.assert(rule),
            };
            upgraded.reinstalled.push((stored.of.clone(), identity));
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

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::Decoded;
    use dialog_query::rule::InductiveRule;

    /// A rule's `in` naming `control:` or `control:<name>` is renamed
    /// `channel:` or `channel:<name>`; a `control:` entity the rule reads
    /// as a value is left as it is; a rule naming no `control:` layer is
    /// not renamed.
    #[dialog_common::test]
    fn it_renames_control_as_a_layer_alone() -> anyhow::Result<()> {
        let rule = |head: &str, premise: &str| -> anyhow::Result<Decoded> {
            Ok(Decoded::Inductive(serde_json::from_value(
                serde_json::json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity", "in": head } } },
                    "when": [{
                        "assert": { "with": {
                            "target": { "the": "cmd.ping/target", "as": "Entity", "in": premise },
                            "origin": { "the": "cmd.ping/origin", "as": "Entity" }
                        } },
                        "where": {
                            "this": { "?": { "name": "this" } },
                            "target": "control:",
                            "origin": { "?": { "name": "seen" } }
                        }
                    }]
                }),
            )?))
        };
        let renamed = rule("control:mail", "control:")?
            .renamed()
            .expect("it names control: as a layer");
        let expected = rule("channel:mail", "channel:")?;
        assert_eq!(renamed.encode(), expected.encode());
        let Decoded::Inductive(renamed) = renamed else {
            unreachable!("renamed as it was read");
        };
        let spelled = serde_json::to_value(&renamed)?;
        assert_eq!(
            spelled["when"][0]["where"]["target"],
            serde_json::json!("control:"),
            "the value is left as it is: {spelled}"
        );
        assert!(rule("channel:", "session:tab")?.renamed().is_none());
        let _: InductiveRule = serde_json::from_value(spelled)?;
        Ok(())
    }
}
