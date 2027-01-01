//! Re-installing rules an earlier release stored, under the identity
//! this release gives them.
//!
//! This release stores a rule as its definition, a value, under
//! `deduce:1:` or `induce:1:` and the reference of that value (see
//! [`dialog_query::definition`]). Every earlier release stored the bytes of
//! the engine's rule, under `rule:` and a hash. Such a rule is inert: no read
//! finds it and no commit fires it. There is no permanent compatibility path,
//! which no read would otherwise stop paying for.
//!
//! [`Branch::migrate`] is the migration, and this module is the part of it
//! that converts the rules its application does not take away. It reads the
//! earlier formats, and nothing else here does.
//!
//! It reads every rule body the branch holds, and each one stored under an
//! entity that is not its identity is retracted from that entity and asserted
//! again, which writes it under its identity with every index a current
//! install writes. No rule fires for being moved: see
//! [`migrate`](super::migrate).
//!
//! So every body of an earlier format ([`dialog_query::rule::body`]) is
//! retracted by its bytes, and the rule asserted again. After one run every
//! rule is a definition, so a later retraction finds it by the value the rule
//! is stored as. A definition under its name is left as it is.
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
//! The release before this one stored a rule's head as one concept of one
//! entity, in body format 4 (or 5, holding a pattern). A definition holds a
//! set of writes: such a body still decodes, as the writes of its concept's
//! fields, and the upgrade installs it so and withdraws its rule facts from
//! the earlier entity.
//!
//! What is said of a rule moves with it: its names, its comment, its source
//! map, and what an application or a peer wrote of it. It is asserted of the
//! rule's entity now and retracted from the earlier one, and where that one
//! held several rules each takes it. An effect whose body still holds its
//! name, which no release wrote, is a rule without it, and the
//! `dialog.rule/name` it was stored with moves as a `dialog.meta/name`; one
//! that no name can be made of is left out and reported
//! ([`RulesUpgraded::misnamed`]). Where a rule stays under the entity, what is
//! said of it stays too.
//!
//! A rule an earlier release wrote says so once it is moved: its entity holds
//! what it was stored under, in `dialog.meta/moved-from`
//! ([`moved_from_attr`]). It is the same fact whichever device moves the rule,
//! and goes when the rule is removed.
//!
//! A rule may keep its entity and be stored in another body than an
//! earlier release wrote for it. The upgrade never deletes a body that
//! reads as the rule belonging under its entity: it rewrites it, with
//! the rule's indexes, whatever else the entity holds. Retracting such a
//! rule on this release withdraws every body stored for it under its
//! entity, the earlier one too, so a retracted rule leaves nothing for
//! the upgrade to install again. An uninstall leaves the rule's own body,
//! without its indexes: the upgrade installs no such rule from a body the
//! uninstall could not find, and withdraws that body
//! ([`RulesUpgraded::uninstalled`]).
//!
//! One body never fails the upgrade of a branch. A body that decodes as
//! no rule, or as a rule whose body, as this release writes it, a commit
//! refuses (bounds no value of its type lies within, once written as
//! this release writes them), is listed in [`RulesUpgraded::undecodable`],
//! and a body no rewriting reads with its meaning in
//! [`RulesUpgraded::unmapped`]; every other rule is upgraded. Either body
//! is left where it is, and so is every index under its entity: where
//! the entity also holds bodies that move, those bodies alone are
//! withdrawn from it, and the entity is never emptied.
//!
//! Rules that put a relation on a cycle of rules typing it twice, which a
//! commit causing it refuses ([`RuleError::TypedRecursion`]), were there
//! before the upgrade, so it is not refused for them: every rule moves,
//! and once in force one of them is set aside and reported, as a peer's
//! is. The upgrade installs every rule it moves in one revision, so the
//! order they were installed in is lost, and the rule set aside goes by
//! identity: it may be one that answered under the earlier release.
//!
//! [`RuleError::TypedRecursion`]: crate::RuleError::TypedRecursion
//!
//! The earlier releases named their loopback `control:`, which this
//! release names `channel:`, and a commit refuses a rule naming
//! `control:`. A rule naming `control:` or a `control:<name>` as a layer,
//! in any place a rule names one (see `rules::layer_names`: a
//! descriptor's `in`, and that of a concept it conforms to, an attribute
//! premise's `in`, the term a premise binds a layer variable to, the
//! side of an equality or a term of a `coalesce` tying a constant to
//! one, under `when` or `unless`), is rewritten naming
//! `channel:` or `channel:<name>` in its place, as is a `starts-with`
//! prefix testing a layer variable that begins with one: the old body is
//! retracted and the renamed rule asserted, and the rule is listed in
//! [`RulesUpgraded::renamed`]. A `control:` entity a rule reads or writes
//! as a value is left as it is. The layers a rule names are part of its
//! identity, so a renamed rule is another rule, re-installed under its
//! identity as any rule that moved, and listed in
//! [`RulesUpgraded::reinstalled`] too.
//!
//! A bound an ordering comparison (`<`, `<=`, `>`, `>=`) orders a layer
//! variable against is not renamed, `control:` or not: `channel:` orders
//! before `control:`, so a renamed bound would take in or leave out
//! other names than its author bounded. A comparison whose truth for the
//! loopback differs between `control:` and `channel:`, or for a
//! `control:<name>` the rule names between it and `channel:<name>`, may
//! match differently after the upgrade: `?at >= control:` held of the
//! loopback and does not now, `?at < control:` did not and does now,
//! and `?at >= cm:`, a bound between the two names, held and does not.
//! The upgrade reports each in [`RulesUpgraded::ordered_layers`], with
//! the bound, both names and which way it held, whether the bound is a
//! constant or one a tie sets its variable to (`?b == control:` beside
//! `?at >= ?b`), and upgrades the rule otherwise as any other. A
//! comparison whose truth does not change, `?at <= control:`, is not
//! reported. The loopback is weighed for every rule, so a rule written
//! on this release that orders a layer against a bound whose truth does
//! change (`?at <= channel:`) is reported on every run: the upgrade
//! cannot tell it from a rule an earlier release wrote, which may order
//! the loopback without naming `control:`.
//!
//! A rule naming any other layer under no layer scheme, a layer an
//! earlier release declared under another name, such as `mail:box`, is
//! refused by any commit that installs it. The upgrade leaves such a
//! rule as it is, rewriting neither its body nor its identity, nor a
//! `control:` it also names, and reports it in
//! [`RulesUpgraded::unknown_layers`] with the layer it names; the rest
//! of the upgrade goes on. Where the rule shares its entity with bodies
//! that move, the entity keeps the rule, its body and its indexes, and
//! only the bodies that move are withdrawn from it. The rule reads and
//! writes nothing in that layer until its author retracts it and asserts
//! it again naming a layer by its scheme.
//!
//! The upgrade is idempotent and convergent: a second run commits
//! nothing, and two replicas that upgrade concurrently write the same
//! facts, since every identity is a function of what it identifies. A
//! second run reports again what it leaves as it is,
//! [`RulesUpgraded::unknown_layers`], [`RulesUpgraded::ordered_layers`],
//! [`RulesUpgraded::unmapped`] and [`RulesUpgraded::undecodable`], every
//! time it runs, so a caller that upgrades until nothing is left stops
//! on [`RulesUpgraded::revision`] being `None`, not on an empty report.
//!
//! A replica still on the earlier release can write such rules again,
//! and sync brings them in. They stay inert until the upgrade runs
//! again; when to run it, once after a full replication or on every
//! pull, is the embedder's decision.
//!
//! [`DeductiveRule::stored_as`]: dialog_query::rule::DeductiveRule::stored_as

use crate::repository::branch::commit::Commit;
use crate::repository::branch::migrate::{MigrateEnv, Strays, strays};
use crate::repository::branch::transaction::{concludes, installs_by, refuse_unwritable};
use crate::rules::error::{
    Hydrated, RuleError, judge, refuse_heads, stored as stored_body, unknown_layer,
};
use crate::rules::layer_names::{
    Head, Naming, each_layer_name, each_layer_named, each_ordering, holds, named_mut,
};
use crate::rules::source::maps_of;
use crate::rules::{RULE_FACTS, is_body, transient_attr};
use crate::{CommitError, Revision, TransactionBatch, Transient};
use dialog_corpus::Instruction;
use dialog_corpus::tree::{
    META_NAME, is_engine_written, is_reserved, is_rule_storage, is_source_storage,
};
use dialog_corpus::{
    Cardinality, Change, Changes, Entity, Fact, FactView, Relation as CorpusRelation, Selector,
    Statement as _, Value,
};
use dialog_query::ConceptDescriptor;
use dialog_query::attribute::The;
use dialog_query::definition::syntax::SyntaxRule;
use dialog_query::definition::{Lowered, NamedDefinition};
use dialog_query::migration::{
    EarlierReads, Rewritten, Unmapped, concept_identity_v0, concept_identity_v1,
    concept_identity_v1_of, holds_single_float, rewrite_body,
};
use dialog_query::rule::body::{BodyError, Stamp, TERMS_FORMAT, format_of, says_list};
use dialog_query::rule::source::maps_at;
use dialog_query::rule::statement::RuleFact;
use dialog_query::rule::statement::{moved_from_attr, name_attr, source_attr};
use dialog_query::rule::{DeductiveRule, InductiveRule};
use futures_util::TryStreamExt as _;
use futures_util::future::{try_join, try_join_all};
use futures_util::stream;
use serde_json::Value as Json;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::CHANNEL;
use crate::placement::memory_layer;

/// The loopback of the releases before layers were named by scheme, and
/// the scheme of the channels they named after it, which this release
/// names [`CHANNEL`].
const LEGACY_LOOPBACK: &str = "control:";

/// What [`Branch::migrate`] did.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RulesUpgraded {
    /// Each rule re-installed: the entity it was stored under, and its
    /// identity now.
    pub reinstalled: Vec<(Entity, Entity)>,
    /// Each body left of a rule that was uninstalled, which the upgrade
    /// withdrew and did not install again: the entity it was stored under, and
    /// the rule. It stood there without the index facts of what the rule
    /// concludes, so the `uninstall` did not find it. Or another device's
    /// migration had stored the rule anew and did not know that it was removed.
    pub uninstalled: Vec<(Entity, Entity)>,
    /// Each rule already under its identity whose body was in an
    /// earlier format and is now rewritten in the current one.
    pub rewritten: Vec<Entity>,
    /// Rule entities whose stored body this release cannot decode as
    /// either kind of rule, in its own format or rewritten from an
    /// earlier one, or decodes as a rule whose body, as this release
    /// writes it, a commit refuses (bounds no value of the type lies
    /// within, once the body writes them), or, stored under an entity that
    /// is not its identity, says `list`, which a build of 0.6 wrote for a
    /// tuple. They are left as they are, and every other rule is upgraded.
    pub undecodable: Vec<Entity>,
    /// Rule entities an earlier release stored whose body reads some
    /// attribute in a way no field does now: over a chain of relations, or
    /// a keyed collection under `max`, `min` or `top`. So is one whose head
    /// names its layer by a variable, which 0.5.0 did not store whole. Each is
    /// left as it is, inert, with what keeps it from being rewritten and what
    /// to write in its place.
    pub unmapped: Vec<(Entity, Vec<Unmapped>)>,
    /// Rule entities whose body named an earlier release's loopback,
    /// `control:`, or a `control:<name>`, as a layer, in a head or a
    /// premise or a premise's term, and is now asserted naming `channel:` or
    /// `channel:<name>` in its place, by the entity the body was stored
    /// under. The old body is retracted. The layers a rule names are
    /// part of its identity, so the renamed rule is another rule, and
    /// each is also listed in [`reinstalled`](Self::reinstalled).
    pub renamed: Vec<Entity>,
    /// The identities of the rules the upgrade wrote that are no rule
    /// here: an earlier release's deduction into `control:`, which concludes
    /// into the channel once renamed, or into what is no layer, and one
    /// concluding a relation Dialog-DB keeps or
    /// only the notation lays. Each is written under its identity, as
    /// machinery, and the branch sets it aside and reports it under
    /// `dialog.rule/invalid` and `dialog.rule/error`
    /// (`channel-conclusion`, `placed`, `reserved`); it is also listed in
    /// [`reinstalled`](Self::reinstalled) or
    /// [`rewritten`](Self::rewritten), and in [`renamed`](Self::renamed)
    /// where it was.
    pub set_aside: Vec<Entity>,
    /// Rule entities whose body names, in a head, a premise or a
    /// premise's term, a layer under no layer scheme (`memory:`,
    /// `session:`, `channel:`) other than `control:`, which is renamed
    /// ([`renamed`](Self::renamed)), with the first such layer: a rule an
    /// earlier release stored naming a layer it declared under another
    /// name, such as `mail:box`. A commit refuses such a rule
    /// ([`CommitError::UnknownLayer`], or [`RuleError::Placed`] for a
    /// deduction's head), so the upgrade does not install it
    /// again: it is left as it is, and reads and writes nothing in that
    /// layer, until its author writes it naming a layer by its scheme. A
    /// rule naming both is left as it is too, `control:` unrenamed. Its
    /// entity keeps it, body and indexes, when other bodies stored there
    /// move: only those are withdrawn.
    pub unknown_layers: Vec<(Entity, Entity)>,
    /// Rule entities whose body orders a layer variable (`<`, `<=`, `>`,
    /// `>=`) against a bound, a constant or one a tie sets the bound's
    /// variable to, so that the comparison holds of the loopback, or of a
    /// `control:<name>` the rule names, under one of its names and not
    /// the other: `control:` and `channel:`, `control:<name>` and
    /// `channel:<name>`. Each comes with every such comparison. The rule
    /// may match differently once the upgrade has run: the upgrade does
    /// not rename a bound, since a bound need not be a layer and renamed
    /// it would take in or leave out other names than the author bounded.
    /// A comparison whose truth does not change (`?at <= control:` holds
    /// of `channel:` too) is not listed. The rest of the rule is upgraded
    /// as any other; its author decides what the bound should be.
    ///
    /// The loopback is weighed for every rule, whether or not it names
    /// `control:`, so a rule written on this release is listed too, on
    /// every run: `?at <= channel:` is listed with `was: control:`,
    /// `held: false`. This is known, and kept: the report cannot tell
    /// such a rule from one an earlier release wrote. A rule from that
    /// release may order the loopback without naming `control:` at all
    /// (`?at >= cm:`, `?at <= channel:`), and a rule renamed by an
    /// earlier run names `channel:` where it named `control:`, keeping a
    /// bound such as `cm:` that names neither; both match differently
    /// now, and both read exactly as a rule written on this release.
    pub ordered_layers: Vec<(Entity, Vec<OrderedLayer>)>,
    /// Rule entities whose body, as 0.3.0 to 0.5.0 stored it, reads or
    /// concludes an attribute under `float:32`. Each is moved as any other,
    /// and reads that attribute under `float:`, so it may match differently:
    /// those releases gave each number rounded to the nearest single, and
    /// this one gives the number stored
    /// ([`dialog_query::migration`]). A rule under `float:64` answers as it
    /// did, and is not listed. Each is listed by the run that moves it only,
    /// which withdraws the body that says so.
    pub sized_floats: Vec<Entity>,
    /// Each `dialog.rule/name` a moved rule was stored with that is no
    /// name now, by the entity the rule was stored under: no symbol, or one
    /// no keyword spells, such as `a/b/c`. No release and no build of this
    /// one wrote one, a peer may have. It is withdrawn with the rule's other
    /// facts, and the rule is moved without it.
    pub misnamed: Vec<(Entity, Value)>,
    /// Each transient marker moved: the concept identity the earlier
    /// release keyed it by, and the concept's identity now.
    pub remarked: Vec<(Entity, Entity)>,
    /// Each concept a converted rule concludes, by an identity an earlier
    /// release gave it, and the one it has now.
    pub concepts: Vec<(Entity, Entity)>,
    /// Each deduction an earlier release stored whose head names a layer, by
    /// the entity it was stored under, and the layer. That release answered it
    /// in every layer, and this one does in the layer named alone, as its
    /// author wrote it: a read of another layer no longer finds what it
    /// concludes. It is moved as any other. One whose head names a layer by a
    /// variable is under [`undecodable`](Self::undecodable): the body such a
    /// release stored does not say what the variable is, so its author has to
    /// write the rule again.
    pub layered: Vec<(Entity, Entity)>,
    /// The rules whose firings the upgrade set aside, by their identity now:
    /// each rule that still derived in the last of the rounds a commit runs.
    /// One feeds itself, or is of several that feed each other. One only
    /// reads what such a rule writes, or ends a chain longer than the
    /// rounds, and nothing is wrong with it: do not withdraw a rule for
    /// being named here. Nothing such a rule derived in the upgrade landed.
    /// It is moved as any other, or was no rule the upgrade had to move.
    ///
    /// It says what one upgrade did on one replica. Once the rule at fault is
    /// withdrawn, a second upgrade finds nothing to do, so a rule that only
    /// read what it wrote fires for new facts and stays without what it
    /// missed. The branch says why under `dialog.rule/set-aside` of the rule,
    /// and a later commit it still derives in at the last round sets it aside
    /// again.
    pub unsettled: Vec<Entity>,
    /// The revision the upgrade committed, or `None` when there was
    /// nothing to re-install.
    pub revision: Option<Revision>,
}

/// An ordering comparison of a layer variable that holds of a layer
/// under the name an earlier release gave it and not under the name it
/// has now, or the other way: see [`RulesUpgraded::ordered_layers`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderedLayer {
    /// The constant the comparison orders the layer against: its other
    /// side, or a constant a tie sets that side's variable to.
    pub bound: Value,
    /// The layer's name before the upgrade: `control:`, or a
    /// `control:<name>`.
    pub was: Entity,
    /// The layer's name now: `channel:`, or `channel:<name>`.
    pub is: Entity,
    /// Whether the comparison held of [`was`](Self::was). It holds of
    /// [`is`](Self::is) the other way.
    pub held: bool,
}

/// A rule body decoded from what a branch stores.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Decoded {
    Deductive(DeductiveRule),
    Inductive(InductiveRule),
    /// A rule about syntax, which no release before this one stored: an
    /// upgrade has nothing to do with it.
    Syntax(Box<SyntaxRule>),
}

/// What reading a stored rule body came to.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Read {
    /// The rule, decoded as stored or rewritten from an earlier format.
    Rule(Decoded),
    /// A body an earlier release stored that no rewriting reads with
    /// its meaning.
    Unmapped(Vec<Unmapped>),
    /// A body that decodes as no rule, and why.
    Undecodable(String),
}

impl Decoded {
    fn decode(bytes: &[u8]) -> Read {
        match Decoded::defined_by(bytes) {
            // A rule that names the earlier loopback has no definition until
            // [`carry`] renames it, and one that names no layer has none and is
            // told apart there.
            Read::Undecodable(why) => match Decoded::undefined(bytes) {
                Some(rule)
                    if rule.renamed().is_some() || unknown_layer(&rule.hydrated()).is_some() =>
                {
                    Read::Rule(rule)
                }
                _ => Read::Undecodable(why),
            },
            read => read,
        }
    }

    /// The rule `bytes` hold, whether or not a definition says it.
    fn undefined(bytes: &[u8]) -> Option<Self> {
        DeductiveRule::read_unstored(bytes)
            .map(Decoded::Deductive)
            .or_else(|| InductiveRule::read_unstored(bytes).map(Decoded::Inductive))
    }

    /// The rule `bytes` hold that a definition says.
    fn defined_by(bytes: &[u8]) -> Read {
        let stamp = Stamp::of(bytes);
        // Of the kind the body is, the reason it is no rule here: one that
        // deduces is of the other kind too, but for its head.
        let deductive = match DeductiveRule::read_stamped(stamp) {
            Ok(rule) => return Read::Rule(Decoded::Deductive(rule)),
            Err(BodyError::IllTyped(why)) => return Read::Undecodable(why),
            Err(BodyError::Undecodable(why)) => why,
        };
        match InductiveRule::read_stamped(stamp) {
            Ok(rule) => Read::Rule(Decoded::Inductive(rule)),
            Err(BodyError::IllTyped(why)) => Read::Undecodable(why),
            Err(BodyError::Undecodable(_)) => Read::Undecodable(deductive),
        }
    }

    /// The rule `body` is: of this release, a definition, or of an earlier
    /// one, the bytes of a rule.
    pub(crate) fn read(body: &Value) -> Read {
        match body {
            Value::Composite(_) => match NamedDefinition::of(body) {
                Ok(named) => Decoded::defined(&named).map_or_else(Read::Undecodable, Read::Rule),
                Err(error) => Read::Undecodable(error.to_string()),
            },
            Value::Bytes(bytes) => Decoded::read_bytes(bytes),
            _ => Read::Undecodable("a rule is stored as its definition".to_string()),
        }
    }

    fn defined(named: &NamedDefinition) -> Result<Self, String> {
        if named.definition().is_about_syntax() {
            let rule = SyntaxRule::read(named.entity(), named.value())
                .map_err(|error| error.to_string())?;
            return Ok(Decoded::Syntax(Box::new(rule)));
        }
        Ok(match named.lower().map_err(|error| error.to_string())? {
            Lowered::Deduce(rule) => Decoded::Deductive(*rule),
            Lowered::Induce(rule) => Decoded::Inductive(*rule),
        })
    }

    /// The rule `bytes` hold. A body in an earlier format is rewritten
    /// first ([`rewrite_body`]): its attributes may spell the picks 0.3
    /// and 0.4 wrote, or list values without one, which those releases
    /// read under `top` and this one reads as an enumerated type, so such
    /// a body is never decoded as it stands. A body in format 4 or
    /// later is decoded as it is.
    fn read_bytes(bytes: &[u8]) -> Read {
        if !format_of(bytes).is_some_and(|format| format >= TERMS_FORMAT) {
            match rewrite_body(bytes) {
                Ok(Rewritten::Rewritten(rewritten)) => {
                    return Decoded::decode(&rewritten);
                }
                Ok(Rewritten::Unmapped(unmapped)) => return Read::Unmapped(unmapped),
                Ok(Rewritten::Unchanged) | Err(_) => {}
            }
        }
        Decoded::decode(bytes)
    }

    pub(crate) fn identity(&self) -> Entity {
        match self {
            Decoded::Deductive(rule) => rule.this(),
            Decoded::Inductive(rule) => rule.this(),
            Decoded::Syntax(rule) => rule.entity().clone(),
        }
    }

    /// The entity the release before this one named the rule.
    fn earlier_identity(&self) -> Option<Entity> {
        match self {
            Decoded::Deductive(rule) => Some(rule.earlier_identity()),
            Decoded::Inductive(rule) => Some(rule.earlier_identity()),
            Decoded::Syntax(_) => None,
        }
    }

    /// Write the facts installing the rule into `changes`: its body
    /// and its indexes, under its identity.
    pub(crate) fn assert_into(&self, changes: &mut Changes) {
        match self {
            Decoded::Deductive(rule) => rule.assert(changes),
            Decoded::Inductive(rule) => rule.assert(changes),
            Decoded::Syntax(rule) => (**rule).clone().assert(changes),
        }
    }

    /// What this release stores the rule as.
    pub(crate) fn stored(&self) -> Value {
        match self {
            Decoded::Deductive(rule) => rule.stored(),
            Decoded::Inductive(rule) => rule.stored(),
            Decoded::Syntax(rule) => rule.value().clone(),
        }
    }

    /// The rule, as a commit judges it.
    fn hydrated(&self) -> Hydrated {
        match self {
            Decoded::Deductive(rule) => Hydrated::Deductive(rule.clone()),
            Decoded::Inductive(rule) => Hydrated::Inductive(rule.clone()),
            Decoded::Syntax(rule) => Hydrated::Syntax(rule.clone()),
        }
    }

    /// The relations the rule concludes.
    pub(crate) fn concludes(&self) -> Vec<The> {
        match self {
            Decoded::Deductive(rule) => rule
                .conclusion()
                .with()
                .iter()
                .map(|(_, field)| field.the().clone())
                .collect(),
            Decoded::Inductive(rule) => rule
                .writes()
                .iter()
                .map(|(_, write)| write.the().clone())
                .collect(),
            Decoded::Syntax(_) => Vec::new(),
        }
    }

    /// The layer a deduction's head names, other than the primary.
    fn concludes_in(&self) -> Option<Entity> {
        let Decoded::Deductive(rule) = self else {
            return None;
        };
        let head = rule.conclusion().with();
        let layers = head
            .iter()
            .map(|(_, field)| field.descriptor().constant_layer());
        let mut layers = layers.flatten();
        layers.find(|layer| *layer != memory_layer())
    }

    /// What earlier releases named the concept the rule concludes, which their
    /// index facts name. Not found is what a release before this one named a
    /// concept with a field in a sized float, as the rule says no size now.
    pub(crate) fn earlier_conclusions(&self) -> Vec<Entity> {
        let earlier = |concept: &ConceptDescriptor| {
            vec![concept_identity_v0(concept), concept_identity_v1(concept)]
        };
        self.conclusion().map(earlier).unwrap_or_default()
    }

    /// The concept the rule concludes. One about syntax concludes none.
    fn conclusion(&self) -> Option<&ConceptDescriptor> {
        match self {
            Decoded::Deductive(rule) => Some(rule.conclusion()),
            Decoded::Inductive(rule) => Some(rule.conclusion()),
            Decoded::Syntax(_) => None,
        }
    }

    /// This rule naming `channel:` wherever it names an earlier release's
    /// loopback, `control:`, as a layer, and `channel:<name>` wherever it
    /// names `control:<name>`, in every place a rule names a layer (see
    /// [`each_layer_name`]). `None` when it names neither, and why the rule
    /// renamed is none where it does not compile.
    /// A `control:` entity the rule reads or writes as a value, not as a
    /// layer, is left as it is.
    fn renamed(&self) -> Option<Result<Self, String>> {
        let mut spelled = match self {
            Decoded::Deductive(rule) => serde_json::to_value(rule),
            Decoded::Inductive(rule) => serde_json::to_value(rule),
            Decoded::Syntax(_) => return None,
        }
        .ok()?;
        if !rename_layers(&mut spelled) {
            return None;
        }
        let renamed = match self {
            Decoded::Deductive(_) => serde_json::from_value(spelled).map(Decoded::Deductive),
            Decoded::Inductive(_) => serde_json::from_value(spelled).map(Decoded::Inductive),
            Decoded::Syntax(_) => return None,
        };
        Some(renamed.map_err(|error| error.to_string()))
    }
}

/// Why the upgrade leaves a stored body as it is.
pub(crate) enum Left {
    /// No rewriting reads it with its meaning ([`RulesUpgraded::unmapped`]).
    Unmapped(Vec<Unmapped>),
    /// It names a layer under no layer scheme
    /// ([`RulesUpgraded::unknown_layers`]).
    UnknownLayer(Entity),
    /// Its head writes what no commit lets a rule write, as said here
    /// ([`RulesUpgraded::undecodable`]).
    Refused(String),
    /// It holds no rule this release reads, or one a commit refuses, for the
    /// reason said here ([`RulesUpgraded::undecodable`]).
    Undecodable(String),
}

impl Display for Left {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            Left::Unmapped(unmapped) => {
                let unmapped: Vec<String> = unmapped.iter().map(ToString::to_string).collect();
                f.write_str(&unmapped.join("; "))
            }
            Left::UnknownLayer(layer) => write!(f, "it names {layer}, which is no layer"),
            Left::Refused(why) => f.write_str(why),
            Left::Undecodable(why) => {
                write!(f, "it holds no rule this release can store: {why}")
            }
        }
    }
}

/// A rule the upgrade writes, of a body it read.
struct Carried {
    rule: Decoded,
    /// Whether it named the earlier loopback, and names the channel now.
    renamed: bool,
    /// Whether it is no rule here, and is written to be set aside.
    placed: bool,
}

/// What the upgrade writes for the rule `read` from the body `body` stored
/// under `entity`, or why it leaves that.
fn carry(entity: &Entity, read: Decoded, body: &Value) -> Result<Carried, Left> {
    // A rule naming the earlier loopback, `control:`, or a
    // `control:<name>`, names the channel it is now.
    let (rule, renamed) = match read.renamed() {
        Some(renamed) => (renamed.map_err(Left::Undecodable)?, true),
        None => (read, false),
    };
    // A rule naming a layer under no layer scheme is refused by
    // the commit that would install it again, and with it the
    // whole upgrade: it is left as it is, and reported. Its
    // entity keeps it, beside any body that moves from there.
    if let Some(layer) = unknown_layer(&rule.hydrated()) {
        return Err(Left::UnknownLayer(layer));
    }
    // A build of 0.6 wrote a tuple's pattern under the word a
    // list's has now, so its body reads as another rule than its
    // author wrote. It is under an entity that is not that
    // rule's, and stays there, inert and reported.
    if let Value::Bytes(bytes) = body
        && rule.earlier_identity().as_ref() != Some(entity)
        && says_list(bytes)
    {
        return Err(Left::Undecodable(
            "a build before this release wrote `list` for a tuple too".to_string(),
        ));
    }
    let written = rule.stored();
    // Nor is one whose head writes what no rule may, a relation under
    // `dialog.` say, which a commit refuses as it refuses the rest. One
    // that stands as this release writes it is not written again, and
    // what it derives is set aside as it fires.
    let stands = rule.identity() == *entity && written == *body;
    if !stands
        && let Decoded::Inductive(inductive) = &rule
        && let Err(refused) = refuse_heads(&rule.identity(), inductive)
    {
        return Err(Left::Refused(refused.to_string()));
    }
    // A rule whose body, as this release writes it, a commit
    // would refuse is not installed: one body must not fail the
    // upgrade of every other rule on the branch.
    //
    // One that concludes into the channel, an earlier release's
    // deduction into `control:`, or into what is no layer, is no
    // rule here, nor is one concluding a relation Dialog-DB keeps or only the
    // notation lays (`Reserved`). It
    // is moved or rewritten all the same, and written as
    // machinery, past the commit's check, as a peer's would
    // arrive: the branch then sets it aside and reports it,
    // `dialog.rule/invalid`, and every other rule answers as
    // before ([`RulesUpgraded::set_aside`]).
    // What the upgrade writes is stored: judged as a commit judges
    // it ([`stored`](crate::rules::error::stored)), so a body the commit installing it would
    // refuse is set aside here, never left to fail every other
    // rule's upgrade.
    let placed = match stored_body(judge(&rule.identity(), &written)) {
        Ok(_) => false,
        Err(
            RuleError::ChannelConclusion { .. }
            | RuleError::Placed { .. }
            | RuleError::Reserved { .. },
        ) => true,
        Err(error) => return Err(Left::Undecodable(error.to_string())),
    };
    Ok(Carried {
        rule,
        renamed,
        placed,
    })
}

/// The entity [`Branch::migrate`] moves the rule `body` holds to, or `None`
/// where no rule is read from it.
///
/// Two bodies that an earlier release stored can be one rule here. An
/// application that withdraws its own rules by address finds with this which
/// of the stored bodies are one of them.
pub fn moved_to(body: &[u8]) -> Option<Entity> {
    Some(moved(&Value::Bytes(body.to_vec()))?.identity())
}

/// What an earlier release called the concept that the rule of `body` concludes,
/// and what it is called now.
pub(crate) fn concepts_of(body: &[u8]) -> Vec<(Entity, Entity)> {
    let rule = moved(&Value::Bytes(body.to_vec()));
    let Some(concept) = rule.as_ref().and_then(Decoded::conclusion) else {
        return Vec::new();
    };
    called(concept, &EarlierReads::of_head(body)).collect()
}

/// What earlier releases called `concept`, each beside what it is called now,
/// where that is another name.
fn called(
    concept: &ConceptDescriptor,
    floats: &EarlierReads,
) -> impl Iterator<Item = (Entity, Entity)> {
    let now = concept.this();
    let earlier = called_before(concept, floats);
    let names = earlier.into_iter().map(move |was| (was, now.clone()));
    names.filter(|(was, now)| was != now)
}

/// The rule [`Branch::migrate`] makes of the one `body` holds.
pub(crate) fn moved(body: &Value) -> Option<Decoded> {
    match Decoded::read(body) {
        Read::Rule(rule) => Some(rule.renamed().and_then(Result::ok).unwrap_or(rule)),
        Read::Unmapped(_) | Read::Undecodable(_) => None,
    }
}

/// Why [`Branch::migrate`] leaves the body `body`, stored under
/// `entity`, as it is, or `None` where it moves or rewrites the rule.
pub(crate) fn left_behind(entity: &Entity, body: &Value) -> Option<Left> {
    match Decoded::read(body) {
        Read::Rule(rule) => carry(entity, rule, body).err(),
        Read::Unmapped(unmapped) => Some(Left::Unmapped(unmapped)),
        Read::Undecodable(why) => Some(Left::Undecodable(why)),
    }
}

/// What a stored body of an earlier release is here, for a reader that writes
/// it anew rather than moving it on a branch.
pub(crate) struct Anew {
    /// The entity the rule has now.
    pub(crate) rule: Entity,
    /// Its body, as this release writes it.
    pub(crate) body: Value,
    /// What earlier releases called the concept it concludes, where that was
    /// something else, each beside what it is called now.
    pub(crate) called: Vec<(Entity, Entity)>,
}

/// The rule [`Branch::migrate`] makes of the body `bytes` stored under
/// `entity`, or why it leaves that. Whether a commit takes the rule is for the
/// caller to ask: the migration writes one that concludes where no rule may,
/// and the branch sets it aside.
pub(crate) fn anew(entity: &Entity, bytes: &[u8]) -> Result<Anew, Left> {
    let body = Value::Bytes(bytes.to_vec());
    let read = match Decoded::read(&body) {
        Read::Rule(rule) => rule,
        Read::Unmapped(unmapped) => return Err(Left::Unmapped(unmapped)),
        Read::Undecodable(why) => return Err(Left::Undecodable(why)),
    };
    let rule = carry(entity, read, &body)?.rule;
    let floats = EarlierReads::of_head(bytes);
    let concept = rule.conclusion().into_iter();
    Ok(Anew {
        rule: rule.identity(),
        body: rule.stored(),
        called: concept
            .flat_map(|concept| called(concept, &floats))
            .collect(),
    })
}

/// What earlier releases named `concept`, the conclusion of a rule whose head
/// read `reads` there.
fn called_before(concept: &ConceptDescriptor, reads: &EarlierReads) -> [Entity; 2] {
    [
        concept_identity_v0(concept),
        concept_identity_v1_of(concept, reads),
    ]
}

/// Rename, in place, `term`, where it names a layer as `naming` says,
/// from `control:` or `control:<name>` (or a prefix beginning with
/// either) to its channel. Whether it did. A bound an ordering
/// comparison orders a layer against is not renamed: it would bound
/// other names ([`RulesUpgraded::ordered_layers`]).
fn rename_layer(naming: Naming, term: &mut Json) -> bool {
    if naming == Naming::Bound {
        return false;
    }
    let Some(name) = named_mut(naming, term) else {
        return false;
    };
    let Some(rest) = name.strip_prefix(LEGACY_LOOPBACK) else {
        return false;
    };
    *name = format!("{CHANNEL}{rest}");
    true
}

/// The ordering comparisons `rule` makes of a layer variable whose truth
/// for a layer an earlier release named `control:` or `control:<name>`
/// differs from their truth for the name it has now, `channel:` or
/// `channel:<name>` ([`RulesUpgraded::ordered_layers`]). The names
/// weighed are the loopback, and each `control:<name>` the rule names,
/// as a layer or as a bound.
fn ordered_layers(rule: &Decoded) -> Vec<OrderedLayer> {
    let (head, analysis) = match rule {
        Decoded::Deductive(rule) => (Head::deductive(rule), rule.analysis()),
        Decoded::Inductive(rule) => (Head::inductive(rule), rule.analysis()),
        Decoded::Syntax(_) => return Vec::new(),
    };
    let mut orderings = Vec::new();
    each_ordering(head, analysis, &mut |constraint, side, bound| {
        orderings.push((constraint.clone(), side, bound.clone()));
    });
    if orderings.is_empty() {
        return Vec::new();
    }
    let mut mapped: Vec<Entity> = Vec::new();
    let mut map = |value: &Value| {
        if let Value::Entity(name) = value
            && name.to_string().starts_with(LEGACY_LOOPBACK)
            && !mapped.contains(name)
        {
            mapped.push(name.clone());
        }
    };
    map(&Value::Entity(legacy_loopback()));
    each_layer_named(head, analysis, &mut |place, value| {
        if place.naming() == Naming::Layer {
            map(value);
        }
    });
    for (_, _, bound) in &orderings {
        map(bound);
    }
    let mut ordered = Vec::new();
    for (constraint, side, bound) in &orderings {
        for was in &mapped {
            let Some(is) = renamed_layer(was) else {
                continue;
            };
            let held = holds(constraint, *side, &Value::Entity(was.clone()), bound);
            let holds = holds(constraint, *side, &Value::Entity(is.clone()), bound);
            let report = OrderedLayer {
                bound: bound.clone(),
                was: was.clone(),
                is,
                held,
            };
            if held != holds && !ordered.contains(&report) {
                ordered.push(report);
            }
        }
    }
    ordered
}

/// The earlier release's loopback, `control:`.
fn legacy_loopback() -> Entity {
    LEGACY_LOOPBACK
        .parse()
        .expect("the earlier loopback's name is an entity")
}

/// The name `layer`, `control:` or a `control:<name>`, has now.
fn renamed_layer(layer: &Entity) -> Option<Entity> {
    let rest = layer.to_string();
    let rest = rest.strip_prefix(LEGACY_LOOPBACK)?;
    format!("{CHANNEL}{rest}").parse().ok()
}

/// Rename every layer `spelled`, a rule's spelling as JSON, names
/// `control:` or `control:<name>`, in every place a rule names a layer
/// ([`each_layer_name`]), and a `starts-with` prefix testing a layer
/// variable that begins with one. Whether it renamed any.
fn rename_layers(spelled: &mut Json) -> bool {
    let mut renamed = false;
    each_layer_name(spelled, &mut |place, term| {
        renamed |= rename_layer(place.naming(), term);
    });
    renamed
}

/// What the concepts that rules conclude were called, and are called now.
#[derive(Default)]
pub(super) struct Concepts {
    /// Those of the rules that are stored.
    pub(super) stored: Vec<(Entity, Entity)>,
    /// Those of the rules that moved since the rules here last ran, which may
    /// be stored no longer, and what those rules were called.
    pub(super) moved: Vec<(Entity, Entity)>,
    /// What those of these rules that are stored still were called themselves.
    pub(super) rules: Vec<(Entity, Entity)>,
}

/// Withdraw every rule body `batch` holds as an earlier release stored it and
/// install the rule as this release does, in one link of the migration, and
/// carry what a person wrote of a concept to the name it has now.
pub(super) async fn convert<Env: MigrateEnv>(
    batch: TransactionBatch,
    env: &Env,
) -> Result<(TransactionBatch, RulesUpgraded, Concepts), CommitError> {
    let branch = batch.staged_view().clone();
    let sources = async {
        let sources = Selector::new().the(source_attr());
        let sources = branch.claims().select(sources).perform(env).await?;
        Ok::<_, CommitError>(sources.try_collect::<Vec<_>>().await?)
    };
    let strays = async {
        match &batch.migrating {
            Some(held) => {
                let mark = held.mark.as_ref();
                let came = (&held.arrived[..], &held.records[..]);
                let own = (held.merged, held.unsent.as_deref(), &held.replaces);
                strays(&branch, mark, came, own, env).await
            }
            None => Ok(Strays::default()),
        }
    };
    let (sources, strays) = try_join(sources, Box::pin(strays)).await?;
    let stored: BTreeSet<Entity> = sources
        .iter()
        .filter_map(|source| Some(source.to_owned().ok()?.of))
        .collect();

    let mut upgraded = RulesUpgraded::default();
    // Rules an earlier release stored that type a cycle's relation
    // twice were on the branch before the upgrade, which causes
    // nothing by moving them: they stop neither the upgrade nor any
    // other rule's, and a rule of the cycle is set aside and reported
    // (`dialog.rule/quarantined`, `dialog.rule/error`).
    let mut transaction = batch.transaction().restating();
    // What the upgrade withdraws past the gate, as machinery.
    let mut withdrawn: Vec<Instruction> = Vec::new();
    let mut conclusions: Vec<(ConceptDescriptor, EarlierReads)> = Vec::new();
    // What each concept a rule concludes was called, and those whose rule is
    // converted by this run.
    let mut concepts = Concepts::default();
    let mut converted: Vec<Entity> = Vec::new();
    let mut decoded = Vec::with_capacity(sources.len());
    // The entities that keep a body the upgrade leaves as it is: one
    // it cannot read, or whose rule it would not install.
    let mut left: Vec<Entity> = Vec::new();
    // The rules that conclude into a layer, which the upgrade writes
    // as machinery for the branch to set aside.
    let mut placed: Vec<Entity> = Vec::new();
    for view in sources {
        // What does not read as a fact, a peer's, stops no rule.
        let Ok(stored) = view.to_owned() else {
            continue;
        };
        if !is_body(&stored.is) {
            continue;
        }
        let read = match Decoded::read(&stored.is) {
            Read::Rule(Decoded::Syntax(_)) => continue,
            Read::Rule(rule) => rule,
            Read::Unmapped(unmapped) => {
                if !upgraded.unmapped.iter().any(|(of, _)| *of == stored.of) {
                    upgraded.unmapped.push((stored.of.clone(), unmapped));
                }
                left.push(stored.of);
                continue;
            }
            Read::Undecodable(_) => {
                upgraded.undecodable.push(stored.of.clone());
                left.push(stored.of);
                continue;
            }
        };
        // A bound ordering a layer is not renamed: one that may
        // match the loopback differently under its new name is
        // reported.
        let bounds = ordered_layers(&read);
        if !bounds.is_empty()
            && !upgraded
                .ordered_layers
                .iter()
                .any(|(of, _)| *of == stored.of)
        {
            upgraded.ordered_layers.push((stored.of.clone(), bounds));
        }
        let carried = match carry(&stored.of, read, &stored.is) {
            Ok(carried) => carried,
            Err(why) => {
                match why {
                    Left::UnknownLayer(layer) => {
                        let known = &mut upgraded.unknown_layers;
                        if !known.iter().any(|(of, _)| *of == stored.of) {
                            known.push((stored.of.clone(), layer));
                        }
                    }
                    Left::Unmapped(_) | Left::Refused(_) | Left::Undecodable(_) => {
                        if !upgraded.undecodable.contains(&stored.of) {
                            upgraded.undecodable.push(stored.of.clone());
                        }
                    }
                }
                left.push(stored.of);
                continue;
            }
        };
        let Carried {
            rule,
            renamed,
            placed: aside,
        } = carried;
        if aside && !placed.contains(&rule.identity()) {
            placed.push(rule.identity());
        }
        if !aside
            && rule.identity() != stored.of
            && let Some(layer) = rule.concludes_in()
        {
            upgraded.layered.push((stored.of.clone(), layer));
        }
        if renamed && !upgraded.renamed.contains(&stored.of) {
            upgraded.renamed.push(stored.of.clone());
        }
        if matches!(&stored.is, Value::Bytes(bytes) if holds_single_float(bytes))
            && !upgraded.sized_floats.contains(&stored.of)
        {
            upgraded.sized_floats.push(stored.of.clone());
        }
        decoded.push((stored, rule));
    }
    // The entities that hold a body stored under its identity. The
    // release before this one gave rules that differ only in the
    // layer they read one entity, that of the rule reading in any
    // layer, so such an entity may hold that rule beside others
    // that belong elsewhere: those move, and the rule that belongs
    // there keeps its facts. An entity holding a body the upgrade
    // leaves as it is keeps its facts too: only the bodies that move
    // are withdrawn from it.
    let kept: Vec<Entity> = decoded
        .iter()
        .filter(|(stored, rule)| rule.identity() == stored.of)
        .map(|(stored, _)| stored.of.clone())
        .chain(left)
        .collect();
    // The rules whose own body, as this release writes it, is stored
    // under their identity, which is all an uninstall leaves of one.
    let own: Vec<Entity> = decoded
        .iter()
        .filter(|(stored, rule)| rule.identity() == stored.of && rule.stored() == stored.is)
        .map(|(stored, _)| stored.of.clone())
        .collect();
    let uninstalls = |of: &Entity, identity: &Entity| identity != of && own.contains(identity);
    // What is said of each entity that no rule stays under, and of each that
    // may hold what is left of an uninstalled rule, and the concepts
    // marked transient: read together, so that a replica that holds a part of
    // the branch waits for none of the rules by itself.
    let mut moving: Vec<Entity> = decoded
        .iter()
        .filter(|(stored, rule)| rule.identity() != stored.of && !kept.contains(&stored.of))
        .map(|(stored, _)| stored.of.clone())
        .collect();
    for (stored, rule) in &decoded {
        let identity = rule.identity();
        if uninstalls(&stored.of, &identity) {
            moving.extend([stored.of.clone(), identity]);
        }
    }
    moving.sort();
    moving.dedup();
    let facts = try_join_all(moving.into_iter().map(async |of| {
        // Its source maps are kept apart from it.
        let said = [Selector::new().of(of.clone()), maps_of(&of)].map(async |of_rule| {
            let facts = branch.claims().select(of_rule).perform(env).await?;
            let facts: Vec<FactView> = facts.try_collect().await?;
            let facts = facts.iter().filter_map(|fact| fact.to_owned().ok());
            Ok::<_, CommitError>(facts.collect::<Vec<Fact>>())
        });
        let facts = try_join_all(said).await?.concat();
        Ok::<_, CommitError>((of, facts))
    }));
    let marks = async {
        let marks = Selector::new().the(transient_attr());
        let marks = branch.claims().select(marks).perform(env).await?;
        let marks: BTreeSet<Entity> = marks
            .and_then(async |fact| Ok(fact.to_owned()?.of))
            .try_collect()
            .await?;
        Ok::<_, CommitError>(marks)
    };
    let (facts, marks) = try_join(facts, marks).await?;
    let mut facts: BTreeMap<Entity, Vec<Fact>> = facts.into_iter().collect();
    // A rule uninstalled here stays so, whatever body the uninstall
    // could not find: one under an entity that does not say what the
    // rule concludes. One that does say so is in force there for the
    // release that wrote it, and moves.
    let (gone, decoded): (Vec<_>, Vec<_>) = decoded.into_iter().partition(|(stored, rule)| {
        let identity = rule.identity();
        if !uninstalls(&stored.of, &identity) {
            return false;
        }
        let said = |of: &Entity| facts.get(of).map(Vec::as_slice).unwrap_or_default();
        let concluded = concludes(rule);
        let installed = said(&identity).iter().any(|fact| installs_by(&fact.the));
        let found = said(&stored.of)
            .iter()
            .any(|fact| concluded.contains(&(fact.the.clone(), fact.is.clone())));
        !installed && !found
    });
    for (stored, rule) in gone {
        transaction = transaction.retract(statement(source_attr(), stored.of.clone(), stored.is));
        upgraded.uninstalled.push((stored.of, rule.identity()));
    }
    // Every rule to install, asserted only once every withdrawal is
    // in: an entity the upgrade empties may be the identity of a
    // rule it moves there, and rules that conclude alike share index
    // facts, so a withdrawal after the install would take the
    // installed rule's indexes with it, depending on which entity
    // the upgrade reached first. Withdrawn first, they are written
    // back whatever the order.
    let mut installs: Vec<Decoded> = Vec::new();
    // A rule that was removed where the device that moved it did not know of
    // it, unless a body of it is stored here still.
    let held = strays.names.iter().filter(|(_, to)| stored.contains(to));
    concepts.rules = held.cloned().collect();
    concepts.moved = strays.names;
    let mut removed = strays.removed;
    removed.retain(|rule| {
        let mut bodies = decoded.iter().filter(|(_, body)| body.identity() == *rule);
        bodies.all(|(stored, _)| stored.of == *rule)
    });
    // What was said of a rule that moves, by the entity it moves
    // from: it is no part of the rule, so it is moved beside it.
    let mut said: Vec<(Entity, CorpusRelation, Value)> = Vec::new();
    for (stored, rule) in decoded {
        let identity = rule.identity();
        let concluded = rule.conclusion().map(ConceptDescriptor::this);
        if let Some(concept) = rule.conclusion() {
            let floats = match &stored.is {
                Value::Bytes(bytes) => EarlierReads::of_head(bytes),
                _ => EarlierReads::default(),
            };
            let known = |(known, read): &(ConceptDescriptor, _)| {
                *read == floats && known.this() == concept.this()
            };
            if !conclusions.iter().any(known) {
                conclusions.push((concept.clone(), floats));
            }
        }
        if removed.contains(&identity) {
            transaction = match rule {
                Decoded::Deductive(rule) => transaction.retract(rule),
                Decoded::Inductive(rule) => transaction.retract(rule),
                Decoded::Syntax(rule) => transaction.retract(*rule),
            };
            upgraded.uninstalled.push((stored.of, identity));
            continue;
        }
        if identity == stored.of {
            // Under its identity: rewritten if its body is in an
            // earlier format, which is any body other than the one
            // this release writes.
            if rule.stored() == stored.is {
                continue;
            }
            converted.extend(concluded);
            transaction = transaction.retract(statement(
                source_attr(),
                stored.of.clone(),
                stored.is.clone(),
            ));
            installs.push(rule);
            if !upgraded.rewritten.contains(&stored.of) {
                upgraded.rewritten.push(stored.of.clone());
            }
            continue;
        }
        converted.extend(concluded);
        // Where a rule stays under the entity, every body that moves
        // is withdrawn from it, each on its own: one rule may have
        // left more than one body there (in two formats, say), and a
        // body left behind beside the rule that stays would be
        // reported there for good. The entity keeps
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
            for fact in facts.remove(&stored.of).unwrap_or_default() {
                // A name an effect was stored with while it was part
                // of its body is said of the rule as any name is.
                // It was a symbol there, and is the entity a keyword is.
                if fact.the == name_attr() {
                    match keyword(&fact.is) {
                        Some(name) => {
                            said.push((stored.of.clone(), META_NAME.parse()?, name));
                        }
                        None => upgraded.misnamed.push((stored.of.clone(), fact.is.clone())),
                    }
                }
                let the = fact.the.as_str();
                if !the.starts_with(RULE_FACTS) {
                    // A comment, a name, a source map, or what an application
                    // or a peer says of the rule. A value no commit writes,
                    // which a peer's may be, stays: it stops no rule.
                    let again = Change::Assert(fact.is.clone(), Cardinality::Many);
                    if refuse_unwritable([&again].into_iter()).is_err() {
                        continue;
                    }
                    said.push((stored.of.clone(), fact.the.clone(), fact.is.clone()));
                    if by_machinery(the) {
                        withdrawn.push(Instruction::Retract(fact));
                    } else {
                        transaction = transaction.retract(statement(fact.the, fact.of, fact.is));
                    }
                    continue;
                }
                // A fact under `dialog.rule/` that is no rule's
                // storage, `dialog.rule/x`, which v0.5.0 let an
                // application write and a peer can, is withdrawn as
                // machinery after the upgrade's commit; a rule's
                // storage is withdrawn in it, as the engine's own,
                // before what it installs.
                if !is_rule_storage(fact.the.as_str()) {
                    withdrawn.push(Instruction::Retract(fact));
                    continue;
                }
                transaction = transaction.retract(statement(fact.the, fact.of, fact.is));
            }
        }
        // Nothing else says later that an earlier release wrote it.
        let from = Value::Entity(stored.of.clone());
        let mark = (stored.of.clone(), moved_from_attr(), from);
        if matches!(stored.is, Value::Bytes(_)) && !said.contains(&mark) {
            said.push(mark);
        }
        installs.push(rule);
        upgraded.reinstalled.push((stored.of.clone(), identity));
    }
    for rule in &installs {
        if placed.contains(&rule.identity()) {
            if !upgraded.set_aside.contains(&rule.identity()) {
                upgraded.set_aside.push(rule.identity());
            }
            let mut body = Changes::new();
            rule.assert_into(&mut body);
            withdrawn.extend(body.into_instructions());
            continue;
        }
        transaction = match rule {
            Decoded::Deductive(rule) => transaction.assert(rule),
            Decoded::Inductive(rule) => transaction.assert(rule),
            Decoded::Syntax(rule) => transaction.assert((**rule).clone()),
        };
    }
    // What another device's migration did not know of. An entity that holds a
    // body still is moved above, with all that is said of it, and a rule that
    // is no longer stored takes nothing.
    let mut takes = strays.withdrawn;
    let mut again: Vec<Fact> = Vec::new();
    for (fact, to) in strays.left {
        let writes = Change::Assert(fact.is.clone(), Cardinality::Many);
        if stored.contains(&fact.of)
            || !stored.contains(&to)
            || removed.contains(&to)
            || refuse_unwritable([&writes].into_iter()).is_err()
        {
            continue;
        }
        let (the, is) = (fact.the.clone(), fact.is.clone());
        again.push(Fact { the, of: to, is });
        takes.push(fact);
    }
    for fact in takes {
        if by_machinery(fact.the.as_str()) {
            withdrawn.push(Instruction::Retract(fact));
        } else {
            transaction = transaction.retract(statement(fact.the, fact.of, fact.is));
        }
    }
    // Written once every withdrawal is in, as the rules are.
    for (from, the, is) in said {
        for (_, to) in upgraded.reinstalled.iter().filter(|(of, _)| *of == from) {
            let of = match is_source_storage(the.as_str()) {
                true => maps_at(to),
                false => to.clone(),
            };
            let (the, is) = (the.clone(), is.clone());
            again.push(Fact { the, of, is });
        }
    }
    for fact in again {
        if by_machinery(fact.the.as_str()) {
            withdrawn.push(Instruction::Assert(fact, Cardinality::Many));
        } else {
            transaction = transaction.assert(statement(fact.the, fact.of, fact.is));
        }
    }
    // A transient marker under a concluded concept's earlier
    // identities, moved to its current one.
    for (concept, floats) in conclusions {
        for (earlier, current) in called(&concept, &floats) {
            let renamed = (earlier.clone(), current.clone());
            if !concepts.stored.contains(&renamed) {
                if converted.contains(&current) {
                    upgraded.concepts.push(renamed.clone());
                }
                concepts.stored.push(renamed);
            }
            if upgraded.remarked.iter().any(|(of, _)| *of == earlier) {
                continue;
            }
            if !marks.contains(&earlier) {
                continue;
            }
            transaction = transaction
                .retract(Transient(earlier.clone()))
                .assert(Transient(current.clone()));
            upgraded.remarked.push((earlier, current.clone()));
        }
    }
    let mut batch = Box::pin(transaction.commit().perform(env)).await?;
    if !withdrawn.is_empty() {
        let view = batch.staged_view();
        Box::pin(
            Commit::new(view, stream::iter(withdrawn))
                .machinery()
                .perform(env),
        )
        .await?;
        batch.adopt();
    }
    Ok((batch, upgraded, concepts))
}

/// The entity the keyword is that `name`, a rule's `dialog.rule/name`,
/// spells: `None` where it is no symbol, or one no keyword spells, which a
/// peer alone wrote.
pub(crate) fn keyword(name: &Value) -> Option<Value> {
    let Value::Symbol(name) = name else {
        return None;
    };
    format!("{name}:").parse().ok().map(Value::Entity)
}

/// Whether what is said of a rule by `the` is written past a commit's check:
/// a name under `dialog.` no statement writes, and a source map, which a commit
/// takes of a rule it installs alone.
fn by_machinery(the: &str) -> bool {
    is_source_storage(the) || is_reserved(the) && !is_engine_written(the)
}

/// A rule fact as a statement, written as the engine's own, under
/// cardinality many, the cardinality rule facts are written under.
fn statement(the: CorpusRelation, of: Entity, is: Value) -> RuleFact {
    RuleFact { the, of, is }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Decoded, OrderedLayer, ordered_layers};
    use dialog_corpus::Value;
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
            .expect("it names control: as a layer")
            .map_err(anyhow::Error::msg)?;
        let expected = rule("channel:mail", "channel:")?;
        assert_eq!(renamed.stored(), expected.stored());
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

    /// A layer a premise's term names is renamed as one a descriptor
    /// names: an attribute premise's `in` under `when` and `unless`, an
    /// equality setting a layer variable, and the prefix a `starts-with`
    /// tests a layer variable against. An equality setting a value is
    /// left as it is.
    #[dialog_common::test]
    fn it_renames_control_in_a_premises_terms() -> anyhow::Result<()> {
        let var = |name: &str| serde_json::json!({ "?": { "name": name } });
        let read = |is: serde_json::Value, layer: serde_json::Value| {
            serde_json::json!({
                "assert": { "the": { "symbol:": "cmd.ping/target" }, "cardinality": "many" },
                "where": { "of": var("this"), "is": is, "in": layer }
            })
        };
        let rule = |named: &str, prefix: &str| -> anyhow::Result<Decoded> {
            Ok(Decoded::Inductive(serde_json::from_value(
                serde_json::json!({
                    "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity", "in": "session:tab" } } },
                    "when": [
                        read(var("seen"), serde_json::json!(named)),
                        read(var("value"), var("at")),
                        { "assert": "==", "where": { "this": var("at"), "is": named } },
                        { "assert": "==", "where": { "this": var("value"), "is": "control:" } },
                        { "assert": "starts-with", "where": { "of": var("at"), "prefix": { "text:": prefix } } },
                        { "assert": "coalesce", "where": { "source": var("at"), "fallback": "memory:", "is": named } },
                        // A bound is left as it is, whatever the rest.
                        { "assert": ">=", "where": { "of": var("at"), "with": "control:" } }
                    ],
                    "unless": [read(serde_json::json!({ "?": {} }), serde_json::json!(named))]
                }),
            )?))
        };
        let renamed = rule("control:mail", "control:")?
            .renamed()
            .expect("it names control: as a layer")
            .map_err(anyhow::Error::msg)?;
        let expected = rule("channel:mail", "channel:")?;
        assert_eq!(renamed.stored(), expected.stored());
        assert_ne!(
            renamed.identity(),
            rule("control:mail", "control:")?.identity(),
            "a term is part of the rule's identity"
        );
        assert!(renamed.renamed().is_none(), "renamed once");
        let control = Value::Entity("control:".parse()?);
        assert_eq!(
            ordered_layers(&renamed),
            vec![OrderedLayer {
                bound: control.clone(),
                was: "control:".parse()?,
                is: "channel:".parse()?,
                held: true,
            }],
            "`?at >= control:` held of control: and not of channel:"
        );
        // A rule naming `control:` in a bound alone is not renamed, and
        // is reported.
        let bounded = Decoded::Inductive(serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "seen": { "the": "log/seen", "as": "Entity" } } },
            "when": [
                read(var("seen"), var("at")),
                { "assert": ">", "where": { "of": { "entity:": "control:mail" }, "with": var("at") } },
                // Holds or fails of `control:mail` and `channel:mail`
                // alike: `channel:mail` orders before `control:mail`.
                { "assert": "<", "where": { "of": { "entity:": "control:mail" }, "with": var("at") } }
            ]
        }))?);
        assert!(bounded.renamed().is_none(), "a bound is not renamed");
        assert_eq!(
            ordered_layers(&bounded),
            vec![OrderedLayer {
                bound: Value::Entity("control:mail".parse()?),
                was: "control:mail".parse()?,
                is: "channel:mail".parse()?,
                held: false,
            }],
            "`control:mail > ?at` did not hold of control:mail and holds of channel:mail"
        );
        Ok(())
    }
}
