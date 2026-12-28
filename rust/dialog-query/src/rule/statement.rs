//! Rules as [`Statement`]s: the `dialog.rule/*` storage vocabulary and
//! the lowering that installs a rule by plain assertion.
//!
//! A rule *is* its facts: asserting a [`DeductiveRule`] or an
//! [`InductiveRule`] into any [`Update`] target stages the
//! `dialog.rule/*` claims that persist it, and retracting the same rule
//! erases them — install and uninstall are ordinary writes, no dedicated
//! API. The kind decides the fact shape:
//!
//! - deductive: the `derives` head index resolution finds the rule by,
//!   one entry per attribute its conclusion carries, the `conclusion`
//!   concept it was written against, the `source` body, and the `reads`
//!   reverse index over the body's attributes;
//! - inductive: the shared `source` body, the `induces` head index,
//!   and the `on` trigger index commit-time dispatch probes by touched
//!   attribute.
//!
//! The rule entity is the content address of its canonical body, which
//! is what makes these facts safe to accept from the ordinary write
//! path: a reader verifies the decoded body against the entity it was
//! stored under and treats mismatched entries as inert.

use std::collections::BTreeSet;
use std::sync::LazyLock;

use crate::attribute::The;
use crate::corpus::{Entity, Value};
use crate::proposition::shaped::Reads;
use crate::rule::{DeductiveRule, InductiveRule, Rule};
use crate::{Proposition, Statement, Update, the};
use dialog_corpus::tree::{META, is_engine_written, is_rule_storage};
use dialog_corpus::{NameShape, Relation as CorpusRelation, Symbol};

/// The `dialog.rule/source` body attribute, validated at compile time.
/// Shared by both rule kinds — hydration dispatches on the decoded
/// descriptor's head field.
pub fn source_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/source").into());
    THE.clone()
}

/// The `dialog.rule/conclusion` index attribute, validated at compile time.
pub fn conclusion_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/conclusion").into());
    THE.clone()
}

/// The `dialog.rule/induces` index attribute: one claim per relation an
/// inductive rule's writes assert or retract, valued `on:<domain>/<name>`
/// (see [`induces_entities`]). Kept apart from the deductive indexes so
/// deductive resolution never hydrates (and discards) an inductive
/// rule.
pub fn induces_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/induces").into());
    THE.clone()
}

/// The `dialog.rule/on` trigger-index attribute: one claim per attribute an
/// inductive rule's premises read, valued `on:<domain>/<name>`.
/// This is the index commit-time dispatch probes by touched attribute. An
/// effect is under every attribute it reads, as any rule is, and fires on
/// its [trigger](trigger_attr) alone, which dispatch reads from its body.
pub fn on_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/on").into());
    THE.clone()
}

/// The `dialog.rule/name` attribute: what an effect was called, a symbol,
/// while its name was part of its body. Nothing writes it now, a name
/// being a fact of [`META_NAME`](dialog_corpus::tree::META_NAME); it is
/// read so that an effect stored so is found by its name, and moved with
/// it by an upgrade.
pub fn name_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/name").into());
    THE.clone()
}

/// The `dialog.rule/trigger` attribute: the attribute an inductive rule
/// written as an effect fires on, by its identifier, a symbol, beside its
/// body, which holds it too. An effect is listed by it. An effect that needs two commands is under each
/// of them ([`InductiveRule::triggers`]).
pub fn trigger_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/trigger").into());
    THE.clone()
}

/// The `dialog.rule/reads` reverse index for *deductive* rules: one claim
/// per attribute the rule's body names, valued `on:<domain>/<name>`.
/// Commit-time dispatch composes these at probe time to close the
/// trigger footprint over derivation — a base-fact write reaches
/// inductive rules premised on the concepts it (transitively)
/// supports. Per-rule and derived from the rule's own immutable body,
/// so an entry is never stale; the closure itself is never stored.
pub fn reads_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/reads").into());
    THE.clone()
}

/// The `dialog.rule/derives` head index for *deductive* rules: one claim
/// per attribute the rule's conclusion carries, valued
/// `on:<domain>/<name>`. Resolution probes it per attribute, so a rule
/// is found by every concept selecting any attribute it derives, not
/// only by the concept it was written against.
pub fn derives_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/derives").into());
    THE.clone()
}

/// The `dialog.rule/operator` index attribute: one claim per operator whose
/// forms a rule about syntax reads, valued `operator:<name>`
/// ([`operator_entity`](crate::definition::syntax::operator_entity)). A compile
/// finds the rules of a form by it.
pub fn operator_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/operator").into());
    THE.clone()
}

/// The attributes a stored rule is found by: what a deduction derives, what an
/// effect reads, and the operator of a rule about syntax. Each kind is found by
/// one of them.
pub fn finding_attrs() -> [CorpusRelation; 3] {
    [derives_attr(), on_attr(), operator_attr()]
}

/// The attributes a stored rule is indexed by: every fact a rule is stored as
/// but its body. A document's `(uninstall rule:…)` takes these alone. The body
/// stays to be read, and no read, dispatch or compile comes to it.
pub fn index_attrs() -> [CorpusRelation; 7] {
    [
        conclusion_attr(),
        derives_attr(),
        reads_attr(),
        induces_attr(),
        on_attr(),
        trigger_attr(),
        operator_attr(),
    ]
}

/// The `dialog.rule/quarantined` attribute: a rule the program analysis
/// sets aside, valued with the concept whose cycle it closed. Never
/// stored: a branch answers it from the rules its layers hold, so it
/// moves as rules are installed and retracted.
pub fn quarantined_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/quarantined").into());
    THE.clone()
}

/// The `dialog.rule/invalid` attribute: a stored rule body a branch does
/// not read, valued with why. A rule in a format older than this
/// release reads is waiting for `Branch::upgrade_rules`; one in a newer
/// format, for a newer release; one that does not decode, or is stored
/// under an identity it does not hash to, is not a rule. None of them
/// is evaluated, and no query fails over one. Where such a body stands
/// beside the rule's own, the rule is evaluated as if it were not there,
/// and the reason begins with `beside`. Never stored: a branch
/// answers it from the rule bodies its layers hold.
pub fn invalid_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/invalid").into());
    THE.clone()
}

/// The `dialog.rule/dormant` attribute: an effect a branch holds that
/// fires on nothing, its trigger's claim revoked, valued with the
/// trigger, a symbol. It stays installed, its identity unchanged, and
/// wakes when the claim is declared again. Never stored: a branch answers
/// it from the revocations, the declarations and the effects it holds,
/// so a peer's revocation or declaration moves it as it arrives.
pub fn dormant_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/dormant").into());
    THE.clone()
}

/// The `dialog.rule/error` attribute: a rule a branch holds and does not
/// evaluate, valued with the diagnostic, its kind first (`older`,
/// `newer`, `forged`, `undecodable`, `ill-typed`, `cycle`), and `beside`
/// for another body stored under the entity of a rule that is evaluated
/// by its own. It answers
/// every rule `dialog.rule/invalid` and `dialog.rule/quarantined` answer,
/// as one kind of thing: a rule that did not compile here. Never stored:
/// a branch answers it from the rules its layers hold.
pub fn error_attr() -> CorpusRelation {
    static THE: LazyLock<CorpusRelation> = LazyLock::new(|| the!("dialog.rule/error").into());
    THE.clone()
}

/// The `on:<domain>/<name>` trigger-index entity for an attribute.
/// Derivable from a runtime instruction alone — no schema lookup —
/// which is what keeps dispatch probing cheap.
pub fn on_entity(attribute: &CorpusRelation) -> Option<Entity> {
    format!("on:{attribute}").parse().ok()
}

/// What a rule reaches through one concept field: a single attribute,
/// or one keyed half of a domain. Induction tracks a rule's reach in
/// these units — the attributes a stimulus touches, the attributes a
/// premise reads, the attributes a head writes — and a fact is inside
/// a reach when the reach [`covers`](Reach::covers) its attribute.
///
/// The trigger index stores one `on:` entity per reach: an attribute's
/// own `on:<domain>/<name>`, and for a domain half a cover key,
/// `on:<domain>/_position` or `on:<domain>/_symbol`, spelled with a
/// leading underscore so it can never collide with a stored name
/// (symbols begin with a letter, positions with an uppercase one). A
/// touched attribute probes both its own key and its half's cover
/// key, so a rule reading a collection wakes for any member write.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reach {
    /// One relation.
    Relation(CorpusRelation),
    /// Every attribute of `domain` whose name has `shape`.
    Domain {
        /// The domain the attributes share.
        domain: Symbol,
        /// Which half of the domain.
        shape: NameShape,
    },
}

/// What the rule indexes call the half of a domain whose names have
/// `shape`: no stored name begins so.
pub(crate) fn half_name(shape: NameShape) -> &'static str {
    match shape {
        NameShape::Position => "_position",
        NameShape::Symbol => "_symbol",
    }
}

/// How the name of the entries of one half of a domain ends, after the
/// half's own ([`Reach::entries_name`]).
const ENTRIES: char = '*';

impl Reach {
    /// What a rule reading every entry of a domain half is said to read
    /// beside the half's own name: the relations that are its entries,
    /// which rules concluding one by its own name conclude. No index is
    /// spelled so ([`RuleNames`](crate::session::RuleNames)).
    pub(crate) fn entries_name(shape: NameShape) -> &'static str {
        match shape {
            NameShape::Position => "_position*",
            NameShape::Symbol => "_symbol*",
        }
    }

    /// The domain half whose entries `name` names, where it is a name of
    /// some.
    pub fn of_entries(name: &str) -> Option<Reach> {
        let (domain, half) = name.strip_suffix(ENTRIES)?.split_once('/')?;
        let shapes = [NameShape::Position, NameShape::Symbol];
        Some(Reach::Domain {
            shape: shapes.into_iter().find(|at| half_name(*at) == half)?,
            domain: domain.parse().ok()?,
        })
    }

    /// The reach of a concept field.
    pub fn of(relation: &The) -> Reach {
        match relation {
            The::Relation(the) => Reach::Relation(the.into()),
            The::Collection { domain, keyed } => Reach::Domain {
                domain: domain.clone(),
                shape: NameShape::from(*keyed),
            },
        }
    }

    /// The cover key for one half of a domain.
    fn cover_entity(domain: &str, shape: NameShape) -> Option<Entity> {
        format!("on:{domain}/{}", half_name(shape)).parse().ok()
    }

    /// Whether `attribute` is inside this reach.
    pub fn covers(&self, attribute: &CorpusRelation) -> bool {
        match self {
            Reach::Relation(the) => the == attribute,
            Reach::Domain { domain, shape } => attribute
                .split()
                .is_ok_and(|(of, name)| &of == domain && name.shape() == *shape),
        }
    }

    /// Whether the two reaches share an attribute.
    pub fn overlaps(&self, other: &Reach) -> bool {
        match (self, other) {
            (Reach::Relation(the), other) | (other, Reach::Relation(the)) => other.covers(the),
            (Reach::Domain { .. }, Reach::Domain { .. }) => self == other,
        }
    }

    /// The domain half this reach is in: a relation's, the half of its
    /// domain its name's shape is in; a domain half, itself. `None` for
    /// a relation that does not split.
    pub fn half(&self) -> Option<Reach> {
        match self {
            Reach::Relation(the) => {
                let (domain, name) = the.split().ok()?;
                Some(Reach::Domain {
                    domain,
                    shape: name.shape(),
                })
            }
            Reach::Domain { .. } => Some(self.clone()),
        }
    }

    /// The trigger-index entity a rule is filed under for this reach.
    pub fn on_entity(&self) -> Option<Entity> {
        match self {
            Reach::Relation(the) => on_entity(the),
            Reach::Domain { domain, shape } => Self::cover_entity(domain.as_str(), *shape),
        }
    }

    /// The keys rules naming a fact inside this reach are filed under:
    /// those deriving one (`dialog.rule/derives`), which a reader of it
    /// asks for, and those reading or watching one (`dialog.rule/reads`,
    /// `dialog.rule/on`), which a change of it wakes.
    ///
    /// The relation `l/title` and the entry `title` of the keyed
    /// collection `l` are one fact under two names, so a rule concluding
    /// it is filed under either. A relation has its own key and its
    /// collection's; a collection its own, and the range of the keys of
    /// the relations that are entries of it.
    pub fn filed_under(&self) -> FiledUnder {
        FiledUnder {
            keys: self.probes(),
            entries: match self {
                Reach::Relation(_) => None,
                Reach::Domain { domain, shape } => Self::entry_keys(domain.as_str(), *shape),
            },
        }
    }

    /// The first key an entry of this half of `domain` can be filed under,
    /// and the first one after them all. A name of the other half, and the
    /// half's own cover key, sort outside of them.
    fn entry_keys(domain: &str, shape: NameShape) -> Option<(Entity, Entity)> {
        let (first, after) = match shape {
            NameShape::Position => ('A', '_'),
            NameShape::Symbol => ('a', '~'),
        };
        let key = |edge: char| format!("on:{domain}/{edge}").parse().ok();
        Some((key(first)?, key(after)?))
    }

    /// The trigger-index entities a touched reach probes: an attribute
    /// probes its own key and its half's cover key, so both a rule
    /// reading that attribute and a rule reading the collection it
    /// belongs to are found; a domain half probes its cover key.
    pub fn probes(&self) -> Vec<Entity> {
        match self {
            Reach::Relation(the) => {
                let mut probes = Vec::new();
                probes.extend(on_entity(the));
                if let Ok((domain, name)) = the.split() {
                    probes.extend(Self::cover_entity(domain.as_str(), name.shape()));
                }
                probes
            }
            Reach::Domain { .. } => self.on_entity().into_iter().collect(),
        }
    }
}

/// The keys the rules naming a fact inside a reach are filed under
/// ([`Reach::filed_under`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiledUnder {
    /// The keys known by the reach alone.
    pub keys: Vec<Entity>,
    /// Of a keyed collection, the range its entries' own keys lie in: from
    /// the first, to before the second.
    pub entries: Option<(Entity, Entity)>,
}

impl FiledUnder {
    /// Which of `known` are of these keys, in order.
    pub fn among<'k>(&self, known: &'k BTreeSet<Entity>) -> Vec<&'k Entity> {
        let entries = self
            .entries
            .iter()
            .flat_map(|(first, after)| known.range(first..after));
        self.keys
            .iter()
            .filter_map(|key| known.get(key))
            .chain(entries)
            .collect()
    }
}

/// The reach of a premise that reads an attribute directly, an
/// attribute read or an optional one: the relation it names, when that
/// is a constant relation. `None` for every other premise, and for a
/// direct read whose relation is a variable (or a constant that is no
/// relation), which has no reach a write could be matched against; an
/// inductive rule refuses such a read as it compiles
/// ([`TypeError::UnnamedRelation`](crate::error::TypeError::UnnamedRelation)).
pub fn direct_reach(proposition: &Proposition) -> Option<Reach> {
    let the = match proposition {
        Proposition::Attribute(query) => query.the(),
        Proposition::OptionalAttribute(query) => query.query().the(),
        Proposition::Shaped(shaped) => match shaped.reads()? {
            Reads::Relation(the) => the,
            Reads::Entry(entry) => return Some(Reach::Relation(entry)),
            Reads::Collection(the) => return Some(Reach::of(the)),
        },
        _ => return None,
    };
    match the.as_constant() {
        Some(Value::Symbol(relation)) => Some(Reach::Relation(relation.clone())),
        _ => None,
    }
}

/// The `on:` entities for the attributes a set of propositions read:
/// every field of a concept premise, and the relation of a premise that
/// reads an attribute directly (see [`direct_reach`]). Formula,
/// constraint and resolver premises contribute nothing.
fn premise_trigger_entities<'p>(
    propositions: impl Iterator<Item = &'p Proposition>,
) -> BTreeSet<Entity> {
    let mut entities = BTreeSet::new();
    for proposition in propositions {
        if let Proposition::Concept(query) = proposition {
            for (_, field) in query.predicate.with().iter() {
                if let Some(entity) = Reach::of(field.the()).on_entity() {
                    entities.insert(entity);
                }
            }
        } else if let Some(entity) = direct_reach(proposition).and_then(|reach| reach.on_entity()) {
            entities.insert(entity);
        }
    }
    entities
}

/// The trigger-index entities for an inductive rule: one per attribute
/// any premise reads, through a concept or directly, `when` and
/// `unless` alike. `unless`
/// premises are indexed because a *retraction* can newly enable a rule
/// (the guard it failed on clears). A rule written with a trigger is
/// indexed alike: what it fires on is decided where it is dispatched, so
/// an index an older release or a peer wrote decides nothing.
pub fn on_entities(rule: &InductiveRule) -> BTreeSet<Entity> {
    let descriptor = rule.descriptor().induce;
    premise_trigger_entities(descriptor.when.iter().chain(descriptor.unless.iter()))
}

/// The trigger-index entities of the premises an inductive rule reads
/// where they must hold, `when`: what an effect's trigger is one of.
pub fn when_entities(rule: &InductiveRule) -> BTreeSet<Entity> {
    premise_trigger_entities(rule.descriptor().induce.when.iter())
}

/// The head-index entities for an inductive rule: one per relation any
/// of its writes asserts or retracts, the reach entity a relation's
/// `on` key is. Stored as `dialog.rule/induces`.
pub fn induces_entities(rule: &InductiveRule) -> BTreeSet<Entity> {
    rule.writes()
        .iter()
        .filter_map(|(_, write)| Reach::of(write.the()).on_entity())
        .collect()
}

/// The reverse-index entities for a deductive rule's body: one per
/// attribute any premise reads, through a concept or directly. Stored
/// as `dialog.rule/reads` so dispatch can walk base attribute →
/// deductive rules reading it → their conclusions, closing the trigger
/// footprint over derivation. A direct read whose relation is a
/// variable has no entry: a write to whatever relation it binds does
/// not reach the rules reading this one's conclusion.
pub fn reads_entities(rule: &DeductiveRule) -> BTreeSet<Entity> {
    let descriptor = rule.descriptor();
    premise_trigger_entities(descriptor.when.iter().chain(descriptor.unless.iter()))
}

/// The head-index entities for a deductive rule: one per attribute of
/// its conclusion. Stored as `dialog.rule/derives` so resolution can
/// find, for one attribute, every rule deriving it, whatever concept
/// the rule was written against.
pub fn derives_entities(rule: &DeductiveRule) -> BTreeSet<Entity> {
    head_entities(rule.conclusion())
}

/// The head-index entities of a concept: the reach entity of each of
/// its attributes, as [`derives_entities`] records them for a rule
/// concluding it.
pub fn head_entities(concept: &crate::ConceptDescriptor) -> BTreeSet<Entity> {
    concept
        .with()
        .iter()
        .filter_map(|(_, field)| Reach::of(field.the()).on_entity())
        .collect()
}

/// What an inductive rule is listed by, where it is written with a
/// trigger: the values of its `dialog.rule/trigger`, symbols
/// ([`InductiveRule::triggers`]).
fn triggers(rule: &InductiveRule) -> impl Iterator<Item = Value> {
    // Each was checked as a relation's name when the rule was labeled or
    // its body decoded (`InductiveRule::labeled`), by a parse stricter
    // than this one, or is a relation a premise reads.
    rule.triggers().map(|trigger| {
        Value::Symbol(
            trigger
                .parse::<CorpusRelation>()
                .expect("a trigger is a relation's name, checked when it is set"),
        )
    })
}

/// One fact of a rule's storage (`dialog.rule/source` and the indexes
/// beside it, [`dialog_corpus::tree::RULE_STORAGE`]), written as the
/// engine's own ([`Update::record`]): what an upgrade or an `(uninstall
/// rule:…)` withdraws one fact at a time, having read it from a branch.
/// A fact of a rule's source map
/// ([`dialog_corpus::tree::SOURCE_STORAGE`]) is withdrawn as the engine's
/// own too, but asserted as an application's: no rule a commit installs
/// carries a map, so a map asserted one fact at a time is no rule's. What
/// is said of a definition ([`dialog_corpus::tree::META`]) is written and
/// withdrawn as the engine's own, so that an upgrade moves it with its
/// rule. The engine's report of a rule (`dialog.rule/set-aside`), where a
/// peer stored one, is withdrawn as the engine's own and asserted as an
/// application's. A fact under any other attribute is written as an
/// application's, so a commit refuses it where its attribute is reserved.
#[derive(Debug, Clone, PartialEq)]
pub struct RuleFact {
    /// The attribute.
    pub the: CorpusRelation,
    /// The rule's entity.
    pub of: Entity,
    /// The value.
    pub is: Value,
}

impl Statement for RuleFact {
    fn assert(self, update: &mut impl Update) {
        if is_rule_storage(self.the.as_str()) || self.the.as_str().starts_with(META) {
            update.record(self.the, self.of, self.is, dialog_corpus::Cardinality::Many);
        } else {
            update.associate(self.the, self.of, self.is, dialog_corpus::Cardinality::Many);
        }
    }

    fn retract(self, update: &mut impl Update) {
        if is_engine_written(self.the.as_str()) {
            update.unrecord(self.the, self.of, self.is);
        } else {
            update.dissociate(self.the, self.of, self.is);
        }
    }
}

/// Asserting a [`DeductiveRule`] installs it as `dialog.rule/*` facts:
/// the `derives` head index over the conclusion's attributes, which
/// resolution looks the rule up by, the `conclusion` concept it was
/// written against, the `source` body, and the `reads` reverse index
/// over the body's attributes that lets commit-time dispatch close its
/// trigger footprint over derivation. Beside them, the rule's source
/// map, where it has one ([`SourceMap`](crate::rule::source::SourceMap)):
/// its variables as its author wrote them, one `dialog.source/names` fact
/// on the rule's own entity that is no part of the rule's identity.
/// Retracting the same rule erases those facts, uninstalling it.
///
/// A rule that holds a pattern is stored as any other, its body in
/// format 5 (see [`body`](crate::rule::body)).
///
/// ```no_run
/// # use dialog_query::DeductiveRule;
/// # use dialog_query::Changes;
/// # fn example(rule: DeductiveRule) {
/// let mut changes = Changes::new();
/// changes.assert(&rule);
/// # }
/// ```
impl Statement for &DeductiveRule {
    fn assert(self, update: &mut impl Update) {
        let rule_entity = self.this();
        update.record(
            conclusion_attr(),
            rule_entity.clone(),
            Value::Entity(self.conclusion().this()),
            dialog_corpus::Cardinality::Many,
        );
        update.record(
            source_attr(),
            rule_entity.clone(),
            Value::Bytes(self.encode()),
            dialog_corpus::Cardinality::Many,
        );
        for reads in reads_entities(self) {
            update.record(
                reads_attr(),
                rule_entity.clone(),
                Value::Entity(reads),
                dialog_corpus::Cardinality::Many,
            );
        }
        for derives in derives_entities(self) {
            update.record(
                derives_attr(),
                rule_entity.clone(),
                Value::Entity(derives),
                dialog_corpus::Cardinality::Many,
            );
        }
        if let Some(map) = self.source_map() {
            map.record(&rule_entity, update);
        }
    }

    fn retract(self, update: &mut impl Update) {
        let rule_entity = self.this();
        update.unrecord(
            conclusion_attr(),
            rule_entity.clone(),
            Value::Entity(self.conclusion().this()),
        );
        update.unrecord(
            source_attr(),
            rule_entity.clone(),
            Value::Bytes(self.encode()),
        );
        for reads in reads_entities(self) {
            update.unrecord(reads_attr(), rule_entity.clone(), Value::Entity(reads));
        }
        for derives in derives_entities(self) {
            update.unrecord(derives_attr(), rule_entity.clone(), Value::Entity(derives));
        }
        if let Some(map) = self.source_map() {
            map.unrecord(&rule_entity, update);
        }
    }
}

impl Statement for DeductiveRule {
    fn assert(self, update: &mut impl Update) {
        (&self).assert(update);
    }

    fn retract(self, update: &mut impl Update) {
        (&self).retract(update);
    }
}

/// Asserting an [`InductiveRule`] installs it as `dialog.rule/*` facts:
/// the `source` body (shared attribute with deductive rules — hydration
/// dispatches on the head field), the `induces` head index, and the `on`
/// trigger index dispatch probes by touched attribute. No report prints
/// an induction's variables, so it writes no source map. Retracting
/// the same rule erases those facts, uninstalling it. A rule that holds
/// a pattern is stored in format 5.
impl Statement for &InductiveRule {
    fn assert(self, update: &mut impl Update) {
        let rule_entity = self.this();
        update.record(
            source_attr(),
            rule_entity.clone(),
            Value::Bytes(self.encode()),
            dialog_corpus::Cardinality::Many,
        );
        for induces in induces_entities(self) {
            update.record(
                induces_attr(),
                rule_entity.clone(),
                Value::Entity(induces),
                dialog_corpus::Cardinality::Many,
            );
        }
        for on in on_entities(self) {
            update.record(
                on_attr(),
                rule_entity.clone(),
                Value::Entity(on),
                dialog_corpus::Cardinality::Many,
            );
        }
        for is in triggers(self) {
            update.record(
                trigger_attr(),
                rule_entity.clone(),
                is,
                dialog_corpus::Cardinality::Many,
            );
        }
    }

    fn retract(self, update: &mut impl Update) {
        let rule_entity = self.this();
        update.unrecord(
            source_attr(),
            rule_entity.clone(),
            Value::Bytes(self.encode()),
        );
        for induces in induces_entities(self) {
            update.unrecord(induces_attr(), rule_entity.clone(), Value::Entity(induces));
        }
        for on in on_entities(self) {
            update.unrecord(on_attr(), rule_entity.clone(), Value::Entity(on));
        }
        for is in triggers(self) {
            update.unrecord(trigger_attr(), rule_entity.clone(), is);
        }
    }
}

impl Statement for InductiveRule {
    fn assert(self, update: &mut impl Update) {
        (&self).assert(update);
    }

    fn retract(self, update: &mut impl Update) {
        (&self).retract(update);
    }
}

/// A kind-erased [`Rule`] lowers as whichever variant it carries.
impl Statement for &Rule {
    fn assert(self, update: &mut impl Update) {
        match self {
            Rule::Deductive(rule) => rule.assert(update),
            Rule::Inductive(rule) => rule.assert(update),
        }
    }

    fn retract(self, update: &mut impl Update) {
        match self {
            Rule::Deductive(rule) => rule.retract(update),
            Rule::Inductive(rule) => rule.retract(update),
        }
    }
}

impl Statement for Rule {
    fn assert(self, update: &mut impl Update) {
        (&self).assert(update);
    }

    fn retract(self, update: &mut impl Update) {
        (&self).retract(update);
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{on_entities, reads_entities};
    use crate::attribute::Relation;
    use crate::negation::Negation;
    use crate::optional::OptionalAttributeQuery;
    use crate::premise::Premise;
    use crate::proposition::Proposition;
    use crate::rule::{DeductiveRule, InductiveRule};
    use crate::types::Any;
    use crate::{
        AttributeDescriptor, AttributeQuery, Cardinality, ConceptDescriptor, Entity, Term, the,
    };
    use std::collections::BTreeSet;

    fn probe() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "out",
            AttributeDescriptor::new(the!("probe/out"), "", Cardinality::Many, None),
        )])
        .expect("the probe concept")
    }

    fn read(the: Term<Relation>, is: Term<Any>) -> AttributeQuery {
        AttributeQuery::new(
            the,
            Term::<Entity>::var("this"),
            is,
            Term::blank(),
            Some(Cardinality::Many),
        )
    }

    /// `thing/color` read into `?out`, `thing/size` read optionally and
    /// `thing/blocked` under `unless`, each directly.
    fn body() -> Vec<Premise> {
        vec![
            read(Term::from(the!("thing/color")), Term::var("out")).into(),
            Premise::Assert(Proposition::OptionalAttribute(Box::new(
                OptionalAttributeQuery::new(
                    Term::from(the!("thing/size")),
                    Term::<Entity>::var("this"),
                    Term::var("size"),
                    Term::blank(),
                    Some(Cardinality::Many),
                ),
            ))),
            Premise::Unless(Negation(Proposition::Attribute(Box::new(read(
                Term::from(the!("thing/blocked")),
                Term::blank(),
            ))))),
        ]
    }

    fn names(entities: BTreeSet<Entity>) -> Vec<String> {
        entities
            .into_iter()
            .map(|entity| entity.to_string())
            .collect()
    }

    /// An inductive rule is filed under every relation a premise reads
    /// directly, optionally and under `unless` alike.
    #[dialog_common::test]
    fn it_files_an_inductive_rule_under_the_relations_it_reads_directly() {
        let rule = InductiveRule::new(probe(), body()).expect("the rule compiles");
        assert_eq!(
            names(on_entities(&rule)),
            ["on:thing/blocked", "on:thing/color", "on:thing/size"]
        );
    }

    /// An inductive rule reading a keyed collection is filed under the
    /// one entry a text key names, and under the collection's half where
    /// a variable key reads every entry: a write of another entry does
    /// not wake a rule that reads one.
    #[dialog_common::test]
    fn it_files_a_read_by_a_text_key_under_the_entry_it_names() -> anyhow::Result<()> {
        use crate::rule::InduceDescriptor;
        let filed = |key: serde_json::Value| -> anyhow::Result<Vec<String>> {
            let descriptor: InduceDescriptor = serde_json::from_value(serde_json::json!({
                "when": [{
                    "assert": { "the": { "domain": "app.list", "keyed": "dictionary" },
                                "cardinality": "many" },
                    "where": { "of": { "?": { "name": "list" } },
                               "is": { "?": { "name": "item" } }, "key": key }
                }],
                "induce": { "assert": [{
                    "attribute": { "the": "app/first", "cardinality": "many" },
                    "of": { "?": { "name": "list" } }, "is": { "?": { "name": "item" } }
                }] }
            }))?;
            Ok(names(on_entities(&descriptor.compile()?)))
        };
        assert_eq!(
            filed(serde_json::json!({ "text:": "milk" }))?,
            ["on:app.list/milk"]
        );
        assert_eq!(
            filed(serde_json::json!({ "?": { "name": "k" } }))?,
            ["on:app.list/_symbol"]
        );
        Ok(())
    }

    /// A deductive rule records every relation a premise reads directly
    /// as one it reads; a read through a variable relation records none.
    #[dialog_common::test]
    fn it_records_the_relations_a_deductive_rule_reads_directly() {
        let rule = DeductiveRule::new(probe(), body()).expect("the rule compiles");
        assert_eq!(
            names(reads_entities(&rule)),
            ["on:thing/blocked", "on:thing/color", "on:thing/size"]
        );

        let variable = DeductiveRule::new(
            probe(),
            vec![
                read(Term::from(the!("thing/kind")), Term::var("the")).into(),
                read(Term::var("the"), Term::var("out")).into(),
            ],
        )
        .expect("the rule compiles");
        assert_eq!(names(reads_entities(&variable)), ["on:thing/kind"]);
    }
}
