//! Inductive rules: write their head when the body matches.
//!
//! An inductive rule (a.k.a. *effect*) is a body and a set of writes
//! (see [`write`](crate::rule::write)): when a match of the body comes to
//! hold during a commit, it asserts some facts and retracts others, all
//! in that commit, the retractions first. A fact one match both retracts
//! and asserts is asserted. The reactor's fixpoint loop drives
//! evaluation.
//!
//! Compilation reuses the deductive analysis pipeline (planner
//! ordering, unsatisfiable-premise detection, head-variable grounding).
//! The two kinds are siblings in the [`Rule`](crate::rule::Rule) enum so
//! the compile-time error types ([`TypeError`](crate::TypeError),
//! [`AnalyzerError`](crate::AnalyzerError)) are uniform.

/// Serializable inductive-rule descriptor, of one concept's head.
pub mod descriptor;

use crate::attribute::{Relation, The};
use crate::concept::descriptor::ConceptDescriptor;
use crate::corpus::Entity;
use crate::definition::{Definition, Lowered, NamedDefinition};
use crate::error::TypeError;
use crate::identity;
use crate::pattern::{self, Pattern};
use crate::planner::{Conjunction, Planner};
use crate::premise::Premise;
use crate::rule::DeductiveRule;
use crate::rule::analyzer::AnalyzedRule;
use crate::rule::body;
use crate::rule::canonical::{CanonicalSpelling, Identity, Label, Trigger};
use crate::rule::deductive::SPELLED;
use crate::rule::reference;
use crate::rule::statement::{self, Reach, direct_reach};
use crate::rule::write::{self, Borrowed, InduceDescriptor, Writes};
use crate::rule::{Compile, RuleKind, compile_writes, concluding, fmt_rule_schema};
use crate::unmade::Maker;
use crate::{Environment, Parameters, Proposition, Term, Value};
use descriptor::InductiveRuleDescriptor;
use dialog_corpus::is_channel;
use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::Arc;

pub use crate::rule::write::Polarity;

/// An inductive rule that has passed analysis. Assertion-shaped
/// sibling of [`DeductiveRule`](crate::rule::DeductiveRule); holds the
/// analysis and plans per scope.
#[derive(Debug, Clone, PartialEq)]
pub struct InductiveRule {
    /// The narrowed premises, inferred types, dependency graph and head
    /// produced by analysis.
    analysis: AnalyzedRule,
}

impl Compile for InductiveRule {
    const KIND: RuleKind = RuleKind::Inductive;

    fn from_analysis(analysis: AnalyzedRule) -> Self {
        InductiveRule { analysis }
    }

    fn in_progress(conclusion: ConceptDescriptor, premises: Vec<Premise>) -> Self {
        InductiveRule {
            analysis: AnalyzedRule::in_progress(conclusion, premises),
        }
    }
}

impl InductiveRule {
    /// Analyze a rule asserting `conclusion`, a concept of one entity
    /// `this`, from `premises`: one write per field. Runs the shared
    /// analysis pipeline; the only difference from
    /// [`DeductiveRule::new`](crate::rule::DeductiveRule::new) is what
    /// the evaluator does at runtime.
    pub fn new(conclusion: ConceptDescriptor, premises: Vec<Premise>) -> Result<Self, TypeError> {
        <Self as Compile>::compile(conclusion, premises)?.defined()
    }

    /// Analyze a rule whose firing *retracts* the facts of `conclusion`
    /// the body binds. Every field is bound, as [`new`](Self::new)
    /// requires.
    pub fn retracting(
        conclusion: ConceptDescriptor,
        premises: Vec<Premise>,
    ) -> Result<Self, TypeError> {
        concluding::<Self>(conclusion, Polarity::Retract, premises)?.defined()
    }

    /// Analyze a rule making `writes` from `premises`: each write its
    /// own attribute, entity, value and polarity. One match asserts and
    /// retracts all of them in one commit, the retractions first.
    pub fn induce(writes: Writes, premises: Vec<Premise>) -> Result<Self, TypeError> {
        Self::undefined(writes, premises)?.defined()
    }

    /// [`induce`](Self::induce), of a rule whose definition is not taken yet.
    pub(crate) fn undefined(writes: Writes, premises: Vec<Premise>) -> Result<Self, TypeError> {
        compile_writes::<Self>(None, writes, premises)
    }

    /// This rule under the name of its [definition](crate::definition), which
    /// is what it is stored as; refused where no definition says it.
    pub(crate) fn defined(mut self) -> Result<Self, TypeError> {
        if self.analysis.definition.is_none() {
            let definition = Definition::try_from(&self);
            self.analysis.defined(definition)?;
        }
        Ok(self)
    }

    /// This rule as the one `definition` names: read from it, or written of
    /// the same text. The two are not compared.
    pub(crate) fn defined_as(mut self, definition: Arc<NamedDefinition>) -> Self {
        self.analysis.definition = Some(definition);
        self
    }

    /// This rule with the rules that work out what it gathers.
    pub(crate) fn in_steps(mut self, steps: Vec<DeductiveRule>) -> Self {
        self.analysis.steps = steps;
        self
    }

    /// The rules that work out what this one gathers, each after those it
    /// reads.
    pub fn steps(&self) -> &[DeductiveRule] {
        &self.analysis.steps
    }

    /// The definition this rule is stored as, with the entity that names it.
    pub fn named_definition(&self) -> Option<&NamedDefinition> {
        self.analysis.definition.as_deref()
    }

    /// The value this rule is stored as under [`this`](Self::this): its
    /// definition.
    pub fn stored(&self) -> Value {
        match self.named_definition() {
            Some(named) => named.value().clone(),
            None => Value::Bytes(self.encode()),
        }
    }

    /// The polarity every write of this rule shares, or `None` when it
    /// both asserts and retracts.
    pub fn polarity(&self) -> Option<Polarity> {
        self.writes().polarity()
    }

    /// The facts this rule asserts and retracts, over the variables its
    /// body binds as [`analysis`](Self::analysis) holds it.
    pub fn writes(&self) -> &Writes {
        self.analysis
            .writes()
            .expect("an inductive rule's head is a set of writes")
    }

    /// The concept this rule's head is shown as: the concept it was
    /// written against, or the one its writes form.
    pub fn conclusion(&self) -> &ConceptDescriptor {
        &self.analysis.conclusion
    }

    /// Returns this rule's analysis (narrowed premises, inferred
    /// types, dependency graph).
    pub fn analysis(&self) -> &AnalyzedRule {
        &self.analysis
    }

    /// Plan this rule's premises against a scope, producing a concrete
    /// execution plan ([`Conjunction`]) ordered for the given bindings.
    /// Reuses the analysis-inferred types; planning never re-infers.
    /// It begins as planned, whatever is stored: a save waits for all it reads,
    /// and one that began with the rarer value has waited longer.
    pub fn plan(&self, scope: &Environment) -> Conjunction {
        Planner::with_types(self.analysis.premises.clone(), self.analysis.types.clone())
            .plan(scope)
            .expect("an analyzed rule is plannable by construction")
            .as_planned()
            .made_by(|| self.maker())
    }

    /// Whose the premises of this rule are.
    pub fn maker(&self) -> Maker {
        Maker::held_as([self.this()], &self.analysis)
    }

    /// Required operand names of the head.
    pub fn required_operands(&self) -> impl Iterator<Item = String> + '_ {
        self.conclusion().required_operands()
    }

    /// Bind concrete parameters into the head and produce the
    /// resulting proposition.
    pub fn apply(&self, parameters: Parameters) -> Result<Proposition, TypeError> {
        self.conclusion().apply(parameters)
    }

    /// This rule, refused with
    /// [`RequiredHeadFromOptional`](TypeError::RequiredHeadFromOptional)
    /// where its head concludes a variable only an optional member of a
    /// record binds, as `(max ?y)` beside `(?t :c/opt {:y (option ?y)})`: a
    /// rule reading the relation itself is refused so whenever it is built.
    /// A language asks this of a rule as its author writes it. A stored rule
    /// is not asked, and concludes from the rows that hold the value.
    pub fn strict(self) -> Result<Self, TypeError> {
        self.analysis.strict(|| self.clone())?;
        Ok(self)
    }

    /// This rule needing each relation `needs` names derived, as
    /// [`DeductiveRule::needing`](crate::DeductiveRule::needing) says.
    pub fn needing(self, needs: Vec<String>) -> Result<Self, TypeError> {
        self.undefined_needing(needs)?.defined()
    }

    /// [`needing`](Self::needing), of a rule whose definition is not taken
    /// yet, or no longer the one it was.
    pub(crate) fn undefined_needing(self, needs: Vec<String>) -> Result<Self, TypeError> {
        match self.analysis.needing(needs)? {
            None => Ok(self),
            Some(analysis) => Ok(InductiveRule { analysis }),
        }
    }

    /// The relations this rule needs derived, sorted: none for nearly
    /// every rule.
    pub fn needs(&self) -> &[String] {
        self.analysis.needs()
    }

    /// This rule firing on `label.trigger`, as an effect is written: part
    /// of what it is, so the same body on another trigger is another rule.
    /// Each relation of the trigger is one the rule reads where it must
    /// hold, `when`.
    pub fn labeled(self, label: Label) -> Result<Self, TypeError> {
        self.undefined_labeled(label)?.defined()
    }

    /// [`labeled`](Self::labeled), of a rule whose definition is not taken
    /// yet, or no longer the one it was.
    pub(crate) fn undefined_labeled(self, label: Label) -> Result<Self, TypeError> {
        for trigger in label.trigger.iter().flat_map(Trigger::relations) {
            // A relation's name first: a trigger that is none is refused
            // as one, not as one the rule does not read.
            trigger
                .parse::<Relation>()
                .map_err(|_| TypeError::InvalidAttributeSyntax {
                    actual: trigger.to_string(),
                })?;
            let read = trigger
                .parse::<dialog_corpus::Relation>()
                .ok()
                .and_then(|relation| statement::on_entity(&relation));
            let when = statement::when_entities(&self);
            if !read.is_some_and(|read| when.contains(&read)) {
                return Err(TypeError::TypeInference {
                    reason: format!(
                        "`:on` names `{trigger}`, which no premise of the rule reads where it \
                         must hold"
                    ),
                });
            }
        }
        match self.analysis.labeled(label)? {
            None => Ok(self),
            Some(analysis) => Ok(InductiveRule { analysis }),
        }
    }

    /// What this rule fires on, where it is written with a trigger.
    pub fn label(&self) -> &Label {
        self.canonical().label()
    }

    /// The attributes this rule is listed by: each it fires on, and,
    /// where that is a command, every other command it reads, as it fires in
    /// the one round that holds them all. None for a rule written
    /// with no trigger.
    pub fn triggers(&self) -> impl Iterator<Item = &str> {
        let trigger = self.label().trigger.as_ref();
        let commands: BTreeSet<&str> = match trigger {
            Some(_) => self.commands(),
            None => BTreeSet::new(),
        };
        let fires: BTreeSet<&str> = trigger.iter().flat_map(|on| on.relations()).collect();
        let others = match fires.is_disjoint(&commands) {
            true => BTreeSet::new(),
            false => &commands - &fires,
        };
        fires.into_iter().chain(others)
    }

    /// The attributes this rule reads on a channel where they must hold, each
    /// by a premise of its own or as a field of a concept.
    fn commands(&self) -> BTreeSet<&str> {
        let on_channel = |layer: Option<&Value>| matches!(layer, Some(Value::Entity(layer)) if is_channel(layer));
        let mut commands = BTreeSet::new();
        for premise in &self.analysis.premises {
            match premise {
                Premise::Assert(Proposition::Attribute(query)) => {
                    if let Some(Value::Symbol(read)) = query.the().as_constant()
                        && on_channel(query.layer().as_constant())
                    {
                        commands.insert(read.as_str());
                    }
                }
                Premise::Assert(Proposition::Concept(query)) => {
                    commands.extend(query.predicate.with().iter().filter_map(|(_, field)| {
                        let layer = field.descriptor().layer()?;
                        match field.the() {
                            The::Relation(read)
                                if !field.is_optional() && on_channel(layer.as_constant()) =>
                            {
                                Some(read.as_str())
                            }
                            _ => None,
                        }
                    }));
                }
                _ => {}
            }
        }
        commands
    }

    /// The relations this rule fires on, where it is written with a trigger;
    /// none where it is not, as it fires on every premise.
    pub fn fires_on(&self) -> Vec<dialog_corpus::Relation> {
        let trigger = self.label().trigger.iter();
        let relations = trigger.flat_map(Trigger::relations);
        relations.filter_map(|name| name.parse().ok()).collect()
    }

    /// Which premises of [`analysis`](Self::analysis) read the trigger
    /// where it must hold, by index: directly, optionally, or as a field
    /// of a concept. None for a rule with no trigger, which fires on
    /// every premise.
    ///
    /// The premise a retraction of a whole cell reads the cell by
    /// (`Writes::lowered`) is the engine's, not the writer's, and is not
    /// among them, though the cell be the trigger's.
    pub fn trigger_premises(&self) -> Vec<usize> {
        let fires = self.fires_on();
        let covers = |reach: Reach| fires.iter().any(|the| reach.covers(the));
        let reads = |proposition: &Proposition| match proposition {
            Proposition::Concept(query) => query
                .predicate
                .with()
                .iter()
                .any(|(_, field)| covers(Reach::of(field.the()))),
            read => direct_reach(read).is_some_and(covers),
        };
        self.analysis
            .premises
            .iter()
            .enumerate()
            .filter(|(_, premise)| {
                matches!(premise, Premise::Assert(proposition)
                    if reads(proposition) && !self.retracts_through(proposition))
            })
            .map(|(at, _)| at)
            .collect()
    }

    /// Whether `proposition` is the read a retraction of a whole cell
    /// lowers to: it binds what a write retracts, under a name the engine
    /// numbers.
    fn retracts_through(&self, proposition: &Proposition) -> bool {
        let Proposition::OptionalAttribute(read) = proposition else {
            return false;
        };
        let Some(value) = read.is().name().filter(|name| name.contains('#')) else {
            return false;
        };
        *read.query().deduced() == Term::from(false)
            && self.writes().iter().any(|(polarity, write)| {
                polarity == Polarity::Retract
                    && matches!(&write.is, Pattern::Term(term) if term.name() == Some(value))
            })
    }

    /// The rule's canonical spelling, and what it holds beside it: an
    /// inductive rule is always one its writer compiles.
    fn canonical(&self) -> &CanonicalSpelling {
        (self.analysis.canonical.as_ref()).expect("an inductive rule is one its writer compiles")
    }

    /// The rule's canonical spelling.
    fn spelling(&self) -> &Identity {
        self.canonical().identity()
    }

    /// The canonical writes: every inductive rule has them.
    fn canonical_writes(&self) -> &Writes {
        self.spelling()
            .writes
            .as_ref()
            .expect("an inductive rule's spelling is a set of writes")
    }

    /// The rule's identity, from its canonical spelling.
    fn identity(&self) -> Entity {
        let identity = self.spelling();
        let reference = reference::writes_rule(
            "induce",
            self.canonical_writes(),
            &identity.premises,
            &identity.needs,
            &identity.label,
        )
        .expect(SPELLED);
        identity::entity("rule:", reference)
    }

    /// Whether this rule's body is what was stored under `entity`:
    /// `entity` is its identity. Bytes stored under any other entity
    /// are forged, corrupt, or a rule an earlier release stored under
    /// another identity, which stays inert until
    /// `Branch::migrate` re-installs it under its identity.
    pub fn stored_as(&self, entity: &Entity) -> bool {
        self.this() == *entity
    }

    /// The rule stored as `value`, its definition, under the entity that
    /// names it.
    pub fn restore(value: &Value) -> Result<Self, body::BodyError> {
        let undecodable = |reason: String| body::BodyError::Undecodable(reason);
        let named = NamedDefinition::of(value).map_err(|error| undecodable(error.to_string()))?;
        match named.lower() {
            Ok(Lowered::Induce(rule)) => Ok(*rule),
            Ok(_) => Err(undecodable("it is not a rule that writes".to_string())),
            Err(error) => Err(body::BodyError::IllTyped(error.to_string())),
        }
    }

    /// The entity the release before this one stored this rule under, beside
    /// the body [`encode`](Self::encode) gives.
    pub fn earlier_identity(&self) -> Entity {
        self.identity()
    }

    /// This rule's stored body: its canonical spelling in the format of
    /// a set of writes. Every rule that compiles has one: each premise
    /// it can hold, a direct attribute read included, has a spelling.
    pub fn encode(&self) -> Vec<u8> {
        let spelling = self.spelling();
        let body = Borrowed::new(
            RuleKind::Inductive,
            self.canonical_writes(),
            &spelling.premises,
            &spelling.needs,
            &spelling.label,
        );
        body::encode_writes(&body).expect(SPELLED)
    }

    /// The entity this rule is stored under: the name of its definition,
    /// `induce:1:` and the base58 of the reference of that value, the same for
    /// every spelling of the body and every order of its writes. A rule that no
    /// definition says is stored nowhere, and goes by its
    /// hash (`rule:…`).
    pub fn this(&self) -> Entity {
        match self.named_definition() {
            Some(named) => named.entity().clone(),
            None => self.identity(),
        }
    }

    /// Rebuild a rule from a stored body, in this release's format or an
    /// earlier one, in its canonical spelling. `Err` carries a
    /// human-readable reason: the body did not decode, or its descriptor
    /// did not compile.
    pub fn decode(bytes: &[u8]) -> Result<Self, String> {
        Self::read(bytes).map_err(|error| error.to_string())
    }

    /// [`decode`](Self::decode), saying which way it failed: the bytes
    /// decode to no descriptor, or the descriptor does not compile.
    pub fn read(bytes: &[u8]) -> Result<Self, body::BodyError> {
        Self::read_stamped(body::Stamp::of(bytes))
    }

    /// [`read`](Self::read) of a body whose [`Stamp`](body::Stamp) the
    /// caller has read, which holds the bytes it was read from. A body in
    /// the format of a set of writes holds an `induce`; one in an earlier
    /// format a concept under `assert!` or `retract!`, which is the set
    /// of writes of its fields.
    pub fn read_stamped(stamp: body::Stamp<'_>) -> Result<Self, body::BodyError> {
        let defined = |rule: Self| rule.defined();
        Self::read_undefined(stamp)?
            .and_then(defined)
            .map_err(|error| body::BodyError::IllTyped(error.to_string()))
    }

    /// The rule `bytes` hold, whether or not a definition says it, as an
    /// upgrade asks of one an earlier release stored. `None` where they hold
    /// none.
    pub fn read_unstored(bytes: &[u8]) -> Option<Self> {
        Self::read_undefined(body::Stamp::of(bytes)).ok()?.ok()
    }

    /// [`read_stamped`](Self::read_stamped), before the rule's definition is
    /// taken: what decoding failed on, or else what compiling did.
    fn read_undefined(stamp: body::Stamp<'_>) -> Result<Result<Self, TypeError>, body::BodyError> {
        let compiled = if stamp.format() == Some(body::WRITES_FORMAT) {
            let descriptor: InduceDescriptor =
                body::decode_stamped(stamp).map_err(body::BodyError::Undecodable)?;
            descriptor.compile_undefined()
        } else {
            let descriptor: InductiveRuleDescriptor =
                body::decode_stamped(stamp).map_err(body::BodyError::Undecodable)?;
            body::check_shaped(stamp, descriptor.when.iter().chain(&descriptor.unless))
                .map_err(body::BodyError::Undecodable)?;
            descriptor.compile_undefined()
        };
        if let Ok(rule) = &compiled {
            body::check_pattern(stamp, || pattern::held(rule.analysis.premises()))
                .map_err(body::BodyError::Undecodable)?;
        }
        Ok(compiled)
    }

    /// This rule's canonical spelling: the variables named as its stored
    /// body names them.
    pub(crate) fn canonical_identity(&self) -> &Identity {
        self.spelling()
    }

    /// This rule as its author spelled it: the body and the writes.
    pub fn descriptor(&self) -> InduceDescriptor {
        let mut descriptor = match &self.analysis.authored {
            Some(authored) => InduceDescriptor::new(
                authored.writes.as_deref().unwrap_or(self.writes()).clone(),
                &authored.premises,
            ),
            None => InduceDescriptor::new(self.writes().clone(), &self.analysis.premises),
        };
        descriptor.induce.needs = self.needs().to_vec();
        descriptor.induce.label = self.label().clone();
        descriptor
    }

    /// This rule as a release before writes spelled it, as the author
    /// spelled it: its concept under `assert!` or `retract!`. `None` for
    /// a rule no such spelling holds: one that both asserts and retracts,
    /// writes about more than one entity, needs a relation derived or is
    /// named as an effect.
    pub fn concept_descriptor(&self) -> Option<InductiveRuleDescriptor> {
        if !self.analysis.shaped || !self.needs().is_empty() || *self.label() != Label::default() {
            return None;
        }
        let premises = match &self.analysis.authored {
            Some(authored) => &authored.premises,
            None => &self.analysis.premises,
        };
        let (when, unless) = write::split(premises);
        let head = Some(self.conclusion().clone());
        let (assert, retract) = match self.polarity()? {
            Polarity::Retract => (None, head),
            Polarity::Assert => (head, None),
        };
        Some(InductiveRuleDescriptor {
            description: None,
            assert,
            retract,
            when,
            unless,
        })
    }

    /// This rule in its canonical spelling, whose encoding its identity
    /// hashes and its body stores.
    pub fn canonical_descriptor(&self) -> InduceDescriptor {
        let mut descriptor =
            InduceDescriptor::new(self.canonical_writes().clone(), &self.spelling().premises);
        descriptor.induce.needs = self.needs().to_vec();
        descriptor.induce.label = self.label().clone();
        descriptor
    }
}

impl Serialize for InductiveRule {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.descriptor().serialize(serializer)
    }
}

/// An inductive rule as it is read: a set of writes under `induce`, or
/// one concept's head under `assert!` or `retract!`.
#[derive(Deserialize)]
#[serde(untagged)]
enum Spelled {
    Writes(InduceDescriptor),
    Concept(InductiveRuleDescriptor),
}

impl<'de> Deserialize<'de> for InductiveRule {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match Spelled::deserialize(deserializer)? {
            Spelled::Writes(descriptor) => descriptor.compile(),
            Spelled::Concept(descriptor) => descriptor.compile(),
        }
        .map_err(D::Error::custom)
    }
}

impl Display for InductiveRule {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        fmt_rule_schema(self.conclusion(), f)
    }
}

#[cfg(test)]
mod tests {
    //! Tests exercise the increment-counter effect: when an
    //! `increment` command targets a counter that already has a
    //! count, the rule asserts a new counter row with `count + 1`.
    //! This mirrors the shape we expect real effects to take:
    //! head differs from any single body premise, formulas
    //! contribute derived values, and the trigger lives on
    //! `effect:system`.

    use super::*;
    use crate::Term;
    use crate::attribute::query::AttributeQuery;
    use crate::attribute::{AttributeDescriptor, Cardinality};
    use crate::corpus::{Entity, Type, Value};
    use crate::formula::Formula;
    use crate::formula::math::Sum;
    use crate::parameters::Parameters;
    use crate::the;

    /// Build the head: a counter row with a `count` field.
    fn counter_head() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            "count",
            AttributeDescriptor::new(
                the!("counter/count"),
                "",
                Cardinality::One,
                Some(Type::UnsignedInt),
            ),
        )])
        .unwrap()
    }

    /// Body premises:
    ///   - read the existing counter's count into ?prev
    ///   - derive ?count = ?prev + 1 via math/sum
    fn increment_body() -> Vec<Premise> {
        let this = Term::<Entity>::var("this");
        let mut sum_terms = Parameters::new();
        sum_terms.insert("of".to_string(), Term::var("prev"));
        sum_terms.insert("with".to_string(), Term::constant(1u64));
        sum_terms.insert("is".to_string(), Term::var("count"));
        vec![
            AttributeQuery::new(
                Term::Constant(Value::from(the!("counter/count"))),
                this,
                Term::var("prev"),
                Term::blank(),
                Some(Cardinality::One),
            )
            .into(),
            Sum::apply(sum_terms)
                .expect("Sum::apply should succeed")
                .into(),
        ]
    }

    /// A rule is stored as its canonical identity and as nothing else,
    /// not even the hash of its own bytes, the identity an earlier
    /// release gave it.
    #[dialog_common::test]
    fn it_is_stored_as_its_identity_alone() {
        let descriptor: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "assert!": {
                "with": { "tag": { "the": "derived/tag", "as": "text:" } }
            },
            "when": [{
                "assert": {
                    "with": { "title": { "the": "doc/title", "as": "text:" } }
                },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "tag" } }
                }
            }]
        }))
        .expect("descriptor parses");
        let rule = descriptor.compile().expect("rule compiles");
        let bytes = blake3::hash(&rule.encode()).as_bytes().to_vec();
        let legacy: Entity = format!("rule:{}", base58::ToBase58::to_base58(bytes.as_slice()))
            .parse()
            .expect("an entity");
        assert_ne!(legacy, rule.this(), "the byte hash is not the identity");
        assert!(rule.stored_as(&rule.this()));
        assert!(!rule.stored_as(&legacy));
        let other: Entity = "rule:forged".parse().expect("an entity");
        assert!(!rule.stored_as(&other));
    }

    /// The body holds the canonical spelling, so two spellings store one
    /// body, and a retracting rule keeps its polarity through storage.
    #[dialog_common::test]
    fn it_stores_one_body_for_every_spelling() {
        let spelled = |head: &str, local: &str| -> InductiveRule {
            let descriptor: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
                head: { "with": { "tag": { "the": "derived/tag", "as": "text:" } } },
                "when": [{
                    "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                    "where": {
                        "this": { "?": { "name": "this" } },
                        "title": { "?": { "name": local } }
                    }
                }, {
                    "assert": "==",
                    "where": { "this": { "?": { "name": local } }, "is": { "?": { "name": "tag" } } }
                }]
            }))
            .expect("descriptor parses");
            descriptor.compile().expect("rule compiles")
        };
        let a = spelled("assert!", "t");
        let b = spelled("assert!", "u");
        assert_eq!(a.encode(), b.encode());
        assert_eq!(a.this(), b.this());
        let decoded = InductiveRule::decode(&a.encode()).expect("the body decodes");
        assert_eq!(decoded.this(), a.this());

        let retracting = spelled("retract!", "t");
        assert_ne!(retracting.encode(), a.encode());
        let decoded = InductiveRule::decode(&retracting.encode()).expect("the body decodes");
        assert_eq!(decoded.polarity(), Some(Polarity::Retract));
        assert_eq!(decoded.this(), retracting.this());
    }

    #[dialog_common::test]
    fn it_compiles_with_valid_premises() {
        let result = InductiveRule::new(counter_head(), increment_body());
        assert!(result.is_ok(), "Expected Ok, got: {:?}", result.err());
    }

    /// The create-once shape: `assert! P when body unless P`. For an
    /// inductive rule the `unless` reads the pre-transition state
    /// while the head asserts into the next one, so negating the
    /// rule's own conclusion is the standard idempotence guard
    /// (Dedalus `P@next :- body, not P@now`), not a paradox — it
    /// must compile, and the negation premise must survive analysis
    /// so evaluation applies the guard. The same shape on a
    /// deductive rule stays rejected
    /// (`deductive::tests::it_rejects_self_negating_rule`).
    #[dialog_common::test]
    fn it_permits_negating_its_own_conclusion() {
        use crate::concept::query::ConceptQuery;
        use crate::negation::Negation;
        use crate::proposition::Proposition;
        use crate::types::Any;

        let head = counter_head();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        let mut premises = increment_body();
        premises.push(Premise::Unless(Negation(Proposition::Concept(
            ConceptQuery {
                terms,
                predicate: head.clone(),
            },
        ))));

        let rule = InductiveRule::new(head.clone(), premises)
            .expect("an inductive rule may negate its own conclusion");
        let negated: Vec<Entity> = rule.analysis().negated_concepts().collect();
        assert_eq!(
            negated,
            vec![head.this()],
            "the idempotence guard survives analysis"
        );
    }

    #[dialog_common::test]
    fn it_rejects_unbound_head_variable() {
        // Head adds a `name` field that no premise binds.
        let head = ConceptDescriptor::try_from(vec![
            (
                "count",
                AttributeDescriptor::new(
                    the!("counter/count"),
                    "",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                ),
            ),
            (
                "name",
                AttributeDescriptor::new(
                    the!("counter/name"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
        ])
        .unwrap();
        let result = InductiveRule::new(head, increment_body());
        assert!(matches!(result, Err(TypeError::UnboundVariable { .. })));
        if let Err(TypeError::UnboundVariable { variable, .. }) = result {
            assert_eq!(variable, "name");
        }
    }
}
