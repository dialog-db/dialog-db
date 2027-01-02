use super::dependencies::{AggregationViolation, ProgramAnalysis};
use crate::Entity;
use crate::EvaluationError;
use crate::attribute::The;
use crate::concept::descriptor::{ConceptDescriptor, ConceptFieldDescriptor};
use crate::concept::query::{ConceptRules, Exact, Installed, PlanCache};
use crate::rule::deductive::DeductiveRule;
use crate::rule::statement::{Reach, on_entity};
use crate::source::{
    AsideEpoch, DerivesRelation, MissedCycle, PassedOver, SelectRules, SetAside, Settled,
    Unsettled, Verdict,
};
use dialog_capability::Provider;
use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};

/// Thread-safe registry of *deductive* rules, keyed by the relation
/// each rule derives into. Inductive rules
/// ([`InductiveRule`](crate::rule::InductiveRule)) have a
/// different lifecycle: they participate in transactions rather
/// than queries, and will be installed via a separate path in the
/// future.
///
/// A registered rule is split into [one rule per head
/// attribute](DeductiveRule::heads), each indexed under the [attribute
/// concept](ConceptDescriptor::of_attribute) it derives. When a
/// concept query needs rules, the registry returns a
/// [`ConceptRules`](crate::concept::query::ConceptRules) bundle: for
/// an attribute concept, the implicit scan plus every rule deriving
/// that attribute; for any other concept, its selecting rule alone,
/// which reads each derived attribute through its attribute concept
/// and every other attribute from stored facts.
///
/// Cloning a registry is cheap: the underlying maps are wrapped in
/// `Arc<RwLock<…>>` so all clones share the same rule set and caches.
#[derive(Debug, Clone, Default)]
pub struct RuleRegistry {
    /// The rules deriving each relation, keyed by the relation's
    /// `on:` entity: a rule derives into `(domain, name)`, and a read
    /// declares its own type and cardinality over it. Every
    /// rule here is attribute-headed.
    heads: Arc<RwLock<HashMap<Entity, Vec<DeductiveRule>>>>,
    /// The order rules were registered in, by each head's identity: what
    /// the program analysis sets the newest rule of a cycle aside by.
    registered: Arc<RwLock<HashMap<Entity, u64>>>,
    /// Whether some rule here concludes entries of a keyed collection:
    /// where none does, a relation is never reached as an entry of one,
    /// and [`derives_relation`](Self::derives_relation) asks no more
    /// than the relation's own key.
    collections: Arc<AtomicBool>,
    /// Bundles assembled per queried concept, by the concept's entity and
    /// cleared whenever the rule set changes: one for each spelling of it,
    /// at most [`SPELLINGS`]. The entity tells neither the names of the
    /// fields, which a bundle's rules bind, nor the layers they are read in.
    bundles: Arc<RwLock<HashMap<Entity, Vec<Spelled>>>>,
    /// Lazily computed program-level dependency analysis (recursion
    /// and stratification), shared across clones and invalidated by
    /// [`register`](Self::register) / [`extend`](Self::extend).
    analysis: Arc<RwLock<Option<Arc<ProgramAnalysis>>>>,
}

/// How many spellings of one concept a registry keeps the bundle of, as a
/// branch does. A query that names the fields in yet another way takes the
/// place of the oldest.
const SPELLINGS: usize = 4;

/// The bundle of a concept as one reader spells it.
type Spelled = (ConceptDescriptor, ConceptRules);

/// The entity a field's relation is indexed under: the `derives`
/// index's key, shared by every attribute over that relation.
fn relation_key(field: &ConceptFieldDescriptor) -> Entity {
    Reach::of(field.the())
        .on_entity()
        .expect("a relation names an entity")
}

/// What a read of `field` goes through where rules conclude the relations
/// `derived` names: the field's own, or else the keyed collection it is an
/// entry of. `None` where no rule derives either.
fn through(field: &ConceptFieldDescriptor, derived: &HashSet<Entity>) -> Option<The> {
    if derived.contains(&relation_key(field)) {
        return Some(field.the().clone());
    }
    let (collection, on) = collection_key(field)?;
    derived.contains(&on).then_some(collection)
}

/// The keyed collection `field`'s relation is an entry of, with the entity
/// it is indexed under.
fn collection_key(field: &ConceptFieldDescriptor) -> Option<(The, Entity)> {
    let (collection, _) = The::holding(&field.the().attribute()?)?;
    let on = Reach::of(&collection).on_entity()?;
    Some((collection, on))
}

fn poisoned<E: Display>(error: E) -> EvaluationError {
    EvaluationError::Store(error.to_string())
}

/// `rule` reading every relation in `derived` through its attribute
/// concept where its body names the relation by an attribute premise
/// (see [`DeductiveRule::reading_derived`]), or the rule as it is.
fn reading_derived(
    rule: &DeductiveRule,
    derived: &HashSet<Entity>,
) -> Result<DeductiveRule, EvaluationError> {
    let reads_derived = |relation: &The| {
        Reach::of(relation)
            .on_entity()
            .is_some_and(|on| derived.contains(&on))
    };
    Ok(rule
        .reading_derived(&reads_derived)
        .map_err(poisoned)?
        .unwrap_or_else(|| rule.clone()))
}

impl RuleRegistry {
    /// Creates an empty rule registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a deductive rule, deduplicating by identity. The rule
    /// is indexed once per attribute its head carries.
    ///
    /// Registration is *unconditional* with respect to
    /// stratification: rules can be installed concurrently on
    /// multiple replicas and the merged set must converge, so
    /// whole-set properties (recursion, negation or aggregation
    /// through recursion) are checked by
    /// [`validate`](Self::validate) and at query time, never here.
    pub fn register(&mut self, rule: DeductiveRule) -> Result<(), EvaluationError> {
        for step in rule.steps() {
            self.register(step.clone())?;
        }
        let heads = rule
            .heads()
            .map_err(|error| EvaluationError::Store(error.to_string()))?;
        let mut index = self.heads.write().map_err(poisoned)?;
        let mut registered = self.registered.write().map_err(poisoned)?;
        let order = registered.len() as u64;
        for head in heads {
            if let Some(identity) = head.rule.compiled_identity() {
                registered.entry(identity).or_insert(order);
            }
            if matches!(head.field.the(), The::Collection { .. }) {
                self.collections.store(true, Ordering::Relaxed);
            }
            let key = relation_key(&head.field);
            let rules = index.entry(key).or_default();
            if !rules.iter().any(|existing| existing.same(&head.rule)) {
                rules.push(head.rule);
            }
        }
        drop(registered);
        drop(index);
        self.invalidate()
    }

    /// When `rule` was registered: the order the analysis sets rules
    /// aside in.
    fn installed(&self, rule: &DeductiveRule) -> Result<Installed, EvaluationError> {
        let registered = self.registered.read().map_err(poisoned)?;
        Ok(rule
            .compiled_identity()
            .and_then(|identity| registered.get(&identity).copied())
            .map(Installed::Registered)
            .unwrap_or(Installed::Builtin))
    }

    /// Whether some registered rule derives the attribute of `field`.
    pub fn derives(&self, field: &ConceptFieldDescriptor) -> Result<bool, EvaluationError> {
        let index = self.heads.read().map_err(poisoned)?;
        Ok(index.contains_key(&relation_key(field)))
    }

    /// Whether some registered rule may derive a fact inside `reach`
    /// (see [`DerivesRelation`]): the relations and collections rules
    /// derive are the keys the registry indexes its rules by, so asking
    /// reads the index and assembles nothing. A relation's own key is
    /// asked first, and the key of the collection it is an entry of only
    /// where that finds none.
    pub fn derives_relation(&self, reach: &Reach) -> Result<bool, EvaluationError> {
        let index = self.heads.read().map_err(poisoned)?;
        if let Reach::Relation(relation) = reach
            && on_entity(relation).is_some_and(|on| index.contains_key(&on))
        {
            return Ok(true);
        }
        if matches!(reach, Reach::Relation(_)) && !self.collections.load(Ordering::Relaxed) {
            return Ok(false);
        }
        Ok(reach
            .half()
            .and_then(|half| half.on_entity())
            .is_some_and(|on| index.contains_key(&on)))
    }

    /// The relations some registered rule derives into, by `on:` entity.
    fn derived(&self) -> Result<HashSet<Entity>, EvaluationError> {
        Ok(self
            .heads
            .read()
            .map_err(poisoned)?
            .keys()
            .cloned()
            .collect())
    }

    /// Assemble the rule bundle for `predicate` from the index.
    fn bundle(&self, predicate: &ConceptDescriptor) -> Result<ConceptRules, EvaluationError> {
        let entity = predicate.this();
        if let Some(spellings) = self.bundles.read().map_err(poisoned)?.get(&entity)
            && let Some((_, bundle)) = spellings.iter().find(|(spelled, _)| spelled == predicate)
        {
            return Ok(bundle.clone());
        }
        let bundle = self.assemble(predicate, false)?;
        let mut bundles = self.bundles.write().map_err(poisoned)?;
        let spellings = bundles.entry(entity).or_default();
        spellings.retain(|(spelled, _)| spelled != predicate);
        if spellings.len() == SPELLINGS {
            spellings.remove(0);
        }
        spellings.push((predicate.clone(), bundle.clone()));
        Ok(bundle)
    }

    /// The rule bundle for `predicate`, assembled from the index: under
    /// `every_type`, an attribute concept takes the rules deriving its
    /// relation under every type, as a read of the relation on a cycle
    /// does, whose cycle's rules are evaluated together.
    fn assemble(
        &self,
        predicate: &ConceptDescriptor,
        every_type: bool,
    ) -> Result<ConceptRules, EvaluationError> {
        let bundle = if let Some((_, field)) = predicate.attribute_field() {
            // An attribute concept, under whatever field name the
            // caller spelled it: the bundle is built over the canonical
            // spelling every rule deriving it concludes, and the rules
            // are those deriving the field's relation under a type the
            // field reads ([`DeductiveRule::concludes_for`]), whatever
            // cardinality it reads it under.
            let canonical = ConceptDescriptor::of_attribute(field);
            let mut bundle = ConceptRules::new(&canonical);
            // A rule's body reads a relation some rule derives through
            // the attribute concept over it, so it sees the derived
            // candidates too.
            let derived = self.derived()?;
            let index = self.heads.read().map_err(poisoned)?;
            if let Some(rules) = index.get(&relation_key(field)) {
                let read = field.content_type().filter(|_| !every_type);
                for rule in rules.iter().filter(|rule| rule.concludes_for(read)) {
                    bundle.install_at(reading_derived(rule, &derived)?, self.installed(rule)?);
                }
            }
            drop(index);
            // An entry of a keyed collection whose own relation no rule
            // derives is read through the collection.
            let collection = through(field, &derived).filter(|it| it != field.the());
            if bundle.installed().is_empty()
                && let Some(collection) = collection
            {
                let selecting = DeductiveRule::selecting(&canonical, &|_| Some(collection.clone()))
                    .map_err(|error| EvaluationError::Store(error.to_string()))?;
                return Ok(ConceptRules::with_implicit(
                    selecting,
                    true,
                    PlanCache::default(),
                ));
            }
            match self.exact(&canonical)? {
                Some(exact) if !every_type => bundle.with_exact(exact),
                _ => bundle,
            }
        } else {
            let derived = self.derived()?;
            // A field reads through its attribute concept when a rule
            // derives it: its candidates are gathered and elected.
            let through = |field: &ConceptFieldDescriptor| through(field, &derived);
            let reads_derived = predicate
                .with()
                .iter()
                .any(|(_, field)| through(field).is_some());
            if reads_derived {
                let selecting = DeductiveRule::selecting(predicate, &through)
                    .map_err(|error| EvaluationError::Store(error.to_string()))?;
                let bundle = ConceptRules::with_implicit(selecting, true, PlanCache::default());
                match self.exact(predicate)? {
                    Some(exact) => bundle.with_exact(exact),
                    None => bundle,
                }
            } else {
                ConceptRules::new(predicate)
            }
        };
        Ok(bundle)
    }

    /// The covering rule for `predicate`, when exactly one source rule
    /// derives every derived attribute of it, no attribute-headed rule
    /// stands beside it, and none of them is a keyed collection.
    fn exact(&self, predicate: &ConceptDescriptor) -> Result<Option<Exact>, EvaluationError> {
        let index = self.heads.read().map_err(poisoned)?;
        let mut source: Option<DeductiveRule> = None;
        let mut attributes = Vec::new();
        let mut installed = Vec::new();
        for (_, field) in predicate.with().iter() {
            let key = relation_key(field);
            let read = field.content_type();
            let Some(heads) = index.get(&key) else {
                if collection_key(field).is_some_and(|(_, on)| index.contains_key(&on)) {
                    return Ok(None);
                }
                continue;
            };
            if !heads.iter().any(|head| head.concludes_for(read)) {
                continue;
            }
            let Some(attribute) = field.the().attribute() else {
                return Ok(None);
            };
            attributes.push(attribute);
            for head in heads.iter().filter(|head| head.concludes_for(read)) {
                let Some(origin) = head.origin() else {
                    return Ok(None);
                };
                installed.push(head.clone());
                match &source {
                    None => source = Some(origin.rule.clone()),
                    Some(known) if known.same(&origin.rule) => {}
                    Some(_) => return Ok(None),
                }
            }
        }
        drop(index);
        let Some(rule) = source else { return Ok(None) };
        // The covering rule is the source's body as the bundle reads it:
        // a derived relation it names through an attribute premise is
        // read through the attribute concept here too.
        let derived = self.derived()?;
        let Some(rule) = reading_derived(&rule, &derived)?.covering(predicate) else {
            return Ok(None);
        };
        // Installed as they read a derived relation, which is what the
        // analysis names them by.
        let mut source = Vec::with_capacity(installed.len());
        for head in &installed {
            source.extend(reading_derived(head, &derived)?.compiled_identity());
        }
        Ok(Some(Exact {
            rule,
            attributes,
            source,
        }))
    }

    /// Acquire rules for the given concept. Always returns a
    /// `ConceptRules`, whether or not any rule derives one of the
    /// concept's attributes.
    ///
    /// Runs the query-time dependency check over the concept's
    /// closure first: a closure folding inside a cycle fails with
    /// [`EvaluationError::AggregationThroughRecursion`], so such
    /// regions of the program fail exactly the queries that touch
    /// them. When the concept itself sits on a dependency cycle, the
    /// returned rules carry the program analysis so evaluation
    /// switches to the semi-naive fixpoint. A rule the analysis
    /// quarantined is left out of the returned rules.
    ///
    /// A read of a relation on a cycle takes the rules deriving it under
    /// every type, not under its own type alone: the cycle's rules are
    /// evaluated together, and a cycle types each relation once (see
    /// [`QuarantineReason::TypedRecursion`]), so these are the rules of
    /// that one type and of none, and the read reads their answers
    /// through its own type.
    ///
    /// [`QuarantineReason::TypedRecursion`]: super::QuarantineReason::TypedRecursion
    pub fn acquire(&self, predicate: &ConceptDescriptor) -> Result<ConceptRules, EvaluationError> {
        let analysis = self.analysis()?;
        analysis.check(predicate)?;
        let recursive = analysis.is_recursive(&ProgramAnalysis::node(predicate));
        let typed = predicate
            .attribute_field()
            .is_some_and(|(_, field)| field.content_type().is_some());
        let bundle = match recursive && typed {
            true => self.assemble(predicate, true)?,
            false => self.bundle(predicate)?,
        };
        let rules = bundle.without(analysis.quarantined());
        Ok(if recursive {
            rules.with_recursion(analysis)
        } else {
            rules
        })
    }

    /// Merge every rule from `other` into this registry.
    ///
    /// Like [`register`](Self::register), merging is unconditional:
    /// the merged set may be ill-stratified, which
    /// [`validate`](Self::validate) reports and queries surface.
    pub fn extend(&mut self, other: &RuleRegistry) -> Result<(), EvaluationError> {
        let theirs = other.heads.read().map_err(poisoned)?;
        let mut ours = self.heads.write().map_err(poisoned)?;
        for (key, rules) in theirs.iter() {
            let existing = ours.entry(key.clone()).or_default();
            for rule in rules {
                if !existing.iter().any(|known| known.same(rule)) {
                    existing.push(rule.clone());
                }
            }
        }
        drop(ours);
        drop(theirs);
        if other.collections.load(Ordering::Relaxed) {
            self.collections.store(true, Ordering::Relaxed);
        }
        // Rules merged in register after ours, in the order they were
        // registered there.
        let mut order: Vec<(u64, Entity)> = other
            .registered
            .read()
            .map_err(poisoned)?
            .iter()
            .map(|(identity, order)| (*order, identity.clone()))
            .collect();
        order.sort();
        let mut registered = self.registered.write().map_err(poisoned)?;
        let base = registered
            .values()
            .copied()
            .max()
            .map_or(0, |last| last + 1);
        for (theirs, identity) in order {
            registered.entry(identity).or_insert(base + theirs);
        }
        drop(registered);
        self.invalidate()
    }

    /// The current program analysis snapshot, computing it if the
    /// rule set changed since the last one.
    pub fn analysis(&self) -> Result<Arc<ProgramAnalysis>, EvaluationError> {
        if let Some(analysis) = self.analysis.read().map_err(poisoned)?.as_ref() {
            return Ok(analysis.clone());
        }
        // Every derived attribute is a node with its own bundle; the
        // concepts those bundles' bodies reference join the graph
        // through their selecting edges.
        let keys: Vec<Entity> = self
            .heads
            .read()
            .map_err(poisoned)?
            .keys()
            .cloned()
            .collect();
        let derived = self.derived()?;
        let mut entries: Vec<(Entity, ConceptRules)> = Vec::with_capacity(keys.len());
        for key in keys {
            let index = self.heads.read().map_err(poisoned)?;
            let Some(rules) = index.get(&key) else {
                continue;
            };
            let Some(first) = rules.first() else { continue };
            let mut bundle = ConceptRules::new(first.conclusion());
            for rule in rules {
                bundle.install_at(reading_derived(rule, &derived)?, self.installed(rule)?);
            }
            entries.push((key, bundle));
        }
        let analysis = Arc::new(ProgramAnalysis::analyze_with(
            entries.iter().map(|(entity, bundle)| (entity, bundle)),
            derived,
        ));
        *self.analysis.write().map_err(poisoned)? = Some(analysis.clone());
        Ok(analysis)
    }

    /// Every stratification violation in the current rule set.
    /// Callers decide what to do: surface as a warning after an
    /// install, refuse to proceed after a merge, or ignore and let
    /// queries fail individually. The absence tests the cycle
    /// analysis leaves over are listed by
    /// [`ProgramAnalysis::absences`] on [`Self::analysis`].
    pub fn validate(&self) -> Result<Vec<AggregationViolation>, EvaluationError> {
        Ok(self.analysis()?.violations().to_vec())
    }

    /// Whether the concept participates in a dependency cycle in
    /// the current rule set.
    pub fn is_recursive(&self, concept: &Entity) -> Result<bool, EvaluationError> {
        Ok(self.analysis()?.is_recursive(concept))
    }

    fn invalidate(&self) -> Result<(), EvaluationError> {
        self.bundles.write().map_err(poisoned)?.clear();
        *self.analysis.write().map_err(poisoned)? = None;
        Ok(())
    }
}

#[dialog_capability::provider]
impl Provider<SelectRules> for RuleRegistry {
    async fn execute(&self, input: ConceptDescriptor) -> Result<ConceptRules, EvaluationError> {
        self.acquire(&input)
    }
}

#[dialog_capability::provider]
impl Provider<DerivesRelation> for RuleRegistry {
    async fn execute(&self, input: Reach) -> Result<bool, EvaluationError> {
        self.derives_relation(&input)
    }
}

/// A registry's analysis sees every rule it holds: nothing is set aside
/// after the fact.
#[dialog_capability::provider]
impl Provider<SetAside> for RuleRegistry {
    async fn execute(&self, _met: MissedCycle) -> Result<bool, EvaluationError> {
        Ok(false)
    }
}

#[dialog_capability::provider]
impl Provider<Settled> for RuleRegistry {
    async fn execute(&self, _: Settled) -> Result<Verdict, EvaluationError> {
        Ok(Verdict::default())
    }
}

#[dialog_capability::provider]
impl Provider<Unsettled> for RuleRegistry {
    async fn execute(&self, _: Unsettled) {}
}

#[dialog_capability::provider]
impl Provider<PassedOver> for RuleRegistry {
    async fn execute(&self, _: PassedOver) {}
}

impl Provider<AsideEpoch> for RuleRegistry {
    fn execute(&self, _: ()) -> dialog_capability::Resume<'_, u64> {
        dialog_capability::Resume::now(0)
    }
}

#[cfg(test)]
mod tests {
    use crate::premise::reading;
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::{AttributeDescriptor, Cardinality, Relation, Type};
    use crate::negation::Negation;
    use crate::planner::Planner;
    use crate::source::test::TestEnv;
    use crate::{ConceptQuery, Environment, Match, Parameters, Premise, Proposition, Term, Value};
    use crate::{the, types::Any};
    use anyhow::Context as _;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use futures_util::TryStreamExt as _;

    fn person_concept() -> ConceptDescriptor {
        ConceptDescriptor::try_from([(
            "name",
            AttributeDescriptor::new(
                the!("person/name"),
                "person name",
                Cardinality::One,
                Some(Type::String),
            ),
        )])
        .unwrap()
    }

    /// A rule deriving `concept`'s fields, by name, from the attributes
    /// `sources` names: a rule that does not read what it derives.
    fn deriving(concept: &ConceptDescriptor, sources: &[(&str, &str)]) -> DeductiveRule {
        let premises = sources
            .iter()
            .map(|(field, source)| {
                reading(
                    source.parse::<Relation>().expect("an attribute"),
                    Term::var("this"),
                    Term::var(*field),
                    None,
                )
            })
            .collect();
        DeductiveRule::new(concept.clone(), premises).expect("the rule compiles")
    }

    fn employee_concept() -> ConceptDescriptor {
        ConceptDescriptor::try_from([
            (
                "name",
                AttributeDescriptor::new(
                    the!("person/name"),
                    "person name",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
            (
                "role",
                AttributeDescriptor::new(
                    the!("employee/role"),
                    "employee role",
                    Cardinality::One,
                    Some(Type::String),
                ),
            ),
        ])
        .unwrap()
    }

    /// A concept of two relations, `fields` naming the field of each.
    fn pair(fields: [(&str, &str); 2]) -> ConceptDescriptor {
        ConceptDescriptor::try_from(fields.map(|(name, the)| {
            let the: Relation = the.parse().expect("an attribute");
            let read = AttributeDescriptor::new(the, "", Cardinality::Many, Some(Type::String));
            (name, read)
        }))
        .expect("a concept")
    }

    /// A read of `concept`, each of its fields as `terms` gives it.
    fn read(concept: &ConceptDescriptor, terms: [(&str, Term<Any>); 2]) -> Proposition {
        let mut parameters = Parameters::new();
        parameters.insert("this".into(), Term::var("this"));
        for (name, term) in terms {
            parameters.insert(name.into(), term);
        }
        Proposition::Concept(ConceptQuery {
            terms: parameters,
            predicate: concept.clone(),
        })
    }

    /// Two concepts of the same relations with their fields named the other
    /// way round are one identity, and each reader is answered by its own
    /// names (#1801): in every order, in one query, and under `unless`, over
    /// stored facts and derived ones.
    #[dialog_common::test]
    async fn it_answers_a_concept_by_the_names_its_reader_gives() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        for (the, is) in [("pair/a", "a"), ("pair/b", "b"), ("base/a", "derived")] {
            transaction = transaction.assert(
                the.parse::<Relation>()?
                    .of("id:1".parse::<Entity>()?)
                    .is(is.to_string()),
            );
        }
        transaction.commit().publish().perform(&operator).await?;

        let one = pair([("x", "pair/a"), ("y", "pair/b")]);
        let other = pair([("x", "pair/b"), ("y", "pair/a")]);
        assert_eq!(one.this(), other.this());
        assert_ne!(one, other);

        for derived in [false, true] {
            let mut registry = RuleRegistry::new();
            let mut a = vec!["a"];
            if derived {
                let head = ConceptDescriptor::try_from([(
                    "a",
                    AttributeDescriptor::new(
                        the!("pair/a"),
                        "",
                        Cardinality::Many,
                        Some(Type::String),
                    ),
                )])?;
                registry.register(deriving(&head, &[("a", "base/a")]))?;
                a.push("derived");
            }
            let source = TestEnv::new(&branch, &operator, registry);
            let ask = async |premises: Vec<Premise>, names: [&str; 2]| {
                let plan = Planner::from(premises).plan(&Environment::new())?;
                let rows: Vec<Match> = plan
                    .evaluate(Match::new().seed(), &source)
                    .try_collect()
                    .await?;
                let mut found = Vec::new();
                for row in &rows {
                    let [x, y] = names.map(|name| match row.value_of(name) {
                        Some(Value::String(text)) => Some(text.clone()),
                        _ => None,
                    });
                    found.push((x.context("no x")?, y.context("no y")?));
                }
                found.sort();
                anyhow::Ok(found)
            };
            let forward: Vec<(String, String)> =
                a.iter().map(|a| (a.to_string(), "b".to_string())).collect();
            let back: Vec<(String, String)> =
                a.iter().map(|a| ("b".to_string(), a.to_string())).collect();
            let named = || [("x", Term::var("x")), ("y", Term::var("y"))];
            // The first asked again: neither takes the place of the other.
            for (concept, expected) in [(&one, &forward), (&other, &back), (&one, &forward)] {
                let found = ask(vec![Premise::Assert(read(concept, named()))], ["x", "y"]).await?;
                assert_eq!(&found, expected, "derived: {derived}");
            }
            let both = vec![
                Premise::Assert(read(&one, named())),
                Premise::Assert(read(&other, [("x", Term::var("p")), ("y", Term::var("q"))])),
            ];
            let mut expected: Vec<(String, String)> = a.iter().flat_map(|_| back.clone()).collect();
            expected.sort();
            assert_eq!(ask(both, ["p", "q"]).await?, expected, "derived: {derived}");
            for (concept, terms, kept) in [
                (&one, ["a", "b"], false),
                (&other, ["b", "a"], false),
                (&one, ["b", "a"], true),
                (&other, ["a", "b"], true),
            ] {
                let [x, y] = terms.map(|text| Term::Constant(Value::String(text.into())));
                let premises = vec![
                    Premise::Assert(read(&one, named())),
                    Premise::Unless(Negation(read(concept, [("x", x), ("y", y)]))),
                ];
                let expected = if kept { forward.clone() } else { Vec::new() };
                assert_eq!(
                    ask(premises, ["x", "y"]).await?,
                    expected,
                    "derived: {derived}, {terms:?}"
                );
            }
        }
        Ok(())
    }

    /// A registry keeps so many spellings of one concept, and answers one it
    /// has let go as it did.
    #[dialog_common::test]
    fn it_keeps_a_bundle_for_a_few_spellings_of_a_concept() -> anyhow::Result<()> {
        let registry = RuleRegistry::new();
        let names: Vec<String> = (0..=SPELLINGS).map(|at| format!("n{at}")).collect();
        for name in names.iter().chain(&names[..1]) {
            let concept = pair([(name, "pair/a"), ("rest", "pair/b")]);
            let rules = registry.acquire(&concept)?;
            assert_eq!(rules.implicit().conclusion(), &concept);
            let kept = registry.bundles.read().expect("the bundles");
            assert!(kept[&concept.this()].len() <= SPELLINGS);
        }
        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_implicit_rules_for_an_unseen_concept() {
        let registry = RuleRegistry::new();
        let descriptor = person_concept();
        let rules = Provider::<SelectRules>::execute(&registry, descriptor)
            .await
            .expect("acquire should succeed");
        assert!(
            rules.installed().is_empty(),
            "no rules installed, only implicit"
        );
    }

    #[dialog_common::test]
    async fn it_surfaces_a_registered_rule_through_the_provider() {
        let mut registry = RuleRegistry::new();
        let descriptor = person_concept();
        let rule = deriving(&descriptor, &[("name", "person/alias")]);
        registry.register(rule.clone()).unwrap();

        let rules = Provider::<SelectRules>::execute(&registry, descriptor.clone())
            .await
            .expect("acquire");
        assert_eq!(rules.installed().len(), 1);
        let installed = &rules.installed()[0];
        assert!(installed.is_attribute_headed());
        assert_eq!(installed.conclusion().this(), descriptor.this());
    }

    #[dialog_common::test]
    async fn it_indexes_a_rule_under_each_attribute_it_derives() {
        let mut registry = RuleRegistry::new();
        let employee = employee_concept();
        registry
            .register(deriving(
                &employee,
                &[("name", "person/alias"), ("role", "employee/title")],
            ))
            .unwrap();

        let (_, name) = person_concept()
            .with()
            .iter()
            .next()
            .map(|(n, f)| (n, f.clone()))
            .unwrap();
        assert!(registry.derives(&name).unwrap());

        let by_name = registry.acquire(&person_concept()).unwrap();
        assert_eq!(
            by_name.installed().len(),
            1,
            "the name head reaches the name concept"
        );

        let whole = registry.acquire(&employee).unwrap();
        assert!(
            whole.installed().is_empty(),
            "a concept with several attributes selects through its attribute concepts"
        );
    }

    #[dialog_common::test]
    async fn it_copies_entries_for_unseen_concepts_on_extend() {
        let descriptor = person_concept();
        let rule = deriving(&descriptor, &[("name", "person/alias")]);
        let mut src = RuleRegistry::new();
        src.register(rule.clone()).unwrap();

        let mut dst = RuleRegistry::new();
        dst.extend(&src).unwrap();
        assert_eq!(dst.acquire(&descriptor).unwrap().installed().len(), 1);
    }

    #[dialog_common::test]
    async fn it_merges_installed_rules_for_a_shared_concept_on_extend() {
        // Two registries with different rules for the same concept; extend
        // should produce a registry where both rules are installed.
        let descriptor = person_concept();
        let rule_a = deriving(&descriptor, &[("name", "person/alias")]);
        let rule_b = deriving(&descriptor, &[("name", "person/handle")]);
        assert_ne!(rule_a, rule_b);

        let mut a = RuleRegistry::new();
        a.register(rule_a.clone()).unwrap();
        let mut b = RuleRegistry::new();
        b.register(rule_b.clone()).unwrap();

        a.extend(&b).unwrap();
        let merged = a.acquire(&descriptor).unwrap();
        assert_eq!(merged.installed().len(), 2);
    }

    /// A rule that tests, under `unless`, for what it concludes is the only
    /// source of the relation, and covers no read of it: the analysis sets
    /// it aside, and the shortcut around it goes with it. So where the
    /// `unless` reads the relation among others, and where it reads one of
    /// two the rule concludes, whose head tests for what it concludes. The
    /// same rules testing for another relation cover the reads.
    #[dialog_common::test]
    fn it_covers_no_read_by_a_rule_set_aside() -> anyhow::Result<()> {
        use crate::rule::DeductiveRuleDescriptor;
        use serde_json::{Map, Value, json};

        let var = |name: &str| json!({ "?": { "name": name } });
        let concept = |fields: &[(&str, &str)]| {
            let fields = fields.iter();
            let with: Map<String, Value> = fields
                .map(|(name, the)| (name.to_string(), json!({ "the": the, "as": "text:" })))
                .collect();
            json!({ "with": with })
        };
        let premise = |fields: &[(&str, &str)]| {
            let mut terms: Map<String, Value> = fields
                .iter()
                .map(|(name, _)| (name.to_string(), var(name)))
                .collect();
            terms.insert("this".into(), var("this"));
            json!({ "assert": concept(fields), "where": terms })
        };
        let one = [("a", "d/a")];
        let two = [("a", "d/a"), ("b", "d/b")];
        for (concludes, tests, covers) in [
            (&one[..], &[("a", "d/a"), ("b", "s/b")][..], false),
            (&one[..], &[("a", "d/c"), ("b", "s/b")][..], true),
            (&two[..], &one[..], false),
            (&two[..], &[("a", "d/c")][..], true),
        ] {
            let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
                "deduce": concept(concludes),
                "when": [premise(&[("a", "s/a"), ("b", "s/b")])],
                "unless": [premise(tests)],
            }))?;
            let mut registry = RuleRegistry::new();
            registry.register(descriptor.compile_unstored()?)?;
            for read in [
                &one[..],
                &[("a", "d/a"), ("b", "s/b")],
                &two[..concludes.len()],
            ] {
                let predicate: ConceptDescriptor = serde_json::from_value(concept(read))?;
                let rules = registry.acquire(&predicate)?;
                assert_eq!(
                    rules.exact().is_some(),
                    covers,
                    "{read:?} of {concludes:?} unless {tests:?}"
                );
            }
        }
        Ok(())
    }
}
