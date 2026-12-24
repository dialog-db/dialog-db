//! Affected-entity discovery: the delta-join step of incremental
//! subscription maintenance.
//!
//! Given a set of changed base facts and a subscribed concept, which
//! head entities can the changes affect? For an *entity-local* rule
//! (every premise reads `of ?this`) the answer is just the changed
//! facts' subjects. For a non-local rule — one whose body reads
//! other entities' facts through a concept premise (a concept-typed
//! field's conformance check, a variant's negation) — the answer is
//! discovered by a *delta-join*: bind the changed fact into the
//! premise it can match, evaluate the rule's remaining premises
//! sideways with those bindings, and project the head variable.
//! Each affected head is then re-derived goal-directedly by the
//! caller (DRed's delete/re-derive, per entity).
//!
//! A derivation the change touches exists in exactly one of the two
//! states around it, and its remaining premises hold only there: a
//! derivation through a fact that stopped being readable held
//! *before* the change, one through a fact that became readable
//! holds *after* it, and a negated premise swaps the two, since the
//! derivation holds where the fact is absent. So the sideways join
//! runs against the state the derivation exists in. Joining every
//! change against the new state alone misses a derivation two
//! retracted facts supported, since each is bound into its premise
//! and the other is already gone from the state the rest is joined
//! against (#708); the same holds mirrored for two facts asserted
//! under negated premises. An optional premise holds on both sides
//! with different bindings, so a change to its fact touches a
//! derivation on each: the one through the old binding and the one
//! through the new, and the premise is read again on each side for
//! the fact's subject rather than bound to the changed value. The
//! join keeps the premise the change was bound into, so the plan
//! reads it again on its side with what the change bound and binds
//! the rest of it: a target concept's fields.
//!
//! Two bodies are joined for less. Where the body itself fixes its head
//! to one entity, `this == page:1`, that entity is the only candidate
//! there is ([`fixed_head`]), and the join stops at its first row, which
//! says that the change reaches it. And where every derivation reads one
//! cell, a single-valued attribute of one named entity, a change to that
//! cell touches every derivation there is ([`reads_changed_cell`]), and
//! every row of what applies the concept in turn ([`Reachable::whole`]).
//! The join then names every head there is, and each is derived again. One
//! evaluation of the query can cost far less, or far more, so the caller
//! is asked, and the discovery declines where it says so.
//!
//! The discovery over-approximates but never misses: a fact bound
//! into a premise it merely *could* match yields candidate heads,
//! and re-derivation settles the truth per head. `None` means the
//! discovery could not bound the affected set (recursion, a rule
//! shape it does not handle, an unplannable sideways join), or that the
//! set is every head, and the caller must fall back to full
//! re-evaluation, which is always sound.

use std::collections::{BTreeSet, HashMap};
use std::pin::pin;

use dialog_capability::Provider;
use dialog_common::ConditionalSync;
use futures_util::TryStreamExt as _;

use crate::attribute::{Cardinality, Relation};
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
use crate::corpus::Fact;
use crate::error::EvaluationError;
use crate::negation::Negation;
use crate::pattern::Pattern;
use crate::planner::{Conjunction, Planner};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::query::{Body, about_head};
use crate::rule::deductive::DeductiveRule;
use crate::rule::statement::Reach;
use crate::selection::{Binding, Match};
use crate::source::{DerivesRelation, SelectRules};
use crate::term::Term;
use crate::types::Any;
use crate::{Entity, Environment, Value};

/// The attributes the rules reachable from a concept read as
/// single-valued: what such a read sees of a cell is the one claim the
/// attribute's pick elects, not every claim, so a change to one claim
/// of the cell can change what is read of the others.
#[derive(Clone, Debug, PartialEq)]
pub enum Elected {
    /// Some premise reads a variable attribute as single-valued: any
    /// cell may be read that way.
    Any,
    /// Exactly these attributes, as the constant terms naming them.
    Of(Vec<Value>),
}

impl Elected {
    /// Whether a cell under `the` may be read as single-valued.
    pub fn includes(&self, the: &dialog_corpus::Relation) -> bool {
        match self {
            Elected::Any => true,
            Elected::Of(attributes) => {
                attributes.contains(&Value::from(Relation::from(the.clone())))
            }
        }
    }
}

/// The attributes the rules reachable from `concept` read as
/// single-valued, through any depth of concept premises, recursion
/// included. A maintenance that learns of changes as moved rows widens
/// a move under one of these to the cell's other claims, since the
/// move can change which of them is read.
///
/// None when every reachable rule is entity-local and none recurs: a
/// change to an entity's facts then re-derives that entity whole,
/// which reads each of its cells again and elects afresh, so the moved
/// rows are all the maintenance has to learn of.
pub async fn elected_attributes<'a, Env>(
    concept: &ConceptDescriptor,
    env: &'a Env,
) -> Result<Elected, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    elected(None, vec![concept.clone()], env).await
}

/// [`elected_attributes`] for a body asked with no rule: the attributes
/// its own premises read as single-valued, and those of the rules its
/// concept premises reach.
pub async fn elected_attributes_of_body<'a, Env>(
    body: Body<'_>,
    env: &'a Env,
) -> Result<Elected, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    elected(Some(body), Vec::new(), env).await
}

/// The attributes read as single-valued by `body`, when there is one, and
/// by the rules reachable from it and from `queue`.
async fn elected<'a, Env>(
    body: Option<Body<'_>>,
    mut queue: Vec<ConceptDescriptor>,
    env: &'a Env,
) -> Result<Elected, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut attributes = Vec::new();
    let mut joins = false;
    let mut seen = BTreeSet::new();
    if let Some(body) = body {
        joins |= !reads_only(body.premises(), body.head());
        if let Some(elected) = note_elected(body.premises(), joins, &mut attributes, &mut queue) {
            return Ok(elected);
        }
    }
    while let Some(descriptor) = queue.pop() {
        if !seen.insert(descriptor.this()) {
            continue;
        }
        let bundle = Provider::<SelectRules>::execute(env, descriptor).await?;
        joins |= bundle.recursion().is_some();
        for rule in bundle.rules() {
            joins |= !reads_only_this(rule);
            if let Some(elected) = note_elected(
                &rule.analysis().premises,
                joins,
                &mut attributes,
                &mut queue,
            ) {
                return Ok(elected);
            }
        }
    }
    if !joins {
        attributes.clear();
    }
    Ok(Elected::Of(attributes))
}

/// Note the attributes `premises` read as single-valued into
/// `attributes`, and queue the concepts they apply. A premise reading a
/// variable attribute as single-valued ends the search: any cell may be
/// read that way, which it answers, as what `joins` makes of it.
fn note_elected(
    premises: &[Premise],
    joins: bool,
    attributes: &mut Vec<Value>,
    queue: &mut Vec<ConceptDescriptor>,
) -> Option<Elected> {
    for premise in premises {
        let (the, cardinality) = match premise {
            Premise::Assert(Proposition::Attribute(query)) => (query.the(), query.cardinality()),
            Premise::Assert(Proposition::OptionalAttribute(query)) => {
                (query.query().the(), query.query().cardinality())
            }
            Premise::Unless(Negation(Proposition::Attribute(query))) => {
                (query.the(), query.cardinality())
            }
            _ => {
                if let Some((query, _)) = concept_premise(premise) {
                    queue.push(query.predicate.clone());
                }
                continue;
            }
        };
        if cardinality != Cardinality::One {
            continue;
        }
        match the.as_constant() {
            Some(value) => {
                if !attributes.contains(value) {
                    attributes.push(value.clone());
                }
            }
            None => {
                attributes.clear();
                return Some(if joins {
                    Elected::Any
                } else {
                    Elected::Of(Vec::new())
                });
            }
        }
    }
    None
}

/// Whether every premise of `rule` is about the entity it derives:
/// an attribute of `?this`, a concept applied to `?this`, or a
/// constraint or formula over what those bind. Such a rule's rows for
/// an entity depend on that entity's facts alone, read through concepts
/// that are themselves about it when their rules read this way too,
/// which [`elected_attributes`] checks as it reaches them. Wider than
/// the analysis's entity-local, which admits no concept premise.
fn reads_only_this(rule: &DeductiveRule) -> bool {
    rule.analysis().is_entity_local() || reads_only(&rule.analysis().premises, "this")
}

/// Whether every premise of a body is about the entity `head` binds, as
/// [`reads_only_this`] asks of a rule.
fn reads_only(premises: &[Premise], head: &str) -> bool {
    premises.iter().all(|premise| {
        about_head(premise, head)
            || concept_premise(premise)
                .and_then(|(query, _)| query.terms.get("this"))
                .is_some_and(
                    |term| matches!(term, Term::Variable { name: Some(name), .. } if &**name == head),
                )
    })
}

/// Which of the two states around a change something exists in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    /// The state the change was applied to.
    Before,
    /// The state the change produced.
    After,
}

impl Side {
    fn opposite(self) -> Side {
        match self {
            Side::Before => Side::After,
            Side::After => Side::Before,
        }
    }

    /// The side a derivation through a premise bound to something
    /// that exists on `self` holds: the same side for a positive
    /// premise, the opposite for a negated one, which holds where
    /// what it is bound to is absent.
    fn derivation(self, negated: bool) -> Side {
        if negated { self.opposite() } else { self }
    }
}

/// A changed fact and the side it is readable on: an asserted fact
/// exists after the change, a retracted one before it.
struct Change<'f> {
    fact: &'f Fact,
    exists: Side,
}

/// The candidate heads of one concept, by the side the derivation
/// the change touches is on: a head in `before` may have lost a
/// derivation, one in `after` may have gained one. A head whose row
/// merely changed is on both.
#[derive(Clone, Debug, Default)]
struct Heads {
    before: BTreeSet<Entity>,
    after: BTreeSet<Entity>,
}

impl Heads {
    fn on(&mut self, side: Side) -> &mut BTreeSet<Entity> {
        match side {
            Side::Before => &mut self.before,
            Side::After => &mut self.after,
        }
    }

    fn sides(&self) -> impl Iterator<Item = (Side, &BTreeSet<Entity>)> {
        [(Side::Before, &self.before), (Side::After, &self.after)].into_iter()
    }

    fn into_union(self) -> BTreeSet<Entity> {
        let mut heads = self.before;
        heads.extend(self.after);
        heads
    }
}

/// The two states around the change, each as an environment to
/// evaluate against. Rules are resolved from `after`; a change that
/// touched them makes the caller recompute instead. The state before
/// is asked for only when a join needs it, since the caller may have
/// to build it, and may have none to offer.
struct States<'a, Env, Before> {
    before: Before,
    after: &'a Env,
}

impl<'a, Env, Before> States<'a, Env, Before>
where
    Before: Fn() -> Option<&'a Env>,
{
    /// The environment of `side`, or `None` when there is no state
    /// before the change to read.
    fn on(&self, side: Side) -> Option<&'a Env> {
        match side {
            Side::Before => (self.before)(),
            Side::After => Some(self.after),
        }
    }
}

/// The head entities of `concept` that the changed facts can
/// affect, or `None` when the set cannot be bounded and the caller
/// must re-evaluate in full.
///
/// `asserted` are the facts that became readable and `retracted`
/// the ones that stopped; `after` reads the state the change
/// produced and `before` yields the state it was applied to (see the
/// [module docs](self) for why the discovery needs both). `before`
/// is called only when a join needs that state, so a caller that has
/// to build it pays for it only then, and one that has none to
/// offer returns `None`, which makes the discovery return `None`.
///
/// `weigh` is asked where the changes touch every row there is, before
/// anything is joined, with the least number of facts a row is derived
/// from: the caller may find one evaluation of the query cheaper than
/// deriving each row again, and declines the join by answering true.
///
/// Nested concept premises are followed to arbitrary depth: the
/// reachable concepts form an acyclic graph (recursion anywhere in
/// it returns `None`), each is resolved once, and affected sets are
/// computed bottom-up — a target's affected heads feed the premises
/// that apply it, so a change can propagate through any number of
/// derivation layers.
pub async fn affected_entities<'a, Env, Before, Weigh>(
    concept: &ConceptDescriptor,
    asserted: &[Fact],
    retracted: &[Fact],
    after: &'a Env,
    before: Before,
    weigh: Weigh,
) -> Result<Option<BTreeSet<Entity>>, EvaluationError>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
    Weigh: Fn(usize) -> bool + ConditionalSync,
{
    let root = concept.this();
    let states = States { before, after };
    let changes = changes_of(asserted, retracted);
    let Some(reachable) = Reachable::from(vec![concept.clone()], after).await? else {
        return Ok(None);
    };
    let (whole, facts) = reachable.whole(&changes, after).await?;
    if whole.contains(&root) && weigh(facts[&root]) {
        return Ok(None);
    }
    let Some(mut affected) = reachable.affected(&changes, &states).await? else {
        return Ok(None);
    };
    Ok(affected.remove(&root).map(Heads::into_union))
}

/// The head entities of a body asked with no rule
/// ([`Application::body`](crate::query::Application::body)) that the
/// changed facts can affect, or `None` when the set cannot be bounded, as
/// [`affected_entities`] finds them for a concept: the concepts its
/// concept premises apply are resolved and their affected heads computed
/// bottom-up, and the body's own heads are found as an entity-local
/// rule's are, or by the delta join a rule that reads other entities
/// takes, with the body's head variable in the place of `?this`.
pub async fn affected_by_body<'a, Env, Before, Weigh>(
    body: Body<'_>,
    asserted: &[Fact],
    retracted: &[Fact],
    after: &'a Env,
    before: Before,
    weigh: Weigh,
) -> Result<Option<BTreeSet<Entity>>, EvaluationError>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
    Weigh: Fn(usize) -> bool + ConditionalSync,
{
    let states = States { before, after };
    let changes = changes_of(asserted, retracted);
    let derived = derived_reads(body.premises(), states.after).await?;
    let targets: Vec<ConceptDescriptor> = body
        .premises()
        .iter()
        .filter_map(concept_premise)
        .map(|(query, _)| query.predicate.clone())
        .chain(derived.iter().map(|read| read.concept.clone()))
        .collect();
    let Some(reachable) = Reachable::from(targets, after).await? else {
        return Ok(None);
    };
    let (whole, facts) = reachable.whole(&changes, after).await?;
    if touches_all(body, &derived, &changes, &reachable.written(), &whole)
        && weigh(least_facts(body.premises(), &facts))
    {
        return Ok(None);
    }
    let Some(affected) = reachable.affected(&changes, &states).await? else {
        return Ok(None);
    };
    if body.is_entity_local() && derived.is_empty() {
        let mut heads = Heads::default();
        local_heads(body.premises(), &changes, &mut heads);
        return Ok(Some(heads.into_union()));
    }
    Ok(body_heads(body, &derived, &changes, &affected, &states)
        .await?
        .map(Heads::into_union))
}

/// The changed facts, each with the side it is readable on.
fn changes_of<'f>(asserted: &'f [Fact], retracted: &'f [Fact]) -> Vec<Change<'f>> {
    asserted
        .iter()
        .map(|fact| Change {
            fact,
            exists: Side::After,
        })
        .chain(retracted.iter().map(|fact| Change {
            fact,
            exists: Side::Before,
        }))
        .collect()
}

/// The concepts reachable from some roots, each with its rules.
///
/// Nested concept premises are followed to arbitrary depth. The reachable
/// concepts form an acyclic graph, so what is known of them is computed
/// bottom-up, in [`order`](Self::order).
struct Reachable {
    /// The rules of each concept, each rule with the reads of derived
    /// relations its attribute premises make.
    rules: HashMap<Entity, Vec<(DeductiveRule, Vec<DerivedRead>)>>,
    /// The concepts, each after every concept its rules apply.
    order: Vec<Entity>,
}

impl Reachable {
    /// Resolves each concept reachable from `roots` once, or answers
    /// `None` when there is recursion anywhere among them.
    async fn from<'a, Env>(
        roots: Vec<ConceptDescriptor>,
        env: &'a Env,
    ) -> Result<Option<Self>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let mut rules_of: HashMap<Entity, Vec<(DeductiveRule, Vec<DerivedRead>)>> = HashMap::new();
        let mut targets_of: HashMap<Entity, BTreeSet<Entity>> = HashMap::new();
        let mut queue = roots;
        while let Some(descriptor) = queue.pop() {
            let entity = descriptor.this();
            if rules_of.contains_key(&entity) {
                continue;
            }
            let bundle = Provider::<SelectRules>::execute(env, descriptor).await?;
            if bundle.recursion().is_some() {
                return Ok(None);
            }
            let mut rules = Vec::new();
            let mut targets = BTreeSet::new();
            for rule in bundle.rules() {
                for premise in rule.analysis().premises() {
                    if let Some((query, _)) = concept_premise(premise) {
                        targets.insert(query.predicate.this());
                        queue.push(query.predicate.clone());
                    }
                }
                let mut derived = derived_reads(&rule.analysis().premises, env).await?;
                // The relation's own read of what is stored under it reaches
                // its heads by the facts changed, as any attribute read does.
                derived.retain(|read| read.concept.this() != entity);
                for read in &derived {
                    targets.insert(read.concept.this());
                    queue.push(read.concept.clone());
                }
                rules.push((rule.clone(), derived));
            }
            targets_of.insert(entity.clone(), targets);
            rules_of.insert(entity, rules);
        }

        let mut order: Vec<Entity> = Vec::with_capacity(rules_of.len());
        let mut placed: BTreeSet<Entity> = BTreeSet::new();
        while order.len() < rules_of.len() {
            let ready: Vec<Entity> = targets_of
                .iter()
                .filter(|(entity, targets)| !placed.contains(*entity) && targets.is_subset(&placed))
                .map(|(entity, _)| entity.clone())
                .collect();
            if ready.is_empty() {
                // Unreachable for an acyclic graph; bail rather than spin.
                return Ok(None);
            }
            placed.extend(ready.iter().cloned());
            order.extend(ready);
        }
        Ok(Some(Self {
            rules: rules_of,
            order,
        }))
    }

    /// The concepts every row of which the changes touch: some rule's every
    /// derivation ([`touches_all`]), and each other rule derives nothing to
    /// begin with. Most often that other rule is the one reading the
    /// concept's own stored facts, of which a concept that is derived has
    /// none. Where it has some, they may be many, and the change leaves
    /// them be.
    ///
    /// Beside them, the least number of facts a row of each concept is
    /// derived from, by the rule that takes fewest of those its rows come
    /// by.
    ///
    /// It joins nothing, and where no change is to a cell some rule names
    /// it reads nothing either.
    async fn whole<'a, Env>(
        &self,
        changes: &[Change<'_>],
        env: &'a Env,
    ) -> Result<(BTreeSet<Entity>, HashMap<Entity, usize>), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let written = self.written();
        let mut whole = BTreeSet::new();
        let mut facts = HashMap::new();
        'concepts: for entity in &self.order {
            let (touched, others): (Vec<_>, Vec<_>) =
                self.rules[entity].iter().partition(|(rule, derived)| {
                    touches_all(Body::of(rule), derived, changes, &written, &whole)
                });
            let fewest = |rules: &[&(DeductiveRule, Vec<DerivedRead>)]| {
                rules
                    .iter()
                    .map(|(rule, _)| least_facts(&rule.analysis().premises, &facts))
                    .min()
                    .unwrap_or(0)
            };
            let through = fewest(&touched);
            let all: Vec<_> = touched.iter().chain(&others).copied().collect();
            let all = fewest(&all);
            facts.insert(entity.clone(), all);
            if touched.is_empty() {
                continue;
            }
            for (rule, _) in others {
                if !reads_nothing(&rule.analysis().premises, env).await? {
                    continue 'concepts;
                }
            }
            facts.insert(entity.clone(), through);
            whole.insert(entity.clone());
        }
        Ok((whole, facts))
    }

    /// The concepts that written facts alone fill: each has its one rule,
    /// the one that selects its fields, and no field some other rule
    /// derives.
    fn written(&self) -> BTreeSet<Entity> {
        let mut written = BTreeSet::new();
        for entity in &self.order {
            if let [(rule, derived)] = self.rules[entity].as_slice()
                && rule.analysis().is_entity_local()
                && derived.is_empty()
                && rule
                    .analysis()
                    .premises()
                    .filter_map(concept_premise)
                    .all(|(query, _)| written.contains(&query.predicate.this()))
            {
                written.insert(entity.clone());
            }
        }
        written
    }

    /// The candidate heads of every concept, or `None` when the set cannot
    /// be bounded. A concept's affected heads feed the premises that apply
    /// it.
    async fn affected<'a, Env, Before>(
        &self,
        changes: &[Change<'_>],
        states: &States<'a, Env, Before>,
    ) -> Result<Option<HashMap<Entity, Heads>>, EvaluationError>
    where
        Env: crate::Scope<'a>,
        Before: Fn() -> Option<&'a Env> + ConditionalSync,
    {
        let mut affected: HashMap<Entity, Heads> = HashMap::new();
        for entity in &self.order {
            let mut heads = Heads::default();
            for (rule, derived) in &self.rules[entity] {
                if rule.analysis().is_entity_local() && derived.is_empty() {
                    local_heads(&rule.analysis().premises, changes, &mut heads);
                    continue;
                }
                match body_heads(Body::of(rule), derived, changes, &affected, states).await? {
                    Some(found) => {
                        heads.before.extend(found.before);
                        heads.after.extend(found.after);
                    }
                    None => return Ok(None),
                }
            }
            affected.insert(entity.clone(), heads);
        }
        Ok(Some(affected))
    }
}

/// The entity a body fixes its head to, when it does: its head variable
/// is equal, directly or through other variables, to one constant entity.
/// Every row of such a body is about that entity, on either side of a
/// change.
fn fixed_head(body: Body<'_>) -> Option<Entity> {
    let equalities: Vec<(&Term<Any>, &Term<Any>)> = body
        .premises()
        .iter()
        .filter_map(|premise| match premise {
            Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => {
                match (&equality.this, &equality.is) {
                    (Pattern::Term(this), Pattern::Term(is)) => Some((this, is)),
                    _ => None,
                }
            }
            _ => None,
        })
        .collect();
    let mut same = vec![body.head()];
    let mut at = 0;
    while let Some(name) = same.get(at).copied() {
        at += 1;
        for (this, is) in &equalities {
            let other = match (this.name(), is.name()) {
                (Some(this), _) if this == name => is,
                (_, Some(is)) if is == name => this,
                _ => continue,
            };
            match (other.as_constant(), other.name()) {
                (Some(Value::Entity(entity)), _) => return Some(entity.clone()),
                (None, Some(other)) if !same.contains(&other) => same.push(other),
                _ => {}
            }
        }
    }
    None
}

/// The least number of facts a derivation through `premises` reads: one
/// for each attribute they assert, and for each concept what its rows take
/// at least.
fn least_facts(premises: &[Premise], concepts: &HashMap<Entity, usize>) -> usize {
    premises
        .iter()
        .map(|premise| match premise {
            Premise::Assert(Proposition::Attribute(_)) => 1,
            Premise::Assert(Proposition::Concept(query)) => {
                concepts.get(&query.predicate.this()).copied().unwrap_or(0)
            }
            _ => 0,
        })
        .sum()
}

/// Whether a body of `premises` derives nothing because an attribute it
/// needs has no fact at all. Only the first fact is read.
async fn reads_nothing<'a, Env>(premises: &[Premise], env: &'a Env) -> Result<bool, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let needed = premises.iter().find_map(|premise| match premise {
        // What rules derive of a relation is no less a row of the body, so
        // only a read of written facts alone is settled by one scan.
        Premise::Assert(Proposition::Attribute(query))
            if query.written_only() && query.the().as_constant().is_some() =>
        {
            Some(query)
        }
        _ => None,
    });
    let Some(query) = needed else {
        return Ok(false);
    };
    let rows = (**query).clone().evaluate(env, Match::new().seed());
    let mut rows = pin!(rows);
    Ok(rows.try_next().await?.is_none())
}

/// Whether the changes touch every derivation of `body`, as its premises
/// alone say: some premise it asserts reads a changed cell of an entity it
/// names ([`reads_changed_cell`]), or a concept every row of which the
/// changes touch (one of `whole`). A derivation holds by all of the
/// premises its body asserts, so every one goes through that premise.
///
/// Not where the head is fixed: one entity is then all there is to derive
/// again, whatever changed.
///
/// What it answers decides the cost and never the rows.
fn touches_all(
    body: Body<'_>,
    derived: &[DerivedRead],
    changes: &[Change<'_>],
    written: &BTreeSet<Entity>,
    whole: &BTreeSet<Entity>,
) -> bool {
    let touched = body.premises().iter().enumerate().any(|(at, premise)| {
        let reads: Vec<Entity> = match premise {
            Premise::Assert(Proposition::Concept(query)) => vec![query.predicate.this()],
            Premise::Assert(Proposition::Attribute(_)) => derived
                .iter()
                .filter(|read| read.premise == at)
                .map(|read| read.concept.this())
                .collect(),
            // An optional read and a negated one are neither: a row holds
            // without the one, and by the absence of the other.
            _ => return false,
        };
        reads.iter().any(|read| whole.contains(read))
            || reads.iter().all(|read| written.contains(read))
                && reads_changed_cell(premise, changes)
    });
    touched && fixed_head(body).is_none()
}

/// Whether an asserted premise reads a single-valued attribute of an entity
/// it names, or applies to such an entity a concept whose every field is
/// single-valued, and a fact it can match there changed. The caller knows
/// that facts alone fill what it reads.
///
/// A many-valued read is none of it, since a derivation goes through one of
/// the values and a change to one leaves the derivations through the
/// others. Nor is a value other than the one the premise asks for: the rows
/// hold, or do not, whatever became of it.
fn reads_changed_cell(premise: &Premise, changes: &[Change<'_>]) -> bool {
    let changed = |the: &Value, of: &Entity, is: Option<&Value>| {
        changes.iter().any(|Change { fact, .. }| {
            fact.of == *of
                && is.is_none_or(|is| *is == fact.is)
                && Value::from(Relation::from(fact.the.clone())) == *the
        })
    };
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => {
            let (Some(the), Some(Value::Entity(of))) =
                (query.the().as_constant(), query.of().as_constant())
            else {
                return false;
            };
            query.cardinality() == Cardinality::One && changed(the, of, query.is().as_constant())
        }
        Premise::Assert(Proposition::Concept(query)) => {
            let Some(Value::Entity(this)) = query.terms.get("this").and_then(Term::as_constant)
            else {
                return false;
            };
            let fields = query.predicate.with();
            fields
                .iter()
                .all(|(_, field)| field.cardinality() == Cardinality::One)
                && fields.iter().any(|(name, field)| {
                    let is = query.terms.get(name).and_then(Term::as_constant);
                    !field.is_optional()
                        && field
                            .the()
                            .attribute()
                            .is_some_and(|the| changed(&Value::from(Relation::from(the)), this, is))
                })
        }
        _ => false,
    }
}

/// The heads an entity-local body's changes reach: a change to E's facts
/// only affects E's rows, and only under an attribute the body reads: a
/// change under one it never reads leaves its rows for E as they were.
/// Every target an entity-local rule has is a concept selecting stored
/// attributes, so this is what keeps a change to one concept's facts
/// from being joined through every other.
fn local_heads(premises: &[Premise], changes: &[Change<'_>], heads: &mut Heads) {
    for change in changes {
        for bind in reading_attribute(premises, change.fact) {
            for side in bind.sides(change.exists) {
                heads.on(side).insert(change.fact.of.clone());
            }
        }
    }
}

/// How a changed fact reaches the derivations through an attribute
/// premise it can match.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Bind {
    /// The premise holds by the fact (or, negated, by its absence):
    /// bind the fact into it; the derivation is on the fact's side,
    /// flipped when negated.
    Exact { negated: bool },
    /// The premise holds on both sides, binding its value from
    /// whatever fact the subject has there: the derivations through
    /// the old binding and the new both change, so the premise is
    /// read again on each side for the fact's subject.
    Optional,
}

impl Bind {
    /// The sides of the derivations a fact readable on `exists`
    /// touches through a premise bound this way.
    fn sides(self, exists: Side) -> impl Iterator<Item = Side> {
        match self {
            Bind::Exact { negated } => vec![exists.derivation(negated)],
            Bind::Optional => vec![Side::Before, Side::After],
        }
        .into_iter()
    }
}

/// The slots of an attribute premise a changed fact can bind into,
/// and how.
struct Slots<'p> {
    the: &'p Term<Relation>,
    of: &'p Term<Entity>,
    is: &'p Term<Any>,
    bind: Bind,
}

fn attribute_premise(premise: &Premise) -> Option<Slots<'_>> {
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => Some(Slots {
            the: query.the(),
            of: query.of(),
            is: query.is(),
            bind: Bind::Exact { negated: false },
        }),
        Premise::Assert(Proposition::OptionalAttribute(query)) => Some(Slots {
            the: query.query().the(),
            of: query.of(),
            is: query.is(),
            bind: Bind::Optional,
        }),
        Premise::Unless(Negation(Proposition::Attribute(query))) => Some(Slots {
            the: query.the(),
            of: query.of(),
            is: query.is(),
            bind: Bind::Exact { negated: true },
        }),
        _ => None,
    }
}

/// The attribute premises of `rule` that read the attribute of
/// `fact` — one naming it, or one over a variable attribute, which
/// reads any — each as how the fact binds into it.
fn reading_attribute<'r>(
    premises: &'r [Premise],
    fact: &'r Fact,
) -> impl Iterator<Item = Bind> + 'r {
    let attribute = Value::from(Relation::from(fact.the.clone()));
    premises.iter().filter_map(move |premise| {
        let slots = attribute_premise(premise)?;
        reads_relation(slots.the, &attribute).then_some(slots.bind)
    })
}

/// Whether a premise's attribute slot `the` reads facts of
/// `attribute`: a constant naming it, or a variable its kind admits.
/// A variable is refined where the premise reads a keyed collection,
/// to the symbols under the collection's domain of its key's shape
/// ([`The::kind`](crate::attribute::The::kind)); a fact of any other
/// relation is none of its entries.
fn reads_relation(the: &Term<Relation>, attribute: &Value) -> bool {
    match the.as_constant() {
        Some(value) => value == attribute,
        None => the.kind().is_none_or(|kind| kind.admits(attribute)),
    }
}

/// The concept application of a premise, and whether it is negated.
fn concept_premise(premise: &Premise) -> Option<(&ConceptQuery, bool)> {
    match premise {
        Premise::Assert(Proposition::Concept(query)) => Some((query, false)),
        Premise::Unless(Negation(Proposition::Concept(query))) => Some((query, true)),
        _ => None,
    }
}

/// The candidate head entities one non-local body (a rule's, or one
/// asked with no rule) can produce or retract given the changed facts:
/// per premise, bind what the change can match and join the remaining
/// premises sideways, on the side the derivation through that premise
/// holds. Concept premises bind their `this` slot from the target's
/// already-computed affected heads, side by side.
async fn body_heads<'a, Env, Before>(
    body: Body<'_>,
    derived: &[DerivedRead],
    changes: &[Change<'_>],
    affected: &HashMap<Entity, Heads>,
    states: &States<'a, Env, Before>,
) -> Result<Option<Heads>, EvaluationError>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
{
    let premises = body.premises();
    let mut heads = Heads::default();
    // A body whose head is fixed has one candidate: once a side has it,
    // nothing more is joined there.
    let fixed = fixed_head(body);
    let mut plans = Plans::default();

    for premise in premises {
        // Attribute premises (positive, optional, or negated) are
        // matched directly by the changed facts. An exact binding
        // takes the fact's value too; an optional one binds the
        // subject only, so each side reads the value it has there.
        if let Some(Slots { the, of, is, bind }) = attribute_premise(premise) {
            for change in changes {
                let fact = change.fact;
                let attribute = Value::from(Relation::from(fact.the.clone()));
                // A fact of a relation the premise does not read binds
                // nothing into it: a keyed collection's premise reads
                // its domain's entries alone.
                if !reads_relation(the, &attribute) {
                    continue;
                }
                let mut matched = Match::new();
                let mut scope = Environment::new();
                if !bind_slot(
                    &mut matched,
                    &mut scope,
                    the.as_constant(),
                    the.name(),
                    attribute,
                ) {
                    continue;
                }
                if !bind_slot(
                    &mut matched,
                    &mut scope,
                    of.as_constant(),
                    of.name(),
                    Value::Entity(fact.of.clone()),
                ) {
                    continue;
                }
                if matches!(bind, Bind::Exact { .. })
                    && !bind_slot(
                        &mut matched,
                        &mut scope,
                        is.as_constant(),
                        is.name(),
                        fact.is.clone(),
                    )
                {
                    continue;
                }
                for side in bind.sides(change.exists) {
                    if fixed
                        .as_ref()
                        .is_some_and(|head| heads.on(side).contains(head))
                    {
                        continue;
                    }
                    let Some(env) = states.on(side) else {
                        return Ok(None);
                    };
                    match sideways_heads(
                        body,
                        &mut plans,
                        matched.clone(),
                        &scope,
                        fixed.as_ref(),
                        env,
                    )
                    .await?
                    {
                        Some(found) => heads.on(side).extend(found),
                        None => return Ok(None),
                    }
                }
            }
            continue;
        }

        // Concept premises (positive or negated): the change's
        // effect on the target is its already-computed affected
        // set; each affected target head, bound into the premise's
        // `this` slot, joins sideways to candidate heads, on the
        // side the target's derivation is on.
        if let Some((query, negated)) = concept_premise(premise) {
            let Some(target_heads) = affected.get(&query.predicate.this()) else {
                return Ok(None);
            };
            let Some(this) = query.terms.get("this") else {
                return Ok(None);
            };
            for (target_side, entities) in target_heads.sides() {
                let side = target_side.derivation(negated);
                for entity in entities {
                    let mut matched = Match::new();
                    let mut scope = Environment::new();
                    if !bind_slot(
                        &mut matched,
                        &mut scope,
                        this.as_constant(),
                        this.name(),
                        Value::Entity(entity.clone()),
                    ) {
                        continue;
                    }
                    if fixed
                        .as_ref()
                        .is_some_and(|head| heads.on(side).contains(head))
                    {
                        continue;
                    }
                    let Some(env) = states.on(side) else {
                        return Ok(None);
                    };
                    match sideways_heads(body, &mut plans, matched, &scope, fixed.as_ref(), env)
                        .await?
                    {
                        Some(found) => heads.on(side).extend(found),
                        None => return Ok(None),
                    }
                }
            }
        }
    }

    // An attribute premise reading a relation rules derive: beside the
    // facts written under it, matched above, a change reaches it through
    // the rules, as it reaches a concept premise. Each head the relation's
    // concept is affected at is bound into the premise's entity and
    // joined sideways, on the side the derivation through the premise is
    // on, or on both for an optional read.
    for read in derived {
        let Some(target_heads) = affected.get(&read.concept.this()) else {
            return Ok(None);
        };
        let Some(Slots { of, bind, .. }) = attribute_premise(&premises[read.premise]) else {
            return Ok(None);
        };
        for (target_side, entities) in target_heads.sides() {
            let sides = match bind {
                Bind::Exact { negated } => vec![target_side.derivation(negated)],
                Bind::Optional => vec![Side::Before, Side::After],
            };
            for entity in entities {
                let mut matched = Match::new();
                let mut scope = Environment::new();
                if !bind_slot(
                    &mut matched,
                    &mut scope,
                    of.as_constant(),
                    of.name(),
                    Value::Entity(entity.clone()),
                ) {
                    continue;
                }
                for side in &sides {
                    if fixed
                        .as_ref()
                        .is_some_and(|head| heads.on(*side).contains(head))
                    {
                        continue;
                    }
                    let Some(env) = states.on(*side) else {
                        return Ok(None);
                    };
                    match sideways_heads(
                        body,
                        &mut plans,
                        matched.clone(),
                        &scope,
                        fixed.as_ref(),
                        env,
                    )
                    .await?
                    {
                        Some(found) => heads.on(*side).extend(found),
                        None => return Ok(None),
                    }
                }
            }
        }
    }

    Ok(Some(heads))
}

/// The read of its relation's attribute concept an attribute premise
/// makes when some rule may derive the relation: the premise, by its
/// position in the body, and the concept whose affected heads reach it.
struct DerivedRead {
    premise: usize,
    concept: ConceptDescriptor,
}

/// The attribute premises of `premises` that read a relation some rule
/// the environment holds may derive ([`DerivesRelation`]), each as the
/// read of the relation's attribute concept the premise makes
/// ([`AttributeQuery::relation_read`](crate::AttributeQuery)), and each
/// that reads an entry of a keyed collection some rule concludes entries
/// of as the read of the collection's attribute concept. A read of
/// written facts alone, and one whose relation is a variable over no
/// collection, are none.
async fn derived_reads<'a, Env>(
    premises: &[Premise],
    env: &'a Env,
) -> Result<Vec<DerivedRead>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut reads = Vec::new();
    for (at, premise) in premises.iter().enumerate() {
        let query = match premise {
            Premise::Assert(Proposition::Attribute(query))
            | Premise::Unless(Negation(Proposition::Attribute(query))) => &**query,
            Premise::Assert(Proposition::OptionalAttribute(query)) => query.query(),
            _ => continue,
        };
        // A named relation is read through its attribute concept, and,
        // where some rule concludes entries of the keyed collection it
        // is an entry of, through the collection's too; a variable one
        // over a collection's entries through the collection's. Each
        // read is built only once something is found to derive it.
        if query.written_only() {
            continue;
        }
        if let Term::Constant(Value::Symbol(relation)) = query.the() {
            let reach = Reach::Relation(relation.clone());
            if !Provider::<DerivesRelation>::execute(env, reach).await? {
                continue;
            }
            if let Some((read, _)) = query.relation_read() {
                reads.push(DerivedRead {
                    premise: at,
                    concept: read.predicate,
                });
            }
        }
        let Some((collection, _)) = query.collection() else {
            continue;
        };
        if Provider::<DerivesRelation>::execute(env, Reach::of(&collection)).await?
            && let Some((read, _, _)) = query.collection_read()
        {
            reads.push(DerivedRead {
                premise: at,
                concept: read.predicate,
            });
        }
    }
    Ok(reads)
}

/// Bind one premise slot from a changed value. A constant slot
/// filters (the fact must match it); a named variable binds; a
/// blank slot matches anything. Returns `false` when the fact
/// cannot match the slot.
fn bind_slot(
    matched: &mut Match,
    scope: &mut Environment,
    constant: Option<&Value>,
    name: Option<&str>,
    value: Value,
) -> bool {
    if let Some(expected) = constant {
        return *expected == value;
    }
    match name {
        Some(name) => {
            if matched.bind(&Term::<Any>::var(name), value).is_err() {
                return false;
            }
            scope.add(name);
            true
        }
        None => true,
    }
}

/// The plans of one body, by the variables a change binds in it. A plan is
/// made of the body's premises, their types and which variables are bound,
/// and of nothing a store or the rules in force hold: what the variables
/// are bound to is checked as it runs. Kept while the changes of one poll
/// are read, which mostly bind the same variables.
#[derive(Default)]
struct Plans(Vec<(Environment, Option<Conjunction>)>);

impl Plans {
    /// The plan of `body` in `scope`, or `None` where it has none.
    fn of(&mut self, body: Body<'_>, scope: &Environment) -> Option<Conjunction> {
        let plan = || {
            Planner::with_types(body.premises().to_vec(), body.types().clone())
                .plan(scope)
                .ok()
        };
        if let Some((_, kept)) = self.0.iter().find(|(known, _)| known == scope) {
            debug_assert!(*kept == plan(), "a plan kept is the plan made again");
            return kept.clone();
        }
        let made = plan();
        self.0.push((scope.clone(), made.clone()));
        made
    }
}

/// Join the body's premises against the bound match and project the head
/// (the body's head variable, `?this` for a rule) of every result. The
/// premise the change was bound into is joined like the rest: what the
/// change bound seeds it, and reading it again on this side binds whatever
/// else it binds. Where the head is `fixed`, the first result is all that
/// is read.
///
/// `None` when the join cannot be planned from these bindings or a
/// result leaves the head unbound — the caller falls back.
async fn sideways_heads<'a, Env>(
    body: Body<'_>,
    plans: &mut Plans,
    matched: Match,
    scope: &Environment,
    fixed: Option<&Entity>,
    env: &'a Env,
) -> Result<Option<BTreeSet<Entity>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let head = Term::<Any>::var(body.head());
    // The head may already be bound by the source premise itself.
    if let Ok(Binding::Present(Value::Entity(entity))) = matched.lookup(&head) {
        return Ok(Some(BTreeSet::from([entity])));
    }

    let Some(plan) = plans.of(body, scope) else {
        return Ok(None);
    };

    if let Some(head) = fixed {
        // Whether some derivation goes through the change is all there is
        // to ask, and the first row answers it.
        let mut rows = pin!(plan.evaluate(matched.seed(), env));
        let reached = rows.try_next().await?.map(|_| head.clone());
        return Ok(Some(reached.into_iter().collect()));
    }

    let mut heads = BTreeSet::new();
    let results: Vec<Match> = plan.evaluate(matched.seed(), env).try_collect().await?;
    for result in results {
        match result.lookup(&head) {
            Ok(Binding::Present(Value::Entity(entity))) => {
                heads.insert(entity);
            }
            _ => return Ok(None),
        }
    }
    Ok(Some(heads))
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::AttributeQuery;
    use crate::attribute::{AttributeDescriptor, Cardinality, Type};
    use crate::concept::descriptor::ConceptFieldDescriptor;
    use crate::constraint::{Coalesce, Constraint, Equality, LessThan};
    use crate::parameters::Parameters;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use std::slice;

    fn concept(field: &str, the: &str, kind: Type) -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![(
            field,
            AttributeDescriptor::new(
                the.parse().expect("an attribute"),
                "",
                Cardinality::One,
                Some(kind),
            ),
        )])
        .expect("a well-formed concept")
    }

    fn application(concept: &ConceptDescriptor, terms: &[(&str, &str)]) -> ConceptQuery {
        let mut parameters = Parameters::new();
        for (field, variable) in terms {
            parameters.insert(field.to_string(), Term::<Any>::var(*variable));
        }
        ConceptQuery {
            terms: parameters,
            predicate: concept.clone(),
        }
    }

    fn premise(concept: &ConceptDescriptor, terms: &[(&str, &str)]) -> Premise {
        Premise::Assert(Proposition::Concept(application(concept, terms)))
    }

    fn unless(concept: &ConceptDescriptor, terms: &[(&str, &str)]) -> Premise {
        Premise::Unless(Negation(Proposition::Concept(application(concept, terms))))
    }

    fn fact(the: &str, of: &Entity, is: &str) -> anyhow::Result<Fact> {
        Ok(Fact {
            the: the.parse()?,
            of: of.clone(),
            is: Value::String(is.to_string()),
        })
    }

    /// Someone whose manager and mentor both hold a badge: a rule with
    /// two conformance premises, neither binding the head.
    fn mentored(
        named: &ConceptDescriptor,
        managed: &ConceptDescriptor,
        mentoring: &ConceptDescriptor,
        badged: &ConceptDescriptor,
    ) -> anyhow::Result<(ConceptDescriptor, DeductiveRule)> {
        let mentored = concept("name", "report/mentored", Type::String);
        let rule = DeductiveRule::new(
            mentored.clone(),
            vec![
                premise(named, &[("this", "this"), ("name", "name")]),
                premise(managed, &[("this", "this"), ("manager", "manager")]),
                premise(mentoring, &[("this", "this"), ("mentor", "mentor")]),
                premise(badged, &[("this", "manager"), ("badge", "managers")]),
                premise(badged, &[("this", "mentor"), ("badge", "mentors")]),
            ],
        )?;
        Ok((mentored, rule))
    }

    /// Someone neither of whose manager and mentor holds a badge: the
    /// same shape under negation.
    fn unmentored(
        named: &ConceptDescriptor,
        managed: &ConceptDescriptor,
        mentoring: &ConceptDescriptor,
        badged: &ConceptDescriptor,
    ) -> anyhow::Result<(ConceptDescriptor, DeductiveRule)> {
        let unmentored = concept("name", "report/alone", Type::String);
        let rule = DeductiveRule::new(
            unmentored.clone(),
            vec![
                premise(named, &[("this", "this"), ("name", "name")]),
                premise(managed, &[("this", "this"), ("manager", "manager")]),
                premise(mentoring, &[("this", "this"), ("mentor", "mentor")]),
                unless(badged, &[("this", "manager")]),
                unless(badged, &[("this", "mentor")]),
            ],
        )?;
        Ok((unmentored, rule))
    }

    /// Two facts retracted together, each under a different premise of
    /// one non-local rule, reach the head they jointly supported (#708).
    /// The two states are two branches: `before` holds both badges,
    /// `after` neither. Bound into its premise, a retracted badge
    /// finds the head only where the other badge still holds, which
    /// is the state before the change.
    #[dialog_common::test]
    async fn it_reaches_a_head_two_retracted_facts_supported() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let before = repo.branch("before").open().perform(&operator).await?;
        let after = repo.branch("after").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let dave = Entity::new()?;
        let bob = Entity::new()?;
        for branch in [&before, &after] {
            branch
                .transaction()
                .assert(
                    the!("report/name")
                        .of(alice.clone())
                        .is("Alice".to_string()),
                )
                .assert(the!("report/name").of(bob.clone()).is("Bob".to_string()))
                .assert(the!("report/manager").of(bob.clone()).is(alice.clone()))
                .assert(the!("report/mentor").of(bob.clone()).is(dave.clone()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        before
            .transaction()
            .assert(
                the!("credential/badge")
                    .of(alice.clone())
                    .is("A-1".to_string()),
            )
            .assert(
                the!("credential/badge")
                    .of(dave.clone())
                    .is("D-4".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let named = concept("name", "report/name", Type::String);
        let managed = concept("manager", "report/manager", Type::Entity);
        let mentoring = concept("mentor", "report/mentor", Type::Entity);
        let badged = concept("badge", "credential/badge", Type::String);
        let (mentored, rule) = mentored(&named, &managed, &mentoring, &badged)?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let before_env = TestEnv::new(&before, &operator, registry.clone());
        let after_env = TestEnv::new(&after, &operator, registry);

        let retracted = [
            fact("credential/badge", &alice, "A-1")?,
            fact("credential/badge", &dave, "D-4")?,
        ];
        assert_eq!(
            affected_entities(
                &mentored,
                &[],
                &retracted,
                &after_env,
                || Some(&before_env),
                |_| true
            )
            .await?,
            Some(BTreeSet::from([bob])),
            "the row both badges supported is reached through either"
        );
        Ok(())
    }

    /// The mirror image: two facts asserted together, each under a
    /// different negated premise of one rule, reach the head they
    /// jointly undo. Neither badge holds in `before`, both in `after`;
    /// a derivation under a negation holds where the fact is absent,
    /// so the asserted badge joins the rest of the rule before the
    /// change, where the other badge is still absent.
    #[dialog_common::test]
    async fn it_reaches_a_head_two_asserted_facts_negated() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let before = repo.branch("before").open().perform(&operator).await?;
        let after = repo.branch("after").open().perform(&operator).await?;

        let alice = Entity::new()?;
        let dave = Entity::new()?;
        let bob = Entity::new()?;
        for branch in [&before, &after] {
            branch
                .transaction()
                .assert(the!("report/name").of(bob.clone()).is("Bob".to_string()))
                .assert(the!("report/manager").of(bob.clone()).is(alice.clone()))
                .assert(the!("report/mentor").of(bob.clone()).is(dave.clone()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        after
            .transaction()
            .assert(
                the!("credential/badge")
                    .of(alice.clone())
                    .is("A-1".to_string()),
            )
            .assert(
                the!("credential/badge")
                    .of(dave.clone())
                    .is("D-4".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let named = concept("name", "report/name", Type::String);
        let managed = concept("manager", "report/manager", Type::Entity);
        let mentoring = concept("mentor", "report/mentor", Type::Entity);
        let badged = concept("badge", "credential/badge", Type::String);
        let (unmentored, rule) = unmentored(&named, &managed, &mentoring, &badged)?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let before_env = TestEnv::new(&before, &operator, registry.clone());
        let after_env = TestEnv::new(&after, &operator, registry);

        let asserted = [
            fact("credential/badge", &alice, "A-1")?,
            fact("credential/badge", &dave, "D-4")?,
        ];
        assert_eq!(
            affected_entities(
                &unmentored,
                &asserted,
                &[],
                &after_env,
                || Some(&before_env),
                |_| true
            )
            .await?,
            Some(BTreeSet::from([bob])),
            "the row both badges undo is reached through either"
        );
        Ok(())
    }

    /// A named staff member and their level, an optional field: a
    /// concept whose projection reads the level with a left join.
    fn levelled() -> ConceptDescriptor {
        ConceptDescriptor::try_from(vec![
            (
                "name".to_string(),
                ConceptFieldDescriptor::required(AttributeDescriptor::new(
                    "report/name".parse().expect("an attribute"),
                    "",
                    Cardinality::One,
                    Some(Type::String),
                )),
            ),
            (
                "level".to_string(),
                ConceptFieldDescriptor::optional(AttributeDescriptor::new(
                    "staff/level".parse().expect("an attribute"),
                    "",
                    Cardinality::One,
                    Some(Type::UnsignedInt),
                )),
            ),
        ])
        .expect("a well-formed concept")
    }

    /// Whether `of`'s level, none taken as 0, reads below 3: the
    /// premises that make a row exist or not by an optional field's
    /// value. The level is read through [`levelled`], as an installed
    /// rule reads an attribute.
    fn level_below_three(of: &str) -> Vec<Premise> {
        vec![
            premise(
                &levelled(),
                &[("this", of), ("name", "levelled"), ("level", "level")],
            ),
            Constraint::Coalesce(Coalesce::new(
                Term::<Any>::var("level"),
                Term::<Any>::constant(0u32),
                Term::<Any>::var("rank"),
            ))
            .into(),
            Constraint::LessThan(LessThan::new(
                Term::<Any>::var("rank"),
                Term::<Any>::constant(3u32),
            ))
            .into(),
        ]
    }

    /// A change to an optional field of a target concept touches a
    /// derivation on each side: the row through the old binding and
    /// the row through the new one. Alice's level going from 5 to
    /// none makes her a junior, so bob, who reports to her, gains a
    /// row; a join on the retracted fact's own side alone would look
    /// where she was not a junior and find nothing. The mirror, the
    /// level arriving, loses bob's row and is found on the side
    /// before the change.
    #[dialog_common::test]
    async fn it_reaches_a_head_an_optional_field_of_a_target_moves() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let before = repo.branch("before").open().perform(&operator).await?;
        let after = repo.branch("after").open().perform(&operator).await?;
        let alice = Entity::new()?;
        let bob = Entity::new()?;
        for branch in [&before, &after] {
            branch
                .transaction()
                .assert(
                    the!("report/name")
                        .of(alice.clone())
                        .is("Alice".to_string()),
                )
                .assert(the!("report/name").of(bob.clone()).is("Bob".to_string()))
                .assert(the!("report/manager").of(bob.clone()).is(alice.clone()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        before
            .transaction()
            .assert(the!("staff/level").of(alice.clone()).is(5u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let named = concept("name", "report/name", Type::String);
        let managed = concept("manager", "report/manager", Type::Entity);
        let junior = concept("name", "report/junior", Type::String);
        let mut premises = vec![premise(&named, &[("this", "this"), ("name", "name")])];
        premises.extend(level_below_three("this"));
        let junior_rule = DeductiveRule::new(junior.clone(), premises)?;
        let supervised = concept("name", "report/supervised", Type::String);
        let supervised_rule = DeductiveRule::new(
            supervised.clone(),
            vec![
                premise(&named, &[("this", "this"), ("name", "name")]),
                premise(&managed, &[("this", "this"), ("manager", "manager")]),
                premise(&junior, &[("this", "manager"), ("name", "managers")]),
            ],
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(junior_rule)?;
        registry.register(supervised_rule)?;
        let before_env = TestEnv::new(&before, &operator, registry.clone());
        let after_env = TestEnv::new(&after, &operator, registry);

        let level = Fact {
            the: "staff/level".parse()?,
            of: alice.clone(),
            is: Value::from(5u32),
        };
        assert_eq!(
            affected_entities(
                &supervised,
                &[],
                slice::from_ref(&level),
                &after_env,
                || Some(&before_env),
                |_| true
            )
            .await?,
            Some(BTreeSet::from([bob.clone()])),
            "the level going makes the manager a junior: the report gains a row"
        );
        // The mirror: the level arriving, read with the states swapped.
        assert_eq!(
            affected_entities(
                &supervised,
                &[level],
                &[],
                &before_env,
                || Some(&after_env),
                |_| true
            )
            .await?,
            Some(BTreeSet::from([bob])),
            "the level arriving unmakes the junior: the report loses its row"
        );
        Ok(())
    }

    /// The same, with the level read in the non-local rule itself,
    /// for another entity: the level's own concept puts its subject
    /// on both sides, and the rule's join on each side reads the
    /// level that side has, absent where it is absent.
    #[dialog_common::test]
    async fn it_reaches_a_head_an_optional_premise_over_another_entity_moves() -> anyhow::Result<()>
    {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let before = repo.branch("before").open().perform(&operator).await?;
        let after = repo.branch("after").open().perform(&operator).await?;
        let alice = Entity::new()?;
        let bob = Entity::new()?;
        for branch in [&before, &after] {
            branch
                .transaction()
                .assert(
                    the!("report/name")
                        .of(alice.clone())
                        .is("Alice".to_string()),
                )
                .assert(the!("report/name").of(bob.clone()).is("Bob".to_string()))
                .assert(the!("report/manager").of(bob.clone()).is(alice.clone()))
                .commit()
                .publish()
                .perform(&operator)
                .await?;
        }
        before
            .transaction()
            .assert(the!("staff/level").of(alice.clone()).is(5u32))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let named = concept("name", "report/name", Type::String);
        let managed = concept("manager", "report/manager", Type::Entity);
        let supervised = concept("name", "report/supervised", Type::String);
        let mut premises = vec![
            premise(&named, &[("this", "this"), ("name", "name")]),
            premise(&managed, &[("this", "this"), ("manager", "manager")]),
        ];
        premises.extend(level_below_three("manager"));
        let rule = DeductiveRule::new(supervised.clone(), premises)?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let before_env = TestEnv::new(&before, &operator, registry.clone());
        let after_env = TestEnv::new(&after, &operator, registry);

        let level = Fact {
            the: "staff/level".parse()?,
            of: alice.clone(),
            is: Value::from(5u32),
        };
        assert_eq!(
            affected_entities(
                &supervised,
                &[],
                slice::from_ref(&level),
                &after_env,
                || Some(&before_env),
                |_| true
            )
            .await?,
            Some(BTreeSet::from([bob.clone()])),
            "the level going is read as absent on the side after"
        );
        assert_eq!(
            affected_entities(
                &supervised,
                &[level],
                &[],
                &before_env,
                || Some(&after_env),
                |_| true
            )
            .await?,
            Some(BTreeSet::from([bob])),
            "the level arriving is read as absent on the side before"
        );
        Ok(())
    }

    /// A rule whose head is one named entity, read through another
    /// variable, joining the names of everyone.
    fn roster(head: &Entity) -> anyhow::Result<(ConceptDescriptor, DeductiveRule)> {
        let named = concept("name", "report/name", Type::String);
        let roster = concept("name", "roster/name", Type::String);
        let equal = |this: Term<Any>, is: Term<Any>| {
            Premise::Assert(Proposition::Constraint(Constraint::Equality(
                Equality::new(this, is),
            )))
        };
        let rule = DeductiveRule::new(
            roster.clone(),
            vec![
                premise(&named, &[("this", "someone"), ("name", "name")]),
                equal(Term::var("this"), Term::var("page")),
                equal(
                    Term::Constant(Value::Entity(head.clone())),
                    Term::var("page"),
                ),
            ],
        )?;
        Ok((roster, rule))
    }

    /// A body that fixes its head to one entity, here through another
    /// variable, has that entity for its one candidate, and is joined only
    /// to learn whether the change reaches it: on the side a derivation
    /// through the change is on, and to the first row of it.
    #[dialog_common::test]
    async fn it_asks_whether_a_change_reaches_a_fixed_head() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let page = Entity::new()?;
        let alice = Entity::new()?;
        let (roster, rule) = roster(&page)?;
        assert_eq!(fixed_head(Body::of(&rule)), Some(page.clone()));
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        branch
            .transaction()
            .assert(
                the!("report/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let env = TestEnv::new(&branch, &operator, registry);

        let named = fact("report/name", &alice, "Alice")?;
        let unread = fact("report/title", &alice, "Dr")?;
        let never = || -> Option<&TestEnv<'_>> { panic!("no state before is needed") };
        let whole = |_: usize| panic!("one entity is not every row");
        assert_eq!(
            affected_entities(&roster, slice::from_ref(&named), &[], &env, never, whole).await?,
            Some(BTreeSet::from([page.clone()])),
            "a name asserted is one the page shows after"
        );
        assert_eq!(
            affected_entities(&roster, &[], &[named], &env, || Some(&env), whole).await?,
            Some(BTreeSet::from([page])),
            "a name retracted is one the page showed before"
        );
        assert_eq!(
            affected_entities(&roster, &[unread], &[], &env, never, whole).await?,
            Some(BTreeSet::new()),
            "a title moves nothing"
        );
        Ok(())
    }

    /// A rule every derivation of which reads one named cell: a change to
    /// the cell touches every row, so the discovery declines and joins
    /// nothing. A change to anyone's name is found by a join as before. And
    /// where the concept has stored rows of its own, which the cell does
    /// not touch, the change is joined too.
    #[dialog_common::test]
    async fn it_declines_a_change_to_a_cell_every_row_reads() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let settings = Entity::new()?;
        let alice = Entity::new()?;
        branch
            .transaction()
            .assert(
                the!("report/name")
                    .of(alice.clone())
                    .is("Alice".to_string()),
            )
            .assert(
                the!("settings/title")
                    .of(settings.clone())
                    .is("Dr".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let named = concept("name", "report/name", Type::String);
        let titled = concept("title", "settings/title", Type::String);
        let greeted = concept("title", "report/greeted", Type::String);
        let mut setting = application(&titled, &[("title", "title")]);
        setting.terms.insert(
            "this".into(),
            Term::Constant(Value::Entity(settings.clone())),
        );
        let rule = DeductiveRule::new(
            greeted.clone(),
            vec![
                premise(&named, &[("this", "this"), ("name", "name")]),
                Premise::Assert(Proposition::Concept(setting)),
            ],
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let env = TestEnv::new(&branch, &operator, registry.clone());

        let title = fact("settings/title", &settings, "Dr")?;
        assert_eq!(
            affected_entities(
                &greeted,
                slice::from_ref(&title),
                &[],
                &env,
                || Some(&env),
                |_| true
            )
            .await?,
            None,
            "the title is read by every row"
        );
        let other = fact("settings/title", &alice, "Ms")?;
        assert_eq!(
            affected_entities(&greeted, &[other], &[], &env, || Some(&env), |_| true).await?,
            Some(BTreeSet::new()),
            "another entity's title is read by none"
        );
        let name = fact("report/name", &alice, "Alice")?;
        assert_eq!(
            affected_entities(&greeted, &[name], &[], &env, || Some(&env), |_| true).await?,
            Some(BTreeSet::from([alice.clone()])),
            "a name is one row's"
        );

        branch
            .transaction()
            .assert(
                the!("report/greeted")
                    .of(Entity::new()?)
                    .is("stored".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let env = TestEnv::new(&branch, &operator, registry);
        assert_eq!(
            affected_entities(&greeted, &[title], &[], &env, || Some(&env), |_| true).await?,
            Some(BTreeSet::from([alice])),
            "a stored row is none of what the title touches"
        );
        Ok(())
    }

    /// Rows of everyone with a name, each reading `reads` too, and what a
    /// change of `asserted` reaches among them.
    async fn reached_beside(
        reads: Vec<Premise>,
        also: Option<DeductiveRule>,
        asserted: Fact,
    ) -> anyhow::Result<Option<BTreeSet<Entity>>> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut seed = branch
            .transaction()
            .assert(the!("report/name").of(alice()?).is("Alice".to_string()));
        if let Value::String(is) = &asserted.is {
            seed = seed.assert(
                the!("settings/title")
                    .of(asserted.of.clone())
                    .is(is.clone()),
            );
        }
        seed.commit().publish().perform(&operator).await?;
        let greeted = concept("title", "report/greeted", Type::String);
        let mut premises = vec![premise(
            &concept("name", "report/name", Type::String),
            &[("this", "this"), ("name", "title")],
        )];
        premises.extend(reads);
        let mut registry = RuleRegistry::new();
        registry.register(DeductiveRule::new(greeted.clone(), premises)?)?;
        if let Some(rule) = also {
            registry.register(rule)?;
        }
        let env = TestEnv::new(&branch, &operator, registry);
        Ok(affected_entities(&greeted, &[asserted], &[], &env, || Some(&env), |_| true).await?)
    }

    fn alice() -> anyhow::Result<Entity> {
        Ok("id:alice".parse()?)
    }

    /// The title of the settings, `is`: a variable, or the one asked for.
    fn setting(titled: &ConceptDescriptor, is: Term<Any>) -> anyhow::Result<ConceptQuery> {
        let mut setting = application(titled, &[]);
        setting.terms.insert(
            "this".into(),
            Term::Constant(Value::Entity("id:settings".parse()?)),
        );
        setting.terms.insert("title".into(), is);
        Ok(setting)
    }

    /// Reads of the settings that not every row goes through, or not by
    /// what changed: none makes the discovery decline, so the rows a change
    /// reaches are still found one by one. Beside each is a read of the
    /// same cell that every row does go through.
    #[dialog_common::test]
    async fn it_joins_a_change_that_not_every_row_goes_through() -> anyhow::Result<()> {
        let settings: Entity = "id:settings".parse()?;
        let titled = concept("title", "settings/title", Type::String);
        let title = fact("settings/title", &settings, "Dr")?;
        let everyone = Some(BTreeSet::from([alice()?]));
        let free = || setting(&titled, Term::var("t"));
        let read = |query: ConceptQuery| vec![Premise::Assert(Proposition::Concept(query))];

        let reached = reached_beside(read(free()?), None, title.clone()).await?;
        assert_eq!(reached, None, "every row reads the title");

        // Another rule concludes titles too, so a row may stand on one no
        // fact holds.
        let conferred = concept("title", "settings/conferred", Type::String);
        let second = DeductiveRule::new(
            titled.clone(),
            vec![premise(&conferred, &[("this", "this"), ("title", "title")])],
        )?;
        let reached = reached_beside(read(free()?), Some(second), title.clone()).await?;
        assert_eq!(reached, everyone, "a title of two definitions");

        // Rows hold by the absence of a hidden title, not through a title.
        let hidden = || setting(&titled, Term::constant("hidden".to_string()));
        let none = vec![Premise::Unless(Negation(Proposition::Concept(hidden()?)))];
        let reached = reached_beside(none, None, title.clone()).await?;
        assert_eq!(reached, everyone, "unless hidden");

        // The rows ask for a title other than the one that changed.
        let reached = reached_beside(read(hidden()?), None, title.clone()).await?;
        assert_eq!(reached, Some(BTreeSet::new()), "another title asked for");
        let asked = fact("settings/title", &settings, "hidden")?;
        let reached = reached_beside(read(hidden()?), None, asked).await?;
        assert_eq!(reached, None, "the title asked for");

        // Rows go through one of many titles.
        let many = ConceptDescriptor::try_from(vec![(
            "title",
            AttributeDescriptor::new(
                "settings/title".parse()?,
                "",
                Cardinality::Many,
                Some(Type::String),
            ),
        )])?;
        let reached =
            reached_beside(read(setting(&many, Term::var("t"))?), None, title.clone()).await?;
        assert_eq!(reached, everyone, "one of many titles");

        // The title is optional: a row holds without it.
        let attribute = |the: &str| -> anyhow::Result<AttributeDescriptor> {
            Ok(AttributeDescriptor::new(
                the.parse()?,
                "",
                Cardinality::One,
                Some(Type::String),
            ))
        };
        let fields: Vec<(String, ConceptFieldDescriptor)> = vec![
            (
                "title".into(),
                ConceptFieldDescriptor::optional(attribute("settings/title")?),
            ),
            (
                "name".into(),
                ConceptFieldDescriptor::required(attribute("settings/name")?),
            ),
        ];
        let optional = ConceptDescriptor::try_from(fields)?;
        let reached =
            reached_beside(read(setting(&optional, Term::var("t"))?), None, title).await?;
        assert!(reached.is_some(), "an optional title");
        Ok(())
    }

    /// What [`reads_changed_cell`] asks of a premise beside the cell itself:
    /// that it reads one value of it, and that a row needs it. A row can go
    /// through another of many values, and holds without an optional one.
    #[dialog_common::test]
    fn it_takes_a_cell_of_one_required_value_alone() -> anyhow::Result<()> {
        let settings: Entity = "id:settings".parse()?;
        let title = fact("settings/title", &settings, "Dr")?;
        let changes = changes_of(slice::from_ref(&title), &[]);
        let described = |cardinality| -> anyhow::Result<AttributeDescriptor> {
            Ok(AttributeDescriptor::new(
                "settings/title".parse()?,
                "",
                cardinality,
                Some(Type::String),
            ))
        };
        let read = |cardinality| {
            Premise::from(AttributeQuery::new(
                Term::from(the!("settings/title")),
                Term::from(settings.clone()),
                Term::<Any>::var("title"),
                Term::blank(),
                Some(cardinality),
            ))
        };
        assert!(reads_changed_cell(&read(Cardinality::One), &changes));
        assert!(!reads_changed_cell(&read(Cardinality::Many), &changes));

        let applied = |field: ConceptFieldDescriptor| -> anyhow::Result<Premise> {
            let name = AttributeDescriptor::new(
                "settings/name".parse()?,
                "",
                Cardinality::One,
                Some(Type::String),
            );
            let concept = ConceptDescriptor::try_from(vec![
                ("title".to_string(), field),
                ("name".to_string(), ConceptFieldDescriptor::required(name)),
            ])?;
            let query = setting(&concept, Term::var("title"))?;
            Ok(Premise::Assert(Proposition::Concept(query)))
        };
        let one = described(Cardinality::One)?;
        let required = applied(ConceptFieldDescriptor::required(one.clone()))?;
        let optional = applied(ConceptFieldDescriptor::optional(one))?;
        assert!(reads_changed_cell(&required, &changes));
        assert!(!reads_changed_cell(&optional, &changes));
        Ok(())
    }

    /// The head that a join gives rather than an equality: the page that
    /// the settings show. It is found by the join, the one page of the
    /// facts as they are, and is not taken as fixed.
    #[dialog_common::test]
    async fn it_joins_for_a_head_that_a_read_gives() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let settings: Entity = "id:settings".parse()?;
        let page: Entity = "id:page".parse()?;
        branch
            .transaction()
            .assert(the!("settings/page").of(settings.clone()).is(page.clone()))
            .assert(the!("report/name").of(alice()?).is("Alice".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        let roster = concept("name", "roster/name", Type::String);
        let mut shown = application(
            &concept("page", "settings/page", Type::Entity),
            &[("page", "this")],
        );
        shown
            .terms
            .insert("this".into(), Term::Constant(Value::Entity(settings)));
        let rule = DeductiveRule::new(
            roster.clone(),
            vec![
                Premise::Assert(Proposition::Concept(shown)),
                premise(
                    &concept("name", "report/name", Type::String),
                    &[("this", "someone"), ("name", "name")],
                ),
            ],
        )?;
        assert_eq!(fixed_head(Body::of(&rule)), None);
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let env = TestEnv::new(&branch, &operator, registry);
        let name = fact("report/name", &alice()?, "Alice")?;
        assert_eq!(
            affected_entities(&roster, &[name], &[], &env, || Some(&env), |_| true).await?,
            Some(BTreeSet::from([page]))
        );
        Ok(())
    }

    /// A change under an attribute no rule reads affects nothing: the
    /// tag's colour is not what the label is made of, so the document
    /// linking to the tag is not re-derived. A change to the tag
    /// itself is.
    #[dialog_common::test]
    async fn it_ignores_a_change_under_an_attribute_the_target_never_reads() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;

        let doc = Entity::new()?;
        let tag = Entity::new()?;
        branch
            .transaction()
            .assert(the!("doc/link").of(doc.clone()).is(tag.clone()))
            .assert(the!("doc/tag").of(tag.clone()).is("x".to_string()))
            .assert(the!("doc/color").of(tag.clone()).is("red".to_string()))
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let link = concept("to", "doc/link", Type::Entity);
        let tagged = concept("tag", "doc/tag", Type::String);
        let labelled = concept("label", "doc/label", Type::String);
        let rule = DeductiveRule::new(
            labelled.clone(),
            vec![
                premise(&link, &[("this", "this"), ("to", "tag")]),
                premise(&tagged, &[("this", "tag"), ("tag", "label")]),
            ],
        )?;
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let env = TestEnv::new(&branch, &operator, registry);

        let recoloured = Fact {
            the: "doc/color".parse()?,
            of: tag.clone(),
            is: Value::String("blue".to_string()),
        };
        assert_eq!(
            affected_entities(&labelled, &[recoloured], &[], &env, || Some(&env), |_| true).await?,
            Some(BTreeSet::new()),
            "a colour change reaches no label"
        );

        let retagged = Fact {
            the: "doc/tag".parse()?,
            of: tag.clone(),
            is: Value::String("y".to_string()),
        };
        assert_eq!(
            affected_entities(&labelled, &[retagged], &[], &env, || Some(&env), |_| true).await?,
            Some(BTreeSet::from([doc])),
            "a tag change reaches the document linking to it"
        );
        Ok(())
    }

    /// A premise reading a keyed collection's entries reads its own
    /// domain's facts alone. Its attribute slot is a variable, refined
    /// to the symbols under the domain; a fact of another relation, the
    /// title of a todo the list holds, is no entry of the list, and is
    /// not bound into it as one (the todo taken for a list, its title for
    /// the todo), which failed the recomputation with `Cannot assign
    /// variable`. An entry of the domain is bound into it and reaches the
    /// list holding it.
    #[dialog_common::test]
    async fn it_binds_a_change_into_a_keyed_read_only_from_its_domain() -> anyhow::Result<()> {
        use crate::rule::DeductiveRuleDescriptor;

        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let list = Entity::new()?;
        let todo = Entity::new()?;
        branch
            .transaction()
            .assert(the!("test.list.item/a").of(list.clone()).is(todo.clone()))
            .assert(
                the!("test.todo/title")
                    .of(todo.clone())
                    .is("Bread".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;

        let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "title": { "the": "test.list/titled", "as": "text:" } } },
            "when": [
                {
                    "assert": { "the": { "domain": "test.list.item", "keyed": "dictionary" },
                                "cardinality": "many" },
                    "where": { "of": { "?": { "name": "this" } },
                               "key": { "?": { "name": "key" } },
                               "is": { "?": { "name": "todo" } } }
                },
                {
                    "assert": { "the": { "symbol:": "test.todo/title" }, "cardinality": "one" },
                    "where": { "of": { "?": { "name": "todo" } },
                               "is": { "?": { "name": "title" } } }
                }
            ]
        }))?;
        let rule = rule.compile()?;
        let titled = rule.conclusion().clone();
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let env = TestEnv::new(&branch, &operator, registry);

        let retitled = Fact {
            the: "test.todo/title".parse()?,
            of: todo.clone(),
            is: Value::String("Bread".to_string()),
        };
        let reached =
            affected_entities(&titled, &[retitled], &[], &env, || Some(&env), |_| true).await?;
        assert!(
            reached.as_ref().is_some_and(|heads| !heads.contains(&todo)),
            "a title is no entry of a list, and its todo no list: {reached:?}"
        );

        let entry = Fact {
            the: "test.list.item/a".parse()?,
            of: list.clone(),
            is: Value::Entity(todo.clone()),
        };
        assert_eq!(
            affected_entities(&titled, &[entry], &[], &env, || Some(&env), |_| true).await?,
            Some(BTreeSet::from([list])),
            "an entry of the domain reaches the list holding it"
        );
        Ok(())
    }
}
