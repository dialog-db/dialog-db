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
//! derivation holds where the fact is absent. A rule that folds is on
//! both sides: one fact more gives its row another value and takes the
//! one it had. So the sideways join runs against the state the
//! derivation exists in. Joining every change against the new state alone misses a derivation two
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
//! A premise may name no entity: `(_ :game/top ?n)` finds a derived row by
//! its value. There is then no variable to bind a moved row's entity to, so
//! the body is read once with the entity named, and the heads kept are those
//! whose row came through one that moved. Where the premise is negated, they
//! are those that stand and that a row of one that moved denied on the other
//! side (#2233).
//!
//! The discovery over-approximates but never misses: a fact bound
//! into a premise it merely *could* match yields candidate heads,
//! and re-derivation settles the truth per head. `None` means the
//! discovery could not bound the affected set (recursion, a rule
//! shape it does not handle, an unplannable sideways join) and the
//! caller must fall back to full re-evaluation, which is always
//! sound.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::iter;
use std::mem;
use std::pin::pin;
use std::slice;

use dialog_capability::Provider;
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_corpus::encode_value_owned;
use futures_util::TryStreamExt as _;
use futures_util::future::{try_join, try_join_all};

use crate::attribute::LayersRead;
use crate::attribute::{Cardinality, Relation};
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::ConceptQuery;
use crate::concept::query::fixpoint::bind_changed;
use crate::corpus::{CorpusRelation, Fact, Type};
use crate::error::EvaluationError;
use crate::formula::number::Numeric;
use crate::negation::Negation;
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
        queue.extend(derived_concepts(body.premises(), env).await?);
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
            queue.extend(derived_concepts(&rule.analysis().premises, env).await?);
        }
    }
    if !joins {
        attributes.clear();
    }
    Ok(Elected::Of(attributes))
}

/// The concepts of the relations rules derive that `premises` read as
/// attributes: what those rules read is reached through them, as it is
/// through a concept premise.
async fn derived_concepts<'a, Env>(
    premises: &[Premise],
    env: &'a Env,
) -> Result<impl Iterator<Item = ConceptDescriptor> + use<Env>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let derived = derived_reads(premises, env).await?;
    Ok(derived.into_iter().map(|read| read.target.concept))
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

    /// Every head on both sides: where a read keeps one of an entity's
    /// values, a derivation gained takes the place of the value read
    /// before, and one lost uncovers another.
    fn on_both(mut self) -> Self {
        self.before.append(&mut self.after);
        self.after = self.before.clone();
        self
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
    /// How many heads one join may find before the set counts as not
    /// bounded; `None` for any number.
    most: Option<usize>,
}

impl<'a, Env, Before> States<'a, Env, Before>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
{
    /// The heads a derived row that moved, at one of `moved`, reaches through
    /// the premise at `at`, which names no entity. Every row of `body` is
    /// read, and those that hold through one that moved are kept: that reads
    /// what the last answer read, where to look up the entity that moved, and
    /// then its values, reads blocks no answer did. `None` as for
    /// [`joined`](Self::joined).
    async fn nameless(
        &self,
        body: Body<'_>,
        at: usize,
        moved: &Heads,
    ) -> Result<Option<Heads>, EvaluationError> {
        let Some(named) = asserted_of(&body.premises()[at], Term::var(MOVED)) else {
            return Ok(None);
        };
        let mut premises = body.premises().to_vec();
        premises[at] = named;
        let planner = Planner::with_types(premises, body.types().clone());
        let Ok(plan) = planner.plan(&Environment::new()) else {
            return Ok(None);
        };
        let head = Term::<Any>::var(body.head());
        let through = async |side: Side, moved: &BTreeSet<Entity>| {
            let mut heads = BTreeSet::new();
            if moved.is_empty() {
                return Ok(Some(heads));
            }
            let read = self.each_row(side, &plan, |row| {
                if came_through(row, moved)? {
                    heads.insert(entity_of(row, &head)?);
                }
                self.most
                    .is_none_or(|most| heads.len() <= most)
                    .then_some(())
            });
            let whole = read.await?;
            Ok::<_, EvaluationError>(whole.map(|()| heads))
        };
        let (before, after) = try_join(
            through(Side::Before, &moved.before),
            through(Side::After, &moved.after),
        )
        .await?;
        let (Some(before), Some(after)) = (before, after) else {
            return Ok(None);
        };
        Ok(Some(Heads { before, after }))
    }

    /// The heads a derived row that moved, at one of `moved`, reaches through
    /// the negated premise at `at`, which names no entity: those that stand
    /// on one side and that a row of an entity that moved denied on the
    /// other. What stands and what denied are each read as the last answer
    /// read them, and matched here: to join them reads, for each row that
    /// stands, a block where its values are. `None` as for
    /// [`joined`](Self::joined).
    async fn denied(
        &self,
        body: Body<'_>,
        at: usize,
        moved: &Heads,
    ) -> Result<Option<Heads>, EvaluationError> {
        let Some(named) = asserted_of(&body.premises()[at], Term::var(MOVED)) else {
            return Ok(None);
        };
        let others = body.premises().iter();
        let bound: HashSet<String> = others
            .filter(|premise| !matches!(premise, Premise::Unless(_)))
            .flat_map(names)
            .collect();
        let shared: BTreeSet<String> = names(&named)
            .into_iter()
            .filter(|name| bound.contains(name))
            .collect();
        let types = body.types().clone();
        let planner = Planner::with_types(vec![named], types.clone());
        let denies = planner.plan(&Environment::new());
        let planner = Planner::with_types(body.premises().to_vec(), types);
        let stands = planner.plan(&Environment::new());
        let (Ok(denies), Ok(stands)) = (denies, stands) else {
            return Ok(None);
        };
        let head = Term::<Any>::var(body.head());
        let on = async |side: Side, moved: &BTreeSet<Entity>| {
            if moved.is_empty() {
                return Ok(Some(BTreeSet::new()));
            }
            let mut denied = HashSet::new();
            let mut standing = Vec::new();
            let (denials, rows) = try_join(
                self.each_row(side, &denies, |row| {
                    if came_through(row, moved)? {
                        denied.insert(held(row, &shared));
                    }
                    Some(())
                }),
                self.each_row(side.derivation(true), &stands, |row| {
                    standing.push((entity_of(row, &head)?, held(row, &shared)));
                    Some(())
                }),
            )
            .await?;
            if denials.is_none() || rows.is_none() {
                return Ok(None);
            }
            // A row with nothing in a place says nothing of what stands
            // in that place on the other side: it may be reached.
            let any = denied.contains(&None);
            let reached = standing
                .into_iter()
                .filter(|(_, held)| any || held.is_none() || denied.contains(held));
            let heads: BTreeSet<_> = reached.map(|(entity, _)| entity).collect();
            let within = self.most.is_none_or(|most| heads.len() <= most);
            Ok::<_, EvaluationError>(within.then_some(heads))
        };
        let (after, before) = try_join(
            on(Side::Before, &moved.before),
            on(Side::After, &moved.after),
        )
        .await?;
        let (Some(before), Some(after)) = (before, after) else {
            return Ok(None);
        };
        Ok(Some(Heads { before, after }))
    }

    /// Hand `each` every row of `plan` on `side`, for as long as it takes
    /// them. `None` where it stopped, and as for [`joined`](Self::joined).
    async fn each_row(
        &self,
        side: Side,
        plan: &Conjunction,
        mut each: impl FnMut(&Match) -> Option<()> + ConditionalSend,
    ) -> Result<Option<()>, EvaluationError> {
        let env = match side {
            Side::Before => (self.before)(),
            Side::After => Some(self.after),
        };
        let Some(env) = env else {
            return Ok(None);
        };
        let mut rows = pin!(plan.clone().evaluate(Match::new().seed(), env));
        loop {
            let row = match (side, rows.try_next().await) {
                (_, Ok(Some(row))) => row,
                (_, Ok(None)) => return Ok(Some(())),
                (Side::Before, Err(_)) => return Ok(None),
                (Side::After, Err(error)) => return Err(error),
            };
            if each(&row).is_none() {
                return Ok(None);
            }
        }
    }

    /// The heads `body` has from each of `joins` ([`sideways_heads`]), asked
    /// for together, or `None` where they cannot be found: also where there
    /// is no state before the change to read, or reading it fails. That
    /// state is the caller's to have, not the query's to answer from: a rule
    /// withdrawn since may be one no read there can be joined through, and
    /// what is wrong with the store the caller learns where it evaluates the
    /// query whole.
    async fn joined(
        &self,
        body: Body<'_>,
        joins: Vec<Join>,
    ) -> Result<Option<Heads>, EvaluationError> {
        let mut heads = Heads::default();
        let mut plans = Plans::default();
        let mut asked = Vec::new();
        let head = Term::<Any>::var(body.head());
        for Join {
            side,
            matched,
            scope,
        } in joins
        {
            let env = match side {
                Side::Before => (self.before)(),
                Side::After => Some(self.after),
            };
            let Some(env) = env else {
                return Ok(None);
            };
            // The head may already be bound by the source premise itself.
            if let Ok(Binding::Present(Value::Entity(entity))) = matched.lookup(&head) {
                heads.on(side).insert(entity);
                continue;
            }
            let Some(plan) = plans.of(body, &scope) else {
                return Ok(None);
            };
            asked.push((side, plan, matched, env));
        }
        let mut asked = asked.into_iter();
        loop {
            let together: Vec<_> = asked
                .by_ref()
                .take(TOGETHER)
                .map(|(side, plan, matched, env)| {
                    let head = &head;
                    async move {
                        let found = sideways_heads(plan, matched, head, self.most, env).await;
                        match side {
                            Side::Before => Ok((side, found.unwrap_or(None))),
                            Side::After => found.map(|found| (side, found)),
                        }
                    }
                })
                .collect();
            if together.is_empty() {
                return Ok(Some(heads));
            }
            for (side, found) in try_join_all(together).await? {
                match found {
                    Some(found) => heads.on(side).extend(found),
                    None => return Ok(None),
                }
            }
        }
    }
}

/// How many joins are asked for at once.
const TOGETHER: usize = 64;

/// The variable a premise that names no entity binds it to, where the rows
/// that hold through one that moved are looked for. No premise can spell it: a
/// variable's name begins with a letter.
const MOVED: &str = "~moved";

/// `premise` as it holds, a negated one as what it denies, with `entity` in
/// the place of the entity it is about. `None` for a premise about none.
fn asserted_of(premise: &Premise, entity: Term<Entity>) -> Option<Premise> {
    let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
    let proposition = match proposition {
        Proposition::Attribute(query) => {
            Proposition::Attribute(Box::new(query.as_ref().clone().with_of(entity)))
        }
        Proposition::Concept(query) => {
            let mut query = query.clone();
            query.terms.insert("this".to_string(), entity.into());
            Proposition::Concept(query)
        }
        _ => return None,
    };
    Some(Premise::Assert(proposition))
}

/// The entity `row` holds in `term`'s place.
fn entity_of(row: &Match, term: &Term<Any>) -> Option<Entity> {
    match row.lookup(term) {
        Ok(Binding::Present(Value::Entity(entity))) => Some(entity),
        _ => None,
    }
}

/// Whether the entity that `row` holds through is one of `moved`.
fn came_through(row: &Match, moved: &BTreeSet<Entity>) -> Option<bool> {
    Some(moved.contains(&entity_of(row, &Term::var(MOVED))?))
}

/// The variables `premise` names, also within a pattern.
fn names(premise: &Premise) -> Vec<String> {
    let parameters = premise.parameters();
    let names = parameters.leaves().filter_map(Term::name);
    names.map(str::to_string).collect()
}

/// What `row` holds in each of `places`, equal for two rows that agree: a
/// number is held by its value, whatever type it was written as. `None`
/// where some place holds nothing.
fn held(row: &Match, places: &BTreeSet<String>) -> Option<Vec<Vec<u8>>> {
    let value = |place: &String| {
        let value = row.get(place)?.as_value()?;
        let number = Numeric::try_from(value.clone()).ok();
        let exact = number.and_then(|number| {
            [Type::UnsignedInt, Type::SignedInt, Type::Float]
                .into_iter()
                .find_map(|kind| number.instantiate(kind))
        });
        Some(encode_value_owned(
            &exact.map_or_else(|| value.clone(), Value::from),
        ))
    };
    places.iter().map(value).collect()
}

/// What a change bound into one premise of a body, for the rest to be joined
/// with on the side its derivation is on.
struct Join {
    side: Side,
    matched: Match,
    scope: Environment,
}

/// The head entities of the concept `query` applies, read in the layers
/// it reads, that the changed facts can affect, or `None` when the set cannot be bounded and the caller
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
/// Nested concept premises are followed to arbitrary depth: the
/// reachable concepts form an acyclic graph (recursion anywhere in
/// it returns `None`), each is resolved once, and affected sets are
/// computed bottom-up — a target's affected heads feed the premises
/// that apply it, so a change can propagate through any number of
/// derivation layers.
pub async fn affected_entities<'a, Env, Before>(
    query: &ConceptQuery,
    asserted: &[Fact],
    retracted: &[Fact],
    after: &'a Env,
    before: Before,
) -> Result<Option<BTreeSet<Entity>>, EvaluationError>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
{
    let root = Target::of(query);
    let key = root.key();
    let states = States {
        before,
        after,
        most: None,
    };
    let changes = changes_of(asserted, retracted);
    let Some(mut affected) = reached(vec![root], Some(&key), &changes, &states).await? else {
        return Ok(None);
    };
    Ok(affected.remove(&key).map(Heads::into_union))
}

/// The head entities of a body asked with no rule
/// ([`Application::body`](crate::query::Application::body)) that the
/// changed facts can affect, or `None` when the set cannot be bounded, as
/// [`affected_entities`] finds them for a concept: the concepts its
/// concept premises apply are resolved and their affected heads computed
/// bottom-up, and the body's own heads are found as an entity-local
/// rule's are, or by the delta join a rule that reads other entities
/// takes, with the body's head variable in the place of `?this`.
pub async fn affected_by_body<'a, Env, Before>(
    body: Body<'_>,
    asserted: &[Fact],
    retracted: &[Fact],
    after: &'a Env,
    before: Before,
) -> Result<Option<BTreeSet<Entity>>, EvaluationError>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
{
    let states = States {
        before,
        after,
        most: None,
    };
    let changes = changes_of(asserted, retracted);
    let derived = derived_reads(body.premises(), states.after).await?;
    let targets: Vec<Target> = body
        .premises()
        .iter()
        .filter_map(concept_premise)
        .map(|(query, _)| Target::of(query))
        .chain(derived.iter().map(|read| read.target.clone()))
        .collect();
    let Some(affected) = reached(targets, None, &changes, &states).await? else {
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

/// What evaluating one premise reads, through every rule it reaches.
#[derive(Clone, Debug, Default)]
pub struct PremiseReads {
    /// The attributes read, as the terms naming them.
    attributes: Vec<Term<Relation>>,
    /// Whether some rule reads other entities than the one it is about, so
    /// that a fact of one entity can move a row of another.
    joins: bool,
    /// Whether some rule reached reads itself.
    recurs: bool,
    /// Whether a rule the premise reaches through another folds its rows.
    /// Such a rule answers for one entity by reading them all, unless the
    /// entity is named to it, which only the premise's own read does.
    folds_beneath: bool,
}

impl PremiseReads {
    /// Whether a fact of one entity can move a row of another.
    pub fn joins(&self) -> bool {
        self.joins
    }

    /// Whether the premise answers for one entity by reading no more than
    /// that entity's rows are made of: no rule it reaches reads itself, and
    /// none beneath its own folds its rows.
    pub fn is_by_entity(&self) -> bool {
        !self.recurs && !self.folds_beneath
    }

    /// Whether a fact under `the` is among what is read.
    pub fn includes(&self, the: &dialog_corpus::Relation) -> bool {
        let attribute = Value::from(Relation::from(the.clone()));
        self.attributes
            .iter()
            .any(|read| reads_relation(read, &attribute))
    }
}

/// What `premise`, a concept's or an attribute's, reads: the attributes of
/// its own and of every rule reached from it. A caller holding many changed
/// facts asks only after those that can reach the premise.
pub async fn reads_of_premise<'a, Env>(
    premise: &Premise,
    env: &'a Env,
) -> Result<PremiseReads, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut reads = PremiseReads::default();
    let mut queue = Vec::new();
    let mut seen = BTreeSet::new();
    let mut premises = vec![premise.clone()];
    let mut own = None;
    loop {
        for premise in &premises {
            if let Some(slots) = attribute_premise(premise) {
                reads.attributes.push(slots.the.clone());
            }
            if let Some((query, _)) = concept_premise(premise) {
                queue.push(query.predicate.clone());
            }
        }
        queue.extend(derived_concepts(&premises, env).await?);
        premises.clear();
        // What the premise itself reads.
        let own = own.get_or_insert_with(|| -> BTreeSet<Entity> {
            queue.iter().map(ConceptDescriptor::this).collect()
        });
        let Some(descriptor) = queue.pop() else {
            return Ok(reads);
        };
        if !seen.insert(descriptor.this()) {
            continue;
        }
        let beneath = !own.contains(&descriptor.this());
        let bundle = Provider::<SelectRules>::execute(env, descriptor).await?;
        reads.recurs |= bundle.recursion().is_some();
        reads.folds_beneath |= beneath && bundle.reducing().next().is_some();
        for rule in bundle.rules() {
            reads.joins |= !reads_only_this(rule);
            premises.extend(rule.analysis().premises.iter().cloned());
        }
    }
}

/// The entities at which the rows of `premise` alone, a concept's or an
/// attribute's, can have moved with the changed facts, or `None` when they
/// cannot be bounded, or one change reaches more than `most` of them through
/// what other entities hold: as [`affected_entities`] finds them for a concept a
/// query asks, and for a relation its facts and what rules derive of it.
pub async fn affected_by_premise<'a, Env, Before>(
    premise: &Premise,
    asserted: &[Fact],
    retracted: &[Fact],
    most: usize,
    after: &'a Env,
    before: Before,
) -> Result<Option<BTreeSet<Entity>>, EvaluationError>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
{
    let states = States {
        before,
        after,
        most: Some(most),
    };
    let changes = changes_of(asserted, retracted);
    let premises = slice::from_ref(premise);
    let mut entities = BTreeSet::new();
    let targets = match concept_premise(premise) {
        Some((query, _)) => vec![Target::of(query)],
        None if attribute_premise(premise).is_some() => {
            for change in &changes {
                if reading_attribute(premises, change.fact).next().is_some() {
                    entities.insert(change.fact.of.clone());
                }
            }
            let derived = derived_reads(premises, after).await?;
            derived.into_iter().map(|read| read.target).collect()
        }
        None => return Ok(None),
    };
    let keys: Vec<TargetKey> = targets.iter().map(Target::key).collect();
    let Some(mut affected) = reached(targets, None, &changes, &states).await? else {
        return Ok(None);
    };
    for key in keys {
        entities.extend(
            affected
                .remove(&key)
                .map(Heads::into_union)
                .unwrap_or_default(),
        );
    }
    Ok(Some(entities))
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

/// A concept as some body reads it: in the layers its fields name, so one
/// read finds what another does not.
#[derive(Clone, Debug)]
struct Target {
    concept: ConceptDescriptor,
    layers: LayersRead,
}

/// What tells one [`Target`] from another.
type TargetKey = (Entity, LayersRead);

impl Target {
    /// The concept `query` applies, as it is read.
    fn of(query: &ConceptQuery) -> Self {
        Self {
            concept: query.predicate.clone(),
            layers: LayersRead::of(&query.predicate, Some(&query.terms)),
        }
    }

    fn key(&self) -> TargetKey {
        (self.concept.this(), self.layers.clone())
    }

    /// Whether some field of the concept picks one of an entity's values.
    fn picks(&self) -> bool {
        self.concept.with().iter().any(|(_, f)| f.pick().is_some())
    }

    /// Whether the concept is a relation read as one value.
    fn is_one_valued(&self) -> bool {
        let field = self.concept.attribute_field();
        field.is_some_and(|(_, field)| field.descriptor().cardinality() == Cardinality::One)
    }
}

/// A rule of a [`Target`] as its body is evaluated, with the reads of
/// derived relations its attribute premises make.
type Reading = (DeductiveRule, Vec<DerivedRead>);

/// The candidate heads of every concept reachable from `roots`, by
/// concept and the layers it is read in, or `None` when the set cannot be bounded.
///
/// Nested concept premises are followed to arbitrary depth: the
/// reachable concepts form an acyclic graph (recursion anywhere in it
/// returns `None`), each is resolved once, and affected sets are
/// computed bottom-up, so a target's affected heads feed the premises
/// that apply it. `asked` is the root the query itself asks, if it asks a
/// concept: no body reads that one.
async fn reached<'a, Env, Before>(
    roots: Vec<Target>,
    asked: Option<&TargetKey>,
    changes: &[Change<'_>],
    states: &States<'a, Env, Before>,
) -> Result<Option<HashMap<TargetKey, Heads>>, EvaluationError>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
{
    // Collect the reachable concepts and their resolved rules, each
    // with the reads of derived relations its attribute premises make.
    // And whether a body reading the target keeps one of its values.
    let mut rules_of: HashMap<TargetKey, (Vec<Reading>, bool)> = HashMap::new();
    let mut targets_of: HashMap<TargetKey, HashSet<TargetKey>> = HashMap::new();
    let mut queue = roots;
    while let Some(target) = queue.pop() {
        let key = target.key();
        if rules_of.contains_key(&key) {
            continue;
        }
        let (picks, one_valued) = (target.picks(), target.is_one_valued());
        let mut bundle = Provider::<SelectRules>::execute(states.after, target.concept).await?;
        bundle = bundle.concluding_in(&target.layers);
        if bundle.recursion().is_some() {
            return Ok(None);
        }
        let mut rules = Vec::with_capacity(1 + bundle.installed().len());
        let mut targets = HashSet::new();
        for rule in bundle.rules().cloned() {
            for premise in rule.analysis().premises() {
                if let Some((query, _)) = concept_premise(premise) {
                    let target = Target::of(query);
                    targets.insert(target.key());
                    queue.push(target);
                }
            }
            let premises = &rule.analysis().premises;
            let mut derived = derived_reads(premises, states.after).await?;
            // The relation's own read of what is stored under it reaches
            // its heads by the facts changed, as any attribute read does.
            derived.retain(|read| read.target.concept.this() != key.0);
            for read in &derived {
                targets.insert(read.target.key());
                queue.push(read.target.clone());
            }
            rules.push((rule, derived));
        }
        // A body reading the target keeps one of what its rules derive for
        // an entity. Where it is stored alone, the changed claims of its
        // cell stand on both sides already. What the query asks for itself
        // is read by no body.
        let derived = rules.len() > 1 || rules.iter().any(|(_, reads)| !reads.is_empty());
        let keeps_one = asked != Some(&key) && (picks || (one_valued && derived));
        targets_of.insert(key.clone(), targets);
        rules_of.insert(key, (rules, keeps_one));
    }

    // Bottom-up: a concept computes once every target it applies
    // has. The graph is acyclic (recursion returned above), so this
    // always makes progress.
    let mut affected: HashMap<TargetKey, Heads> = HashMap::new();
    let mut pending: Vec<TargetKey> = rules_of.keys().cloned().collect();
    while !pending.is_empty() {
        let ready: Vec<TargetKey> = pending
            .iter()
            .filter(|target| {
                targets_of[*target]
                    .iter()
                    .all(|target| affected.contains_key(target))
            })
            .cloned()
            .collect();
        if ready.is_empty() {
            // Unreachable for an acyclic graph; bail rather than spin.
            return Ok(None);
        }
        for target in &ready {
            let mut heads = Heads::default();
            let (rules, keeps_one) = &rules_of[target];
            for (rule, derived) in rules {
                let mut found = Heads::default();
                if rule.analysis().is_entity_local() && derived.is_empty() {
                    local_heads(&rule.analysis().premises, changes, &mut found);
                } else {
                    let body = Body::of(rule);
                    match body_heads(body, derived, changes, &affected, states).await? {
                        Some(heads) => found = heads,
                        None => return Ok(None),
                    }
                }
                // A row more in what a rule folds gives the fold another
                // value, and takes the one it had: a greater maximum, a
                // count of one more.
                if !rule.reduce().is_empty() {
                    found = found.on_both();
                }
                heads.before.append(&mut found.before);
                heads.after.append(&mut found.after);
            }
            if *keeps_one {
                heads = heads.on_both();
            }
            affected.insert(target.clone(), heads);
        }
        pending.retain(|target| !ready.contains(target));
    }
    Ok(Some(affected))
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
    /// Whether the premise reads one of its cell's values.
    one: bool,
}

fn attribute_premise(premise: &Premise) -> Option<Slots<'_>> {
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => Some(Slots {
            the: query.the(),
            of: query.of(),
            is: query.is(),
            bind: Bind::Exact { negated: false },
            one: query.cardinality() == Cardinality::One,
        }),
        Premise::Assert(Proposition::OptionalAttribute(query)) => Some(Slots {
            the: query.query().the(),
            of: query.of(),
            is: query.is(),
            bind: Bind::Optional,
            one: query.query().cardinality() == Cardinality::One,
        }),
        Premise::Unless(Negation(Proposition::Attribute(query))) => Some(Slots {
            the: query.the(),
            of: query.of(),
            is: query.is(),
            bind: Bind::Exact { negated: true },
            one: query.cardinality() == Cardinality::One,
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
    affected: &HashMap<TargetKey, Heads>,
    states: &States<'a, Env, Before>,
) -> Result<Option<Heads>, EvaluationError>
where
    Env: crate::Scope<'a>,
    Before: Fn() -> Option<&'a Env> + ConditionalSync,
{
    let premises = body.premises();
    let mut heads = Heads::default();
    let mut joins = Vec::new();
    let mut nameless = Vec::new();

    for (at, premise) in premises.iter().enumerate() {
        // Attribute premises (positive, optional, or negated) are
        // matched directly by the changed facts. An exact binding
        // takes the fact's value too; an optional one binds the
        // subject only, so each side reads the value it has there.
        if let Some(slots) = attribute_premise(premise) {
            let Slots {
                the, of, is, bind, ..
            } = slots;
            // A cell of the head's own, read as one value: which value is
            // read may change with any claim of it, so the head is reached
            // whatever value the premise asks for, as an entity-local
            // body's is.
            let own = slots.one && of.name() == Some(body.head());
            for change in changes {
                let fact = change.fact;
                let attribute = Value::from(Relation::from(fact.the.clone()));
                // A fact of a relation the premise does not read binds
                // nothing into it: a keyed collection's premise reads
                // its domain's entries alone.
                if !reads_relation(the, &attribute) {
                    continue;
                }
                if own {
                    heads.before.insert(fact.of.clone());
                    heads.after.insert(fact.of.clone());
                    continue;
                }
                let mut matched = Match::new();
                let mut scope = Environment::new();
                if !bind_changed(&mut matched, &mut scope, the, attribute) {
                    continue;
                }
                if !bind_changed(&mut matched, &mut scope, of, Value::Entity(fact.of.clone())) {
                    continue;
                }
                if matches!(bind, Bind::Exact { .. })
                    && !bind_changed(&mut matched, &mut scope, is, fact.is.clone())
                {
                    continue;
                }
                joins.extend(bind.sides(change.exists).map(|side| Join {
                    side,
                    matched: matched.clone(),
                    scope: scope.clone(),
                }));
            }
            continue;
        }

        // Concept premises (positive or negated): the change's
        // effect on the target is its already-computed affected
        // set; each affected target head, bound into the premise's
        // `this` slot, joins sideways to candidate heads, on the
        // side the target's derivation is on.
        if let Some((query, negated)) = concept_premise(premise) {
            let Some(target_heads) = affected.get(&Target::of(query).key()) else {
                return Ok(None);
            };
            let this = match query.terms.get("this") {
                Some(this) if !this.is_blank() => this,
                _ => {
                    nameless.push((at, negated, target_heads));
                    continue;
                }
            };
            for (target_side, entities) in target_heads.sides() {
                let side = target_side.derivation(negated);
                for entity in entities {
                    let mut matched = Match::new();
                    let mut scope = Environment::new();
                    if !bind_changed(
                        &mut matched,
                        &mut scope,
                        this,
                        Value::Entity(entity.clone()),
                    ) {
                        continue;
                    }
                    joins.push(Join {
                        side,
                        matched,
                        scope,
                    });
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
        let Some(target_heads) = affected.get(&read.target.key()) else {
            return Ok(None);
        };
        let Some(Slots { of, bind, .. }) = attribute_premise(&premises[read.premise]) else {
            return Ok(None);
        };
        if let Bind::Exact { negated } = bind
            && of.is_blank()
        {
            nameless.push((read.premise, negated, target_heads));
            continue;
        }
        for (target_side, entities) in target_heads.sides() {
            let sides = match bind {
                Bind::Exact { negated } => vec![target_side.derivation(negated)],
                Bind::Optional => vec![Side::Before, Side::After],
            };
            for entity in entities {
                let mut matched = Match::new();
                let mut scope = Environment::new();
                let value = Value::Entity(entity.clone());
                if !bind_changed(&mut matched, &mut scope, of, value) {
                    continue;
                }
                joins.extend(sides.iter().map(|side| Join {
                    side: *side,
                    matched: matched.clone(),
                    scope: scope.clone(),
                }));
            }
        }
    }

    let through = async |(at, negated, moved): (usize, bool, &Heads)| match negated {
        true => states.denied(body, at, moved).await,
        false => states.nameless(body, at, moved).await,
    };
    let (joined, through) = try_join(
        states.joined(body, joins),
        try_join_all(nameless.into_iter().map(through)),
    )
    .await?;
    for found in iter::once(joined).chain(through) {
        let Some(found) = found else {
            return Ok(None);
        };
        heads.before.extend(found.before);
        heads.after.extend(found.after);
    }
    Ok(Some(heads))
}

/// The read of its relation's attribute concept an attribute premise
/// makes when some rule may derive the relation: the premise, by its
/// position in the body, and the concept whose affected heads reach it.
struct DerivedRead {
    premise: usize,
    target: Target,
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
                    target: Target::of(&read),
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
                target: Target::of(&read),
            });
        }
    }
    Ok(reads)
}

/// What changed facts moved of the derived rows one premise reads: the
/// entities a derivation through the premise may have been lost at, and
/// those one may have been gained at, for the premise's entity slot.
#[derive(Clone, Debug)]
pub(crate) struct MovedRead {
    /// The premise, by its position in the body.
    pub premise: usize,
    /// The premise's entity slot.
    pub this: Term<Any>,
    pub lost: BTreeSet<Entity>,
    pub gained: BTreeSet<Entity>,
}

/// One concept reachable from a premise, as far as a change is concerned.
struct Reachable {
    /// Whether a changed fact is under an attribute its rules read.
    touched: bool,
    /// Whether it answers one of several derived rows, or folds them: a
    /// row it gains may then be one it loses another for, which the side
    /// of the change does not say.
    picks: bool,
    targets: Vec<Entity>,
}

/// Every relation read by the rules deriving `roots`, and by those deriving
/// what they read, whose facts alone decide what they derive. `None` where one
/// is not named: a premise whose relation is a variable, an entry of a keyed
/// collection, or one that asks something else than facts.
pub(crate) async fn relations_read<'a, Env>(
    roots: Vec<ConceptDescriptor>,
    env: &'a Env,
) -> Result<Option<BTreeSet<CorpusRelation>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut relations = BTreeSet::new();
    let mut found = BTreeSet::new();
    let mut queue = roots;
    while let Some(concept) = queue.pop() {
        if !found.insert(concept.this()) {
            continue;
        }
        let bundle = Provider::<SelectRules>::execute(env, concept).await?;
        for rule in bundle.rules() {
            let premises = &rule.analysis().premises;
            for premise in premises {
                let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) =
                    premise;
                let query = match proposition {
                    Proposition::Attribute(query) => &**query,
                    Proposition::OptionalAttribute(query) => query.query(),
                    Proposition::Concept(_)
                    | Proposition::Formula(_)
                    | Proposition::Constraint(_) => continue,
                    Proposition::Resolver(_) | Proposition::Shaped(_) => return Ok(None),
                };
                match query.the() {
                    Term::Constant(Value::Symbol(relation)) => {
                        relations.insert(relation.clone());
                    }
                    _ => return Ok(None),
                }
            }
            let reads = reads_of(premises, env).await?;
            queue.extend(reads.into_iter().map(|read| read.target.concept));
        }
    }
    Ok(Some(relations))
}

/// What the changed facts moved of the derived rows the premises of each
/// of `bodies` read, body by body: a concept's rows, and a relation's that
/// rules derive. A premise the changes do not reach is left out. `None`
/// when what moved cannot be bounded, and the caller must evaluate anew.
///
/// It asks no state from before the change, so a body that reads other
/// entities is bounded only for the derivations the change produced: a
/// fact withdrawn under one is a `None`, unless nothing it reads changed.
pub(crate) async fn moved_reads<'a, Env>(
    bodies: &[&[Premise]],
    asserted: &[Fact],
    retracted: &[Fact],
    env: &'a Env,
) -> Result<Option<Vec<Vec<MovedRead>>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let changes = changes_of(asserted, retracted);
    let mut reads = Vec::with_capacity(bodies.len());
    let mut roots = Vec::new();
    for premises in bodies {
        let read = reads_of(premises, env).await?;
        roots.extend(read.iter().map(|read| read.target.concept.clone()));
        reads.push(read);
    }
    let reachable = reachable(roots, &changes, env).await?;

    // Only what a change reaches is resolved further: a recursion beneath
    // the premises, or a rule whose join cannot be bounded, costs nothing
    // to a change none of its rules reads.
    let mut touched = Vec::new();
    for read in reads.iter().flatten() {
        let mut beneath = BTreeSet::new();
        let mut queue = vec![read.target.concept.this()];
        while let Some(entity) = queue.pop() {
            if beneath.insert(entity.clone()) {
                queue.extend(reachable[&entity].targets.iter().cloned());
            }
        }
        if !beneath.iter().any(|entity| reachable[entity].touched) {
            continue;
        }
        // A pick further down gains one row and loses another, and only
        // the first is followed from there up.
        let root = read.target.concept.this();
        if beneath
            .iter()
            .any(|entity| *entity != root && reachable[entity].picks)
        {
            return Ok(None);
        }
        touched.push(read.target.clone());
    }
    let affected = if touched.is_empty() {
        HashMap::new()
    } else {
        let states = States {
            before: || None,
            after: env,
            most: None,
        };
        match reached(touched, None, &changes, &states).await? {
            Some(affected) => affected,
            None => return Ok(None),
        }
    };

    let mut moved = Vec::with_capacity(bodies.len());
    for (premises, reads) in bodies.iter().zip(reads) {
        let mut found = Vec::new();
        for read in reads {
            let root = read.target.concept.this();
            let Some(heads) = affected.get(&read.target.key()) else {
                continue;
            };
            if heads.before.is_empty() && heads.after.is_empty() {
                continue;
            }
            let Some((this, bind, picks)) = read_slot(&premises[read.premise]) else {
                return Ok(None);
            };
            let (mut lost, mut gained) = (heads.before.clone(), heads.after.clone());
            if picks || reachable[&root].picks || bind == Bind::Optional {
                lost.extend(gained.iter().cloned());
                gained = lost.clone();
            } else if bind == (Bind::Exact { negated: true }) {
                mem::swap(&mut lost, &mut gained);
            }
            found.push(MovedRead {
                premise: read.premise,
                this,
                lost,
                gained,
            });
        }
        moved.push(found);
    }
    Ok(Some(moved))
}

/// The entity slot of a premise that reads derived rows, how a row binds
/// into it, and whether it reads one row of several.
fn read_slot(premise: &Premise) -> Option<(Term<Any>, Bind, bool)> {
    if let Some((query, negated)) = concept_premise(premise) {
        let bind = if query.widens() {
            Bind::Optional
        } else {
            Bind::Exact { negated }
        };
        return Some((query.terms.get("this")?.clone(), bind, false));
    }
    let picks = match premise {
        Premise::Assert(Proposition::Attribute(query))
        | Premise::Unless(Negation(Proposition::Attribute(query))) => query.cardinality(),
        Premise::Assert(Proposition::OptionalAttribute(query)) => query.query().cardinality(),
        _ => return None,
    } == Cardinality::One;
    let slots = attribute_premise(premise)?;
    Some((slots.of.clone().into(), slots.bind, picks))
}

/// The reads of derived rows `premises` make: its concept premises, and
/// its attribute premises over a relation some rule derives.
async fn reads_of<'a, Env>(
    premises: &[Premise],
    env: &'a Env,
) -> Result<Vec<DerivedRead>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut reads = derived_reads(premises, env).await?;
    for (premise, read) in premises.iter().enumerate() {
        if let Some((query, _)) = concept_premise(read) {
            reads.push(DerivedRead {
                premise,
                target: Target::of(query),
            });
        }
    }
    Ok(reads)
}

/// Every concept reachable from `roots` through the rules that conclude
/// it, recursion included.
async fn reachable<'a, Env>(
    roots: Vec<ConceptDescriptor>,
    changes: &[Change<'_>],
    env: &'a Env,
) -> Result<HashMap<Entity, Reachable>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut found = HashMap::new();
    let mut queue = roots;
    while let Some(descriptor) = queue.pop() {
        let entity = descriptor.this();
        if found.contains_key(&entity) {
            continue;
        }
        let elects = descriptor
            .with()
            .iter()
            .any(|(_, field)| field.cardinality() == Cardinality::One);
        let bundle = Provider::<SelectRules>::execute(env, descriptor).await?;
        let mut node = Reachable {
            touched: false,
            picks: false,
            targets: Vec::new(),
        };
        let mut rules = 0usize;
        for rule in bundle.rules() {
            rules += 1;
            let premises = &rule.analysis().premises;
            node.touched |= changes
                .iter()
                .any(|change| reading_attribute(premises, change.fact).next().is_some());
            let mut reads = reads_of(premises, env).await?;
            reads.retain(|read| read.target.concept.this() != entity);
            // Electing among stored claims is learned of from the claims:
            // the caller counts every claim of a cell that is read so as
            // moved with one of them (`elected_attributes`).
            let stored = reads.is_empty()
                && rule.analysis().is_entity_local()
                && !premises.iter().any(reads_many);
            node.picks |= !rule.reduce().is_empty()
                || (elects && !stored)
                || reads.iter().any(|read| {
                    read_slot(&premises[read.premise]).is_none_or(|(_, _, picks)| picks)
                });
            for read in reads {
                node.targets.push(read.target.concept.this());
                queue.push(read.target.concept);
            }
        }
        node.picks |= elects && rules > 1;
        found.insert(entity, node);
    }
    Ok(found)
}

/// Whether `premise` reads every claim of an attribute's cell.
fn reads_many(premise: &Premise) -> bool {
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => query.cardinality() == Cardinality::Many,
        Premise::Assert(Proposition::OptionalAttribute(query)) => {
            query.query().cardinality() == Cardinality::Many
        }
        _ => false,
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

/// Join the premises of a body, as `plan` orders them, against the bound
/// match and project `head` (the body's head variable, `?this` for a rule) of
/// every result. The premise the change was bound into is joined like the
/// rest: what the change bound seeds it, and reading it again on this side
/// binds whatever else it binds. `None` when a result leaves the head
/// unbound, or once there are more than `most`: the caller falls back.
async fn sideways_heads<'a, Env>(
    plan: Conjunction,
    matched: Match,
    head: &Term<Any>,
    most: Option<usize>,
    env: &'a Env,
) -> Result<Option<BTreeSet<Entity>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut heads = BTreeSet::new();
    let mut results = pin!(plan.evaluate(matched.seed(), env));
    while let Some(result) = results.try_next().await? {
        match result.lookup(head) {
            Ok(Binding::Present(Value::Entity(entity))) => {
                heads.insert(entity);
            }
            _ => return Ok(None),
        }
        if most.is_some_and(|most| heads.len() > most) {
            return Ok(None);
        }
    }
    Ok(Some(heads))
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::attribute::query::DynamicAttributeQuery;
    use crate::attribute::{AttributeDescriptor, Cardinality, Type};
    use crate::concept::descriptor::ConceptFieldDescriptor;
    use crate::constraint::{Coalesce, Constraint, LessThan};
    use crate::parameters::Parameters;
    use crate::rule::types::TypeEnv;
    use crate::session::RuleRegistry;
    use crate::source::test::TestEnv;
    use crate::the;
    use dialog_peer::helpers::{test_repo, test_session_with_peer};
    use std::slice;
    use std::sync::Arc;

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

    /// `concept` read with no terms.
    fn applied(concept: &ConceptDescriptor) -> ConceptQuery {
        application(concept, &[])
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
            affected_entities(&applied(&mentored), &[], &retracted, &after_env, || Some(
                &before_env
            ))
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
            affected_entities(&applied(&unmentored), &asserted, &[], &after_env, || Some(
                &before_env
            ))
            .await?,
            Some(BTreeSet::from([bob])),
            "the row both badges undo is reached through either"
        );
        Ok(())
    }

    /// A derived row found by its value alone, its entity named nowhere else,
    /// reaches the heads that hold the values it moved between and none of
    /// the others, however many (#2233): read or negated, by its relation or
    /// by its concept, a text or a number, in a rule and in a body asked with
    /// none.
    #[dialog_common::test]
    async fn it_reaches_by_value_what_a_nameless_derived_row_moves() -> anyhow::Result<()> {
        reaches_by_value(Type::String, |at| Value::String(at.to_string())).await?;
        reaches_by_value(Type::UnsignedInt, |at| Value::UnsignedInt(at as u128)).await
    }

    async fn reaches_by_value(kind: Type, value: fn(usize) -> Value) -> anyhow::Result<()> {
        let prized = concept("at", "prize/at", kind);
        let scored = concept("score", "game/score", kind);
        let resulted = concept("result", "game/result", kind);
        let won = concept("at", "prize/won", kind);
        let result = DeductiveRule::new(
            resulted.clone(),
            vec![premise(&scored, &[("this", "this"), ("score", "result")])],
        )?;
        let by_relation = Proposition::Attribute(Box::new(DynamicAttributeQuery::new(
            Term::from(the!("game/result")),
            Term::blank(),
            Term::var("at"),
            Term::blank(),
            Some(Cardinality::One),
        )));
        let by_concept = Proposition::Concept(application(&resulted, &[("result", "at")]));

        let by_stored = Proposition::Concept(application(&scored, &[("score", "at")]));

        for others in [3, 30, 200] {
            let (operator, profile) = test_session_with_peer().await;
            let repo = test_repo(&operator, &profile).await;
            let before = repo.branch("before").open().perform(&operator).await?;
            let after = repo.branch("after").open().perform(&operator).await?;
            let game = Entity::new()?;
            let prizes = (0..others + 2)
                .map(|_| Entity::new())
                .collect::<Result<Vec<_>, _>>()?;
            for (branch, score) in [(&before, 0), (&after, 1)] {
                let mut write = branch.transaction();
                let score_of = the!("game/score").of(game.clone());
                write = match value(score) {
                    Value::String(score) => write.assert(score_of.is(score)),
                    _ => write.assert(score_of.is(score as u64)),
                };
                for (at, prize) in prizes.iter().enumerate() {
                    let prize_at = the!("prize/at").of(prize.clone());
                    write = match value(at) {
                        Value::String(at) => write.assert(prize_at.is(at)),
                        _ => write.assert(prize_at.is(at as u64)),
                    };
                }
                write.commit().publish().perform(&operator).await?;
            }
            let mut registry = RuleRegistry::new();
            registry.register(result.clone())?;
            let before = TestEnv::new(&before, &operator, registry.clone());
            let after = TestEnv::new(&after, &operator, registry);
            let moved_to = |score| {
                anyhow::Ok(Fact {
                    the: "game/score".parse()?,
                    of: game.clone(),
                    is: value(score),
                })
            };
            let asserted = [moved_to(1)?];
            let retracted = [moved_to(0)?];
            let moved = BTreeSet::from([prizes[0].clone(), prizes[1].clone()]);
            for read in [&by_relation, &by_concept, &by_stored] {
                for premise_read in [
                    Premise::Assert(read.clone()),
                    Premise::Unless(Negation(read.clone())),
                ] {
                    let premises = vec![
                        premise(&prized, &[("this", "this"), ("at", "at")]),
                        premise_read.clone(),
                    ];
                    let types = Arc::new(TypeEnv::infer(&premises)?);
                    let rule = DeductiveRule::new(won.clone(), premises.clone())?;
                    // What the value it moved from denied stands now, and what
                    // the one it moved to denies stood.
                    for body in [Body::of(&rule), Body::new(&premises, &types, "this")] {
                        let found =
                            affected_by_body(body, &asserted, &retracted, &after, || Some(&before));
                        assert_eq!(
                            found.await?,
                            Some(moved.clone()),
                            "beside {others} others, {premise_read:?}"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// What a change moves of the derived rows a body reads is bounded
    /// where the rules that derive them allow it, so a kept recursion is
    /// built anew for no other change: one no such rule reads moves
    /// nothing, one to a concept of the changed entity alone moves that
    /// entity on its side, and one withdrawn under a rule that reads other
    /// entities, whose join is gone, is not bounded.
    #[dialog_common::test]
    async fn it_bounds_what_a_change_moves_of_the_derived_rows_read() -> anyhow::Result<()> {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let (alice, bob) = (Entity::new()?, Entity::new()?);
        branch
            .transaction()
            .assert(the!("report/name").of(bob.clone()).is("Bob".to_string()))
            .assert(the!("report/manager").of(bob.clone()).is(alice.clone()))
            .assert(the!("report/mentor").of(bob.clone()).is(alice.clone()))
            .assert(
                the!("credential/badge")
                    .of(alice.clone())
                    .is("A".to_string()),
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
        let env = TestEnv::new(&branch, &operator, registry);

        let local = [premise(&badged, &[("this", "who"), ("badge", "badge")])];
        let absent = [unless(&badged, &[("this", "who")])];
        let joined = [premise(&mentored, &[("this", "who"), ("name", "name")])];
        let bodies: [&[Premise]; 3] = [&local, &absent, &joined];
        let badge = [fact("credential/badge", &alice, "A")?];
        let other = [fact("report/colour", &alice, "red")?];

        for (asserted, retracted) in [(&other[..], &[][..]), (&[][..], &other[..])] {
            let moved = moved_reads(&bodies, asserted, retracted, &env).await?;
            let moved = moved.expect("a change nothing reads is bounded");
            assert!(moved.iter().all(Vec::is_empty), "{moved:?}");
        }

        let sides = |moved: &[MovedRead]| -> Vec<(BTreeSet<Entity>, BTreeSet<Entity>)> {
            moved
                .iter()
                .map(|read| (read.lost.clone(), read.gained.clone()))
                .collect()
        };
        let (none, one) = (BTreeSet::new(), |of: &Entity| BTreeSet::from([of.clone()]));
        let gained = moved_reads(&bodies, &badge, &[], &env)
            .await?
            .expect("an added badge is bounded");
        assert_eq!(sides(&gained[0]), [(none.clone(), one(&alice))]);
        assert_eq!(sides(&gained[1]), [(one(&alice), none.clone())]);
        // It holds one name, of its rule's and any stored: the one it gains
        // may be in the place of another.
        assert_eq!(sides(&gained[2]), [(one(&bob), one(&bob))]);

        let lost = moved_reads(&bodies[..2], &[], &badge, &env)
            .await?
            .expect("a badge is its holder's alone");
        assert_eq!(sides(&lost[0]), [(one(&alice), none.clone())]);
        assert_eq!(sides(&lost[1]), [(none, one(&alice))]);
        assert!(moved_reads(&bodies, &[], &badge, &env).await?.is_none());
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
                &applied(&supervised),
                &[],
                slice::from_ref(&level),
                &after_env,
                || Some(&before_env)
            )
            .await?,
            Some(BTreeSet::from([bob.clone()])),
            "the level going makes the manager a junior: the report gains a row"
        );
        // The mirror: the level arriving, read with the states swapped.
        assert_eq!(
            affected_entities(&applied(&supervised), &[level], &[], &before_env, || Some(
                &after_env
            ))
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
                &applied(&supervised),
                &[],
                slice::from_ref(&level),
                &after_env,
                || Some(&before_env)
            )
            .await?,
            Some(BTreeSet::from([bob.clone()])),
            "the level going is read as absent on the side after"
        );
        assert_eq!(
            affected_entities(&applied(&supervised), &[level], &[], &before_env, || Some(
                &after_env
            ))
            .await?,
            Some(BTreeSet::from([bob])),
            "the level arriving is read as absent on the side before"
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
            affected_entities(&applied(&labelled), &[recoloured], &[], &env, || Some(&env)).await?,
            Some(BTreeSet::new()),
            "a colour change reaches no label"
        );

        let retagged = Fact {
            the: "doc/tag".parse()?,
            of: tag.clone(),
            is: Value::String("y".to_string()),
        };
        assert_eq!(
            affected_entities(&applied(&labelled), &[retagged], &[], &env, || Some(&env)).await?,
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
            affected_entities(&applied(&titled), &[retitled], &[], &env, || Some(&env)).await?;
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
            affected_entities(&applied(&titled), &[entry], &[], &env, || Some(&env)).await?,
            Some(BTreeSet::from([list])),
            "an entry of the domain reaches the list holding it"
        );
        Ok(())
    }
}
