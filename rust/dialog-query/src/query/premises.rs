//! A query of premises: what a rule's body is, asked with no rule.

use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};

use dialog_corpus::Entity;

use crate::Value;
use crate::concept::Conclusion;
use crate::corpus::Type as ValueType;
use crate::environment::Environment;
use crate::error::{EvaluationError, TypeError};
use crate::negation::Negation;
use crate::pattern;
use crate::planner::{Conjunction, Planner};
use crate::premise::Premise;
use crate::proposition::{Proposition, shaped};
use crate::rule::types::TypeEnv;
use crate::rule::{refuse_blank_inputs, refuse_outgrown};
use crate::selection::{self, Match};
use crate::term::Term;
use crate::try_stream;
use crate::types::Any;
use crate::unmade::Maker;
use serde::ser::SerializeStruct as _;
use serde::{Serialize, Serializer};

use super::{Application, Body, Restriction};

/// The entity every row of a [`PremiseQuery`] with no entity of its own
/// stands for, as a fold's row with no entity among its groups does.
/// What keeps a subscription's rows indexes them by an entity; a premise
/// query that names none is never restricted to one, so they all share
/// this one.
///
/// It cannot be taken for an entity a user's facts hold: it is never
/// written, read or joined, only the key of the rows of one query in the
/// index of that query's own subscription, and the rows of one query
/// are either all keyed by the entity `this` binds or all by this one.
/// A row is told from another by its values and its `this` too.
const UNKEYED: &str = "premises:";

/// A query of premises, planned as a rule's body is and asked with no
/// rule: each row is the values of the variables it selects, and the
/// entity a variable binds when it is asked for one ([`this`](Self::this)).
///
/// It needs no entity: `syntax/read` of a constant text, alone, is a
/// premise query, and so is `syntax/analyze` of a constant document.
/// It is where a formula or resolver the engine declares and a crate of
/// dialog's own supplies ([`crate::supplied`]) is asked, since no rule
/// may hold one. It is planned when it is built, so a premise it cannot
/// plan, or a selected variable no premise binds, is refused then.
///
/// A subscription over one that names its entity is maintained as the
/// rule its body is: a change re-derives the entities it reaches, found
/// over the premises as they are found over a rule's
/// ([`Application::body`]), by the query restricted to those entities.
/// One that names no entity, or holds a resolver premise (a resolver
/// reads through the environment, where a change cannot be bound into
/// it), is evaluated again whole whenever what its premises read changes.
#[derive(Clone, Debug)]
pub struct PremiseQuery {
    plan: Arc<Conjunction>,
    premises: Arc<Vec<Premise>>,
    /// The premises as the planner lowers them: a read by key, or one
    /// holding a pattern, as the attribute reads it is run by. A changed
    /// fact is bound into these.
    lowered: Arc<Vec<Premise>>,
    types: Arc<TypeEnv>,
    this: Option<String>,
    select: Vec<String>,
    /// What a [restriction](Application::restrict) pins: `this` bound to
    /// one entity, or to each of several, with the plan made for it bound.
    pinned: Option<Pinned>,
    /// The premises planned with `this` bound: planned by the first
    /// restriction and shared by every other, since each binds the same
    /// variable. `None` inside when they cannot be planned so.
    scoped: Arc<OnceLock<Option<Arc<Conjunction>>>>,
}

/// A [`PremiseQuery`] restricted to some entities: its `this` variable, the
/// entities it is bound to, one after the other, and the premises planned with
/// it bound. The plan is held with the pin, so a pinned query always runs the
/// plan made for it.
#[derive(Clone, Debug)]
struct Pinned {
    this: Term<Any>,
    entities: Arc<[Entity]>,
    plan: Arc<Conjunction>,
}

impl PremiseQuery {
    /// The query of `premises` whose rows are the values of `select`.
    pub fn new(
        premises: Vec<Premise>,
        select: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, TypeError> {
        let select: Vec<String> = select.into_iter().map(Into::into).collect();
        if let Some(premise) = shaped::negated(&premises) {
            return Err(TypeError::NegatedPattern { premise });
        }
        // Inferred over the premises as the planner lowers them, which is
        // what planning without types infers over, so the plan is the one
        // it would make.
        let lowered = pattern::lower(premises.clone());
        let types =
            Arc::new(
                TypeEnv::infer(&lowered).map_err(|error| TypeError::TypeInference {
                    reason: error.to_string(),
                })?,
            );
        refuse_blank_inputs(&lowered)?;
        refuse_outgrown(&lowered)?;
        let plan = Planner::with_types(premises.clone(), types.clone())
            .plan(&Environment::new())?
            .made_by(|| Maker::new([], lowered.clone(), types.clone()));
        let query = Self {
            plan: Arc::new(plan),
            premises: Arc::new(premises),
            lowered: Arc::new(lowered),
            types,
            this: None,
            select,
            pinned: None,
            scoped: Arc::new(OnceLock::new()),
        };
        if let Some(variable) = query.select.iter().find(|variable| !query.binds(variable)) {
            return Err(TypeError::UnselectedVariable {
                variable: variable.clone(),
            });
        }
        Ok(query)
    }

    /// Whose the premises are: the query's own.
    fn maker(&self) -> Maker {
        Maker::new([], (*self.lowered).clone(), self.types.clone())
    }

    /// This query, its rows carrying also the entity `variable` binds:
    /// a row whose `variable` is bound to another value than an entity
    /// fails the query as it is answered.
    pub fn this(mut self, variable: impl Into<String>) -> Result<Self, TypeError> {
        let variable = variable.into();
        if !self.binds(&variable) {
            return Err(TypeError::UnselectedVariable { variable });
        }
        let plan = (*self.plan).clone();
        self.plan = Arc::new(plan.made_by(|| self.maker().about(&variable)));
        self.this = Some(variable);
        self.pinned = None;
        self.scoped = Arc::new(OnceLock::new());
        Ok(self)
    }

    fn binds(&self, variable: &str) -> bool {
        self.plan.binds.contains(variable)
    }

    /// This query with `this` pinned to each of `entities`, whatever it is
    /// pinned to. `None` for one that names no entity, holds a resolver
    /// premise, or cannot be planned with its entity bound.
    fn pinned_to(&self, entities: Arc<[Entity]>) -> Option<Self> {
        let this = self.this.as_deref()?;
        if self.resolves() {
            return None;
        }
        let scoped = self.scoped.get_or_init(|| {
            let mut scope = Environment::new();
            scope.add(this);
            Planner::with_types((*self.premises).clone(), self.types.clone())
                .plan(&scope)
                .ok()
                .map(|plan| Arc::new(plan.made_by(|| self.maker().about(this))))
        });
        let mut restricted = self.clone();
        restricted.pinned = Some(Pinned {
            this: Term::<Any>::var(this),
            entities,
            plan: scoped.clone()?,
        });
        Some(restricted)
    }

    /// Whether a premise, asserted or negated, is a resolver's: what it
    /// reads it reads through the environment, so a changed fact cannot
    /// be bound into it to find the rows it moves.
    fn resolves(&self) -> bool {
        self.premises.iter().any(|premise| {
            matches!(
                premise,
                Premise::Assert(Proposition::Resolver(_))
                    | Premise::Unless(Negation(Proposition::Resolver(_)))
            )
        })
    }
}

/// Written as its premises, each an `assert` or an `unless` of the
/// proposition a rule's body writes there, with the variables it
/// selects and its `this`: what a [`QueryHash`](crate::QueryHash) of it
/// hashes. Two spellings of one query (other variable names, or the
/// premises in another order) are written, and hashed, apart.
impl Serialize for PremiseQuery {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        #[serde(rename_all = "lowercase")]
        enum Written<'a> {
            Assert(&'a Proposition),
            Unless(&'a Proposition),
        }
        let when: Vec<Written<'_>> = self
            .premises
            .iter()
            .map(|premise| match premise {
                Premise::Assert(proposition) => Written::Assert(proposition),
                Premise::Unless(negation) => Written::Unless(&negation.0),
            })
            .collect();
        let mut query = serializer.serialize_struct("PremiseQuery", 3)?;
        query.serialize_field("when", &when)?;
        query.serialize_field("select", &self.select)?;
        query.serialize_field("this", &self.this)?;
        query.end()
    }
}

/// A row of a [`PremiseQuery`]: the selected values, and the entity when
/// the query asked for one.
#[derive(Clone, Debug, PartialEq)]
pub struct PremiseRow {
    this: Option<Entity>,
    values: BTreeMap<String, Value>,
    /// What the row is kept under: `this`, or [`UNKEYED`].
    key: Entity,
}

impl PremiseRow {
    /// The entity the query's [`this`](PremiseQuery::this) variable
    /// bound, when it named one.
    pub fn entity(&self) -> Option<&Entity> {
        self.this.as_ref()
    }

    /// Each selected variable's value, where the row binds one: a
    /// variable the row binds to no value, an optional field the entity
    /// has no claim of, is absent here.
    pub fn values(&self) -> &BTreeMap<String, Value> {
        &self.values
    }

    /// The value of the selected `variable`, where the row binds one.
    pub fn get(&self, variable: &str) -> Option<&Value> {
        self.values.get(variable)
    }
}

impl Conclusion for PremiseRow {
    fn this(&self) -> &Entity {
        &self.key
    }
}

impl Application for PremiseQuery {
    type Conclusion = PremiseRow;

    fn evaluate<'a, Env, M: selection::Selection + 'a>(
        self,
        selection: M,
        env: &'a Env,
    ) -> impl selection::Selection + 'a
    where
        Env: crate::Scope<'a>,
    {
        // A restriction seeds every row with `this` bound to each of its
        // entities and runs the plan made for it bound; the rows are then
        // the unrestricted query's rows about those entities.
        let (plan, pinned) = match self.pinned {
            Some(pinned) => (pinned.plan, Some((pinned.this, pinned.entities))),
            None => (self.plan, None),
        };
        let seeded = try_stream! {
            for await row in selection {
                let row = row?;
                let Some((this, entities)) = &pinned else {
                    yield row;
                    continue;
                };
                for entity in entities.iter() {
                    let mut row = row.clone();
                    row.bind(this, Value::Entity(entity.clone()))?;
                    yield row;
                }
            }
        };
        (*plan).clone().evaluate(seeded, env)
    }

    /// The query with `this` pinned to `entity`. A query that names no
    /// entity, or holds a resolver premise, is not restricted.
    fn restrict(&self, entity: &Entity) -> Restriction<Self> {
        if let Some(pinned) = &self.pinned
            && !pinned.entities.contains(entity)
        {
            return Restriction::Unaffected;
        }
        match self.pinned_to(Arc::from([entity.clone()])) {
            Some(restricted) => Restriction::Scoped(restricted),
            None => Restriction::Unsupported,
        }
    }

    /// The query with `this` pinned to each of `entities`, unless it is
    /// pinned already, names no entity, or holds a resolver premise.
    fn restrict_to_each(&self, entities: &[Entity]) -> Option<Self> {
        match self.pinned {
            Some(_) => None,
            None => self.pinned_to(entities.into()),
        }
    }

    /// The premises as a rule's body whose head is `this`, for a query
    /// that names its entity, is not itself a restriction, and holds no
    /// resolver premise.
    fn body(&self) -> Option<Body<'_>> {
        let this = self.this.as_deref()?;
        if self.pinned.is_some() || self.resolves() {
            return None;
        }
        Some(Body::new(&self.lowered, &self.types, this))
    }

    fn realize(&self, input: Match) -> Result<PremiseRow, EvaluationError> {
        let this = match self
            .this
            .as_deref()
            .map(|this| (this, input.value_of(this)))
        {
            None => None,
            Some((_, Some(Value::Entity(entity)))) => Some(entity.clone()),
            Some((_, Some(other))) => {
                return Err(EvaluationError::TypeMismatch {
                    expected: ValueType::Entity,
                    actual: other.data_type(),
                });
            }
            Some((this, None)) => {
                return Err(EvaluationError::UnboundVariable {
                    variable_name: this.to_string(),
                });
            }
        };
        let values = self
            .select
            .iter()
            .filter_map(|variable| Some((variable.clone(), input.value_of(variable)?.clone())))
            .collect();
        let key = match &this {
            Some(this) => this.clone(),
            None => UNKEYED
                .parse()
                .map_err(|_| EvaluationError::Store("the unkeyed premise entity".into()))?,
        };
        Ok(PremiseRow { this, values, key })
    }

    fn binds(&self) -> Option<Vec<&str>> {
        let mut names: Vec<&str> = self.select.iter().map(String::as_str).collect();
        if let Some(this) = self.this.as_deref()
            && !names.contains(&this)
        {
            names.push(this);
        }
        Some(names)
    }

    /// Each selected variable bound to its value, absent where the row
    /// has none, and the `this` variable to the row's entity: what
    /// [`realize`](Application::realize) read, so a standing fold can
    /// fold over this query's rows.
    fn bindings(&self, row: &PremiseRow) -> Option<Match> {
        let mut bindings = Match::new();
        for variable in &self.select {
            let term = Term::<Any>::var(variable.as_str());
            match row.values.get(variable) {
                Some(value) => bindings.bind(&term, value.clone()).ok()?,
                None => bindings.bind_absent(&term).ok()?,
            }
        }
        if let (Some(variable), Some(entity)) = (&self.this, &row.this)
            && !self.select.contains(variable)
        {
            bindings
                .bind(
                    &Term::<Any>::var(variable.as_str()),
                    Value::Entity(entity.clone()),
                )
                .ok()?;
        }
        Some(bindings)
    }
}

#[cfg(test)]
mod restriction_tests;
