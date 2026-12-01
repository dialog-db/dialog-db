//! A query of premises: what a rule's body is, asked with no rule.

use std::collections::BTreeMap;
use std::sync::Arc;

use dialog_corpus::Entity;

use crate::Value;
use crate::concept::Conclusion;
use crate::corpus::Type as ValueType;
use crate::environment::Environment;
use crate::error::{EvaluationError, TypeError};
use crate::planner::{Conjunction, Planner};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::selection::{self, Match};
use crate::term::Term;
use crate::types::Any;
use serde::ser::SerializeStruct as _;
use serde::{Serialize, Serializer};

use super::Application;

/// The entity every row of a [`PremiseQuery`] with no entity of its own
/// stands for, as a fold's row with no entity among its groups does.
/// What keeps a subscription's rows indexes them by an entity; a premise
/// query is never restricted to one, so they all share this one.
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
/// It needs no entity: `notation/read` of a constant text, alone, is a
/// premise query, and so is `notation/analyze` of a constant document.
/// It is where a formula or resolver the engine declares and a crate of
/// dialog's own supplies ([`crate::supplied`]) is asked, since no rule
/// may hold one. It is planned when it is built, so a premise it cannot
/// plan, or a selected variable no premise binds, is refused then. A
/// subscription over it evaluates it again whenever what its premises
/// read changes: it is never restricted to one entity.
#[derive(Clone, Debug)]
pub struct PremiseQuery {
    premises: Arc<[Premise]>,
    plan: Arc<Conjunction>,
    this: Option<String>,
    select: Vec<String>,
}

impl PremiseQuery {
    /// The query of `premises` whose rows are the values of `select`.
    pub fn new(
        premises: Vec<Premise>,
        select: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, TypeError> {
        let select: Vec<String> = select.into_iter().map(Into::into).collect();
        let written: Arc<[Premise]> = premises.clone().into();
        let plan = Planner::from(premises).plan(&Environment::new())?;
        let query = Self {
            premises: written,
            plan: Arc::new(plan),
            this: None,
            select,
        };
        if let Some(variable) = query.select.iter().find(|variable| !query.binds(variable)) {
            return Err(TypeError::UnselectedVariable {
                variable: variable.clone(),
            });
        }
        Ok(query)
    }

    /// This query, its rows carrying also the entity `variable` binds:
    /// a row whose `variable` is bound to another value than an entity
    /// fails the query as it is answered.
    pub fn this(mut self, variable: impl Into<String>) -> Result<Self, TypeError> {
        let variable = variable.into();
        if !self.binds(&variable) {
            return Err(TypeError::UnselectedVariable { variable });
        }
        self.this = Some(variable);
        Ok(self)
    }

    fn binds(&self, variable: &str) -> bool {
        self.plan.binds.contains(variable)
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
        (*self.plan).clone().evaluate(selection, env)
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
