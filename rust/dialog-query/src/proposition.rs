pub(crate) mod attribute;
pub mod shaped;
pub(crate) mod slots;

use std::fmt;

use crate::attribute::query::AttributeQuery;
pub use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
pub use crate::error::AnalyzerError;
pub use crate::error::QueryResult;
pub use crate::formula::query::FormulaQuery;
use crate::optional::OptionalAttributeQuery;
pub use crate::premise::{Negation, Premise};
pub use crate::resolver::ResolverQuery;
use crate::rule::body;
use crate::term::buffer;
pub use crate::{Environment, Parameters, Schema};
use serde::de;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
pub use std::fmt::Display;

/// A knowledge-base query embedded inside a [`Premise::When`](crate::Premise::When).
///
/// Each variant binds a different kind of application:
/// - `Attribute`: EAV triple lookup against the fact store, with
///   cardinality-aware winner selection.
/// - `Concept`: entity-level query using a concept predicate and its
///   associated deductive rules.
/// - `Formula`: pure computation that derives new bindings from existing
///   ones without touching the fact store.
/// - `Constraint`: pure variable constraint (equality, comparison) that
///   filters or infers bindings without querying stored data.
#[derive(Debug, Clone, PartialEq)]
// The `Formula` variant inherits `FormulaQuery`'s width (see its allow
// note); propositions are transient planning values, not bulk storage.
#[allow(clippy::large_enum_variant)]
pub enum Proposition {
    /// Concept realization - matching entities against concept patterns
    Concept(ConceptQuery),
    /// Application of a formula for computation
    Formula(FormulaQuery),
    /// Attribute query: cardinality-aware EAV lookup.
    /// Boxed to reduce enum size.
    Attribute(Box<AttributeQuery>),
    /// Left-join over a scalar attribute lookup: the semantic-layer
    /// realization of an optional (`maybe`) concept field. Boxed to
    /// reduce enum size.
    OptionalAttribute(Box<OptionalAttributeQuery>),
    /// Constraint between variables (equality, comparison, etc.)
    Constraint(Constraint),
    /// Resolver application: a moded premise resolved by performing
    /// an idempotent effect through the evaluation environment (e.g.
    /// the `tree/*` inspection family). Boxed: a resolver carries a
    /// term per slot, and `tree/entry` has many, which unboxed would set
    /// the size of every premise of every rule.
    Resolver(Box<ResolverQuery>),
    /// A premise spelled as one where the engine runs it as several: an
    /// attribute read or a formula whose cell holds a pattern, or a read
    /// of a keyed collection by key (see [`shaped`]). A rule holds it as
    /// written, and runs what it lowers to. Boxed: it is rare.
    Shaped(Box<shaped::Shaped>),
}

impl Proposition {
    /// This proposition with its constants conformed to the types its
    /// fields declare (see [`ConceptQuery::conformed`]). Only a concept
    /// application has a stored or written form, so only one can carry a
    /// constant read bare.
    pub fn conformed(self) -> Self {
        match self {
            Proposition::Concept(query) => Proposition::Concept(query.conformed()),
            other => other,
        }
    }

    /// Estimate the cost of this application given the current environment.
    /// Each application type knows how to calculate its cost based on what's bound.
    /// Returns None if the application cannot be executed without more constraints.
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        match self {
            Proposition::Attribute(query) => query.estimate(env),
            Proposition::OptionalAttribute(query) => query.estimate(env),
            Proposition::Concept(application) => application.estimate(env),
            Proposition::Formula(application) => application.estimate(env),
            Proposition::Constraint(constraint) => constraint.estimate(env),
            Proposition::Resolver(application) => application.estimate(env),
            // Lowered before anything is planned (`pattern::lower`).
            Proposition::Shaped(_) => None,
        }
    }

    /// Returns the parameter bindings for this application
    pub fn parameters(&self) -> Parameters {
        match self {
            Proposition::Attribute(query) => query.parameters(),
            Proposition::OptionalAttribute(query) => query.parameters(),
            Proposition::Concept(application) => application.parameters(),
            Proposition::Formula(application) => application.parameters(),
            Proposition::Constraint(constraint) => constraint.parameters(),
            Proposition::Resolver(application) => application.parameters(),
            Proposition::Shaped(shaped) => shaped.parameters(),
        }
    }

    /// Returns the schema describing this application's parameters
    pub fn schema(&self) -> Schema {
        match self {
            Proposition::Attribute(query) => query.schema(),
            Proposition::OptionalAttribute(query) => query.schema(),
            Proposition::Concept(application) => application.schema(),
            Proposition::Formula(application) => application.schema(),
            Proposition::Constraint(constraint) => constraint.schema(),
            Proposition::Resolver(application) => application.schema(),
            // Lowered before anything is planned (`pattern::lower`): what
            // it requires is what the premises it lowers to require.
            Proposition::Shaped(_) => Schema::new(),
        }
    }

    /// Creates a negated premise from this application.
    pub fn not(&self) -> Premise {
        Premise::Unless(Negation::not(self.clone()))
    }
}

impl From<ConceptQuery> for Proposition {
    fn from(selector: ConceptQuery) -> Self {
        Proposition::Concept(selector)
    }
}

impl From<FormulaQuery> for Proposition {
    fn from(application: FormulaQuery) -> Self {
        Proposition::Formula(application)
    }
}

impl From<ResolverQuery> for Proposition {
    fn from(application: ResolverQuery) -> Self {
        Proposition::Resolver(Box::new(application))
    }
}

impl Display for Proposition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Proposition::Attribute(query) => Display::fmt(query, f),
            Proposition::OptionalAttribute(query) => Display::fmt(query, f),
            Proposition::Concept(application) => Display::fmt(application, f),
            Proposition::Formula(application) => Display::fmt(application, f),
            Proposition::Constraint(constraint) => Display::fmt(constraint, f),
            Proposition::Resolver(application) => Display::fmt(application, f),
            Proposition::Shaped(shaped) => Display::fmt(shaped, f),
        }
    }
}

impl From<Constraint> for Proposition {
    fn from(constraint: Constraint) -> Self {
        Proposition::Constraint(constraint)
    }
}

impl Serialize for Proposition {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Proposition::Concept(cq) => cq.serialize(serializer),
            Proposition::Formula(fq) => fq.serialize(serializer),
            Proposition::Constraint(c) => c.serialize(serializer),
            Proposition::Resolver(pq) => pq.serialize(serializer),
            Proposition::Attribute(query) => {
                attribute::Spelling::of(query, false).serialize(serializer)
            }
            Proposition::OptionalAttribute(query) => {
                attribute::Spelling::of(query.query(), true).serialize(serializer)
            }
            Proposition::Shaped(shaped) => shaped.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for Proposition {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Deserialize into a raw JSON value first so we can peek at the
        // "assert" field, through a buffer that reads a stored body's
        // composite constants.
        let raw: serde_json::Value = buffer(deserializer)?;

        let assert_val = raw
            .get("assert")
            .ok_or_else(|| de::Error::missing_field("assert"))?;

        match assert_val {
            // An object naming a relation → an attribute read.
            // A pattern under `is`, or a `key`: a shaped read.
            serde_json::Value::Object(head)
                if head.contains_key("the") && shaped::is_shaped_read(&raw) =>
            {
                shaped::read_from(raw).map_err(de::Error::custom)
            }
            serde_json::Value::Object(head) if head.contains_key("the") => {
                let spelling: attribute::Spelling =
                    body::from_value(raw).map_err(de::Error::custom)?;
                Ok(match spelling.read() {
                    attribute::Read::Scan(query) => Proposition::Attribute(Box::new(query)),
                    attribute::Read::Optional(query) => {
                        Proposition::OptionalAttribute(Box::new(query))
                    }
                })
            }
            // Object → concept query
            serde_json::Value::Object(_) => {
                let cq: ConceptQuery = body::from_value(raw).map_err(de::Error::custom)?;
                Ok(Proposition::Concept(cq))
            }
            // String → Constraint, resolver, or formula. Constraint
            // and resolver names are fixed sets, tried in that order;
            // FormulaQuery is the catchall fallback for any other
            // formula name.
            // A constraint's name that does not read as that constraint
            // is refused with why, not read as the formula it is not.
            serde_json::Value::String(name) => {
                let constraint = body::from_value::<Constraint>(raw.clone());
                if let Ok(constraint) = constraint {
                    Ok(Proposition::Constraint(constraint))
                } else if let Err(error) = constraint
                    && Constraint::NAMES.contains(&name.as_str())
                {
                    Err(de::Error::custom(format!("`{name}`: {error}")))
                } else if let Ok(pq) = body::from_value::<ResolverQuery>(raw.clone()) {
                    Ok(Proposition::Resolver(Box::new(pq)))
                } else if shaped::holds_cells(&raw) {
                    shaped::formula_from(raw).map_err(de::Error::custom)
                } else {
                    let fq: FormulaQuery = body::from_value(raw).map_err(de::Error::custom)?;
                    Ok(Proposition::Formula(fq))
                }
            }
            _ => Err(de::Error::custom(
                "\"assert\" must be a concept object or a formula/constraint name string",
            )),
        }
    }
}

// Serde tests for Proposition are in formula::query::tests
