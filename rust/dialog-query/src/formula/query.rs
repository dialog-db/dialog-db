use std::fmt;

use crate::concept::query::growth::{largest, outgrown, weight};
use crate::corpus::Type as ValueType;
use crate::error::EvaluationError;
use crate::formula::bindings::Bindings;
use crate::formula::cache::FormulaCache;
use crate::formula::cell::Cells;
use crate::formula::conversions::{self, ParseFloat, ParseSignedInteger, ParseUnsignedInteger};
use crate::formula::logic::{And, Not, Or};
use crate::formula::math::{Difference, Floor, Modulo, Product, Quotient, Round, Sum, Truncate};
use crate::formula::number::Numeric;
use crate::formula::registered::{self, ApplicationFormula, ApplicationFormulaQuery};
use crate::formula::string::{Concatenate, Length, Like, Lowercase, Uppercase};
use crate::rule::body;
use crate::selection::{Match, Selection};
use crate::supplied::{
    self, EXPAND, EXPAND_CELLS, READ, READ_CELLS, SyntaxExpandQuery, SyntaxReadQuery,
};
use crate::term::{Term, buffer};
use crate::types::Any;
use crate::unmade::ValueLimit;
use crate::{Binding, Environment, Formula, Parameters, Requirement, Schema, Value, try_stream};
use dialog_common::{ConditionalSend, Holds};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::collections::HashMap;
use std::fmt::Display;
use std::sync::Arc;

/// Cost per parameter for formula evaluation
pub const PARAM_COST: usize = 10;

/// Defines the [`FormulaQuery`] enum from a list of
/// `"formal/name" => Variant(FormulaType, QueryType)` entries.
///
/// Generates:
/// - The enum with `#[serde(tag = "assert", content = "where")]` and per-variant renames
/// - Per-variant dispatch: `name()`, `cells()`, `resolve()`, `cost()`, `parameters()`
/// - `From<QueryType> for FormulaQuery` for each variant
///
/// The variant payload names the query struct *directly* rather than
/// through the `Query<T>` projection: the projection requires
/// `Predicate`, which (for generic formulas) is conditional on the
/// very `From` impls this macro generates — naming the struct breaks
/// that cycle.
macro_rules! define_formulas {
    ( $( $name:literal => $variant:ident($ty:ty, $q:ty) ),* $(,)? ) => {
        /// A formula premise bound to specific term arguments.
        ///
        /// Each variant wraps the typed `Query<T>` struct (e.g. `SumQuery`) generated
        /// by the `Formula` derive macro. Serializes as `{"assert": "<name>", "where": <params>}`.
        // Variant sizes track each formula's term count (the widest,
        // `dialog/revision`, carries six terms). Instances are transient
        // planning values, never bulk-stored, so boxing per variant
        // would cost more indirection than the size skew costs memory.
        #[allow(clippy::large_enum_variant)]
        // Read and written through the impls below, which ask an
        // application's formulas too.
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(tag = "assert", content = "where", remote = "Self")]
        pub enum FormulaQuery {
            $(
                #[doc = concat!("Formula `", $name, "`")]
                #[serde(rename = $name)]
                $variant($q),
            )*
            /// Formula `syntax/read`: declared here, its implementation
            /// supplied by the notation through the environment
            /// ([`crate::supplied`]). No rule may hold it.
            #[serde(rename = "syntax/read")]
            SyntaxRead(SyntaxReadQuery),
            /// Formula `syntax/expand`: declared here, its implementation
            /// supplied by the notation through the environment
            /// ([`crate::supplied`]). No rule may hold it.
            #[serde(rename = "syntax/expand")]
            SyntaxExpand(SyntaxExpandQuery),
            /// A formula an application registered
            /// ([`crate::formula::registered`]). A rule may hold it, and is
            /// not stored.
            #[serde(skip)]
            Application(ApplicationFormulaQuery),
        }

        impl FormulaQuery {
            /// The formal name of every formula a rule can hold.
            pub const NAMES: &'static [&'static str] = &[ $( $name ),* ];

            /// Returns the formal notation name (e.g. `"math/sum"`).
            pub fn name(&self) -> &'static str {
                match self { $( Self::$variant(_) => $name, )* Self::SyntaxRead(_) => READ, Self::SyntaxExpand(_) => EXPAND, Self::Application(query) => query.name() }
            }

            /// Every formula a rule can hold, by its formal name, with
            /// its schema: the list this type is generated from.
            /// `notation/read`, which no rule may hold, is not in it.
            pub fn registered() -> Vec<(&'static str, Schema)> {
                vec![ $( ($name, <$ty>::cells().into()), )* ]
            }

            /// The schema of the formula `name`, the engine's own or one an
            /// application registered: `None` where a rule can hold none
            /// of the name.
            pub fn schema_of(name: &str) -> Option<Schema> {
                match name {
                    $( $name => Some(<$ty>::cells().into()), )*
                    _ => registered::find(name).map(|formula| (formula.cells)().into()),
                }
            }

            /// The formula `name` of `terms`: `None` where a rule can hold
            /// none of the name.
            pub(crate) fn named(
                name: &str,
                terms: Parameters,
            ) -> Option<Result<Self, crate::error::TypeError>> {
                match name {
                    $( $name => Some(<$ty>::apply(terms).map(Self::$variant)), )*
                    _ => registered::find(name)
                        .map(|formula| formula.applied(terms).map(Self::Application)),
                }
            }

            /// Returns the static cell definitions for this formula.
            pub(crate) fn cells(&self) -> &'static Cells {
                match self { $( Self::$variant(_) => <$ty>::cells(), )* Self::SyntaxRead(_) => &READ_CELLS, Self::SyntaxExpand(_) => &EXPAND_CELLS, Self::Application(query) => query.cells() }
            }

            /// Runs the formula's resolve logic against the given bindings.
            fn resolve(&self, bindings: &mut Bindings) -> Result<Vec<Match>, EvaluationError> {
                match self {
                    $( Self::$variant(_) => <$ty>::resolve(bindings), )*
                    Self::Application(query) => query.resolve(bindings),
                    // Asked of its implementation, which only the
                    // environment holds: `evaluate` finds it there.
                    Self::SyntaxRead(_) | Self::SyntaxExpand(_) => Err(EvaluationError::Unsupplied {
                        formula: self.name().into(),
                    }),
                }
            }

            /// Runs the formula's resolve logic against the given bindings,
            /// through `cache` if the formula keeps its outputs.
            fn resolve_with(
                &self,
                bindings: &mut Bindings,
                cache: &FormulaCache,
            ) -> Result<Vec<Match>, EvaluationError> {
                match self {
                    $( Self::$variant(_) => <$ty>::resolve_with(bindings, cache), )*
                    Self::Application(query) => query.resolve_with(bindings, cache),
                    Self::SyntaxRead(_) | Self::SyntaxExpand(_) => Err(EvaluationError::Unsupplied {
                        formula: self.name().into(),
                    }),
                }
            }

            /// Returns the base cost of evaluating this formula.
            pub fn cost(&self) -> usize {
                match self { $( Self::$variant(_) => <$ty>::cost(), )* Self::SyntaxRead(_) => SyntaxReadQuery::cost(), Self::SyntaxExpand(_) => SyntaxExpandQuery::cost(), Self::Application(query) => query.cost() }
            }

            /// Returns the parameters for this formula application.
            pub fn parameters(&self) -> Parameters {
                match self { $( Self::$variant(q) => q.clone().into(), )* Self::SyntaxRead(q) => q.terms().clone(), Self::SyntaxExpand(q) => q.terms().clone(), Self::Application(q) => q.terms().clone() }
            }

            /// This formula applied to `terms` instead of its own: the
            /// same formula, re-bound, validated as a fresh application.
            pub fn with_parameters(&self, terms: Parameters) -> Result<Self, crate::error::TypeError> {
                match self {
                    $( Self::$variant(_) => Ok(Self::$variant(<$ty>::apply(terms)?)), )*
                    Self::SyntaxRead(_) => {
                        Ok(Self::SyntaxRead(SyntaxReadQuery::new(terms)?))
                    }
                    Self::SyntaxExpand(_) => {
                        Ok(Self::SyntaxExpand(SyntaxExpandQuery::new(terms)?))
                    }
                    Self::Application(query) => {
                        Ok(Self::Application(query.with_parameters(terms)?))
                    }
                }
            }
        }

        $(
            impl From<$q> for FormulaQuery {
                fn from(q: $q) -> Self { Self::$variant(q) }
            }
        )*
    };
}

define_formulas! {
    "decimal/sum" => DecimalSum(super::decimal::Sum, super::decimal::Sum),
    "decimal/difference" => DecimalDifference(super::decimal::Difference, super::decimal::Difference),
    "decimal/product" => DecimalProduct(super::decimal::Product, super::decimal::Product),
    "decimal/quotient" => DecimalQuotient(super::decimal::Quotient, super::decimal::Quotient),
    "math/sum"                => Sum(Sum, super::math::SumQuery),
    "math/difference"         => Difference(Difference, super::math::DifferenceQuery),
    "math/product"            => Product(Product, super::math::ProductQuery),
    "math/quotient"           => Quotient(Quotient, super::math::QuotientQuery),
    "math/modulo"             => Modulo(Modulo, super::math::ModuloQuery),
    "math/floor"              => Floor(Floor, super::math::FloorQuery),
    "math/round"              => Round(Round, super::math::RoundQuery),
    "math/truncate"           => Truncate(Truncate, super::math::TruncateQuery),
    "text/concatenate"        => Concatenate(Concatenate, super::string::ConcatenateQuery),
    "text/length"             => Length(Length, super::string::LengthQuery),
    "text/upper-case"         => Uppercase(Uppercase, super::string::UppercaseQuery),
    "text/lower-case"         => Lowercase(Lowercase, super::string::LowercaseQuery),
    "text/like"               => Like(Like, super::string::LikeQuery),

    "collection/member"       => CollectionMember(super::collection::Member, super::collection::MemberQuery),
    "collection/concatenate"  => CollectionConcatenate(super::collection::Concatenate, super::collection::ConcatenateQuery),
    "collection/firsts"       => CollectionFirsts(super::collection::Firsts, super::collection::FirstsQuery),
    "collection/whole"        => CollectionWhole(super::collection::Whole, super::collection::WholeQuery),

    "boolean/and"             => And(And, super::logic::AndQuery),
    "boolean/or"              => Or(Or, super::logic::OrQuery),
    "boolean/not"             => Not(Not, super::logic::NotQuery),

    "text/from"               => ToString(conversions::ToString, conversions::ToStringQuery),
    "unsigned-integer/parse"  => ParseUnsignedInteger(ParseUnsignedInteger, conversions::ParseUnsignedIntegerQuery),
    "signed-integer/parse"    => ParseSignedInteger(ParseSignedInteger, conversions::ParseSignedIntegerQuery),
    "float/parse"             => ParseFloat(ParseFloat, conversions::ParseFloatQuery),

    "entity/derive"           => DeriveEntity(super::entity::Derive, super::entity::DeriveQuery),
    "entity/from"             => EntityFrom(super::entity::FromRecord, super::entity::FromRecordQuery),
    "layer/memory"            => MemoryLayer(super::entity::MemoryLayer, super::entity::MemoryLayerQuery),

    "dialog/revision"         => Revision(super::revision::Revision, super::revision::RevisionQuery),
    "dialog/revision-parent"  => RevisionParent(super::revision::RevisionParent, super::revision::RevisionParentQuery),
    "dialog/revision-slot"    => RevisionSlot(super::revision::RevisionSlot, super::revision::RevisionSlotQuery),

    "dialog/key-part"         => KeyPart(super::key::KeyPart, super::key::KeyPartQuery),
    "dialog/separator-part"   => SeparatorPart(super::key::SeparatorPart, super::key::SeparatorPartQuery),
    "dialog/position"         => Position(super::position::Position, super::position::PositionQuery),
    "dialog/position-parts"   => PositionParts(super::position::PositionParts, super::position::PositionPartsQuery),
    "dialog/attribute-parts"  => AttributeParts(super::attribute::AttributeParts, super::attribute::AttributePartsQuery),
}

impl FormulaQuery {
    /// Returns the schema for this formula.
    pub fn schema(&self) -> Schema {
        self.cells().into()
    }

    /// The first of the cells this formula needs a value in, by name, that
    /// holds a blank.
    pub(crate) fn blank_input(&self) -> Option<&'static str> {
        let terms = self.parameters();
        self.cells()
            .iter()
            .filter(|(name, cell)| {
                cell.requirement().is_required()
                    && matches!(terms.get(name), Some(Term::Variable { name: None, .. }))
            })
            .map(|(name, _)| name)
            .min()
    }

    /// Estimate the cost of this formula given the current environment.
    pub fn estimate(&self, _env: &Environment) -> Option<usize> {
        Some(self.cost())
    }

    /// Adapt polymorphic literals to the row's scheme instantiation.
    ///
    /// For each scheme group, the row's *variable* members determine
    /// the instantiation (the data's type); *constant* numeric
    /// members — literals — are then converted into it
    /// ([`Numeric::adapt`]): exactly into a natural or an integer, to
    /// the nearest float into a float. One with no form in the row's type,
    /// `1.5` beside a natural, stays the number it is. Inference refuses
    /// that of a formula that must hold, and one under `unless` computes it
    /// by value. Data values are never touched —
    /// only literals adapt, which is the strict-data /
    /// polymorphic-literal split (see notes/formula-schemes.md).
    ///
    /// A literal held by its digits, a whole number past 64 bits, is first
    /// read as the number arithmetic computes with ([`Numeric::literal`]), so
    /// it adapts as a smaller one does.
    fn adapt_literals(&self, row: &Match) -> Parameters {
        let mut parameters = self.parameters();
        // Asked of every row, and hardly any formula holds one.
        let held = parameters
            .iter()
            .any(|(_, term)| matches!(term, Term::Constant(Value::Decimal(_))));
        if held {
            for (slot, _) in self.cells().iter().filter(|(_, cell)| cell.computes()) {
                if let Some(Term::Constant(value @ Value::Decimal(_))) = parameters.get(slot)
                    && let Some(number) = Numeric::literal(value)
                {
                    parameters.insert(slot.to_string(), Term::Constant(Value::from(number)));
                }
            }
        }
        let mut instantiation: HashMap<&str, (u8, ValueType)> = HashMap::new();

        // First pass: the row's instantiation per scheme group, from
        // variable members bound to numeric values: the widest type among
        // what the formula is computed of. A result the row already holds
        // may have been read as another type, and is compared by value, so
        // it says nothing of the type.
        for (slot, cell) in self.cells().iter() {
            // The signed image of a scheme, a difference's result, is the
            // instantiation read as a number that may be negative, not
            // what instantiates it: a natural `3 - 5` is the integer `-2`.
            if cell.is_signed() || !matches!(cell.requirement(), Requirement::Required(_)) {
                continue;
            }
            let Some(label) = cell.scheme_label() else {
                continue;
            };
            let Some(term) = parameters.get(slot) else {
                continue;
            };
            if term.name().is_some()
                && let Ok(Binding::Present(value)) = row.lookup(term)
                && Numeric::try_from(value.clone()).is_ok()
            {
                let wide = match value.data_type() {
                    ValueType::UnsignedInt => 0,
                    ValueType::SignedInt => 1,
                    _ => 2,
                };
                let found = (wide, value.data_type());
                instantiation
                    .entry(label)
                    .and_modify(|held| {
                        if held.0 < found.0 {
                            *held = found;
                        }
                    })
                    .or_insert(found);
            }
        }

        if instantiation.is_empty() {
            return parameters;
        }

        // Second pass: adapt constant members into their group's
        // instantiation.
        let mut adapted: Vec<(String, Term<Any>)> = Vec::new();
        for (slot, cell) in self.cells().iter() {
            let Some(label) = cell.scheme_label() else {
                continue;
            };
            let Some((_, target)) = instantiation.get(label) else {
                continue;
            };
            // A literal in the signed image of a natural scheme, `-2` of a
            // difference of naturals, is an integer.
            let signed = ValueType::SignedInt;
            let target = match (cell.is_signed(), target) {
                (true, ValueType::UnsignedInt) => &signed,
                (_, target) => target,
            };
            let Some(Term::Constant(value)) = parameters.get(slot) else {
                continue;
            };
            let Ok(literal) = Numeric::try_from(value.clone()) else {
                continue;
            };
            let Some(instantiated) = literal.adapt(*target) else {
                continue;
            };
            adapted.push((slot.to_string(), Term::Constant(Value::from(instantiated))));
        }
        for (slot, term) in adapted {
            parameters.insert(slot, term);
        }
        parameters
    }

    /// Computes matches using this formula
    pub fn compute(&self, input: Match) -> Result<Vec<Match>, EvaluationError> {
        let formula = Arc::new(self.clone());
        let parameters = self.adapt_literals(&input);
        let mut bindings = Bindings::new(formula, input, parameters);
        self.resolve(&mut bindings)
    }

    /// Expand this formula with the given match, swallowing the
    /// row-local non-matches:
    ///
    /// - a `Conflict` (an output slot is already bound to a different
    ///   value) filters the row: the formula's result disagrees with
    ///   what the row already holds;
    /// - an `Absent` input filters the row: a formula input is a
    ///   scalar slot, and a row claiming "known to have no value"
    ///   matches nothing through it. This is how the
    ///   filter-by-default semantics of optional values holds across
    ///   a concept boundary: the boundary delivers `Absent`, and the
    ///   premise demanding a present value excludes the row instead
    ///   of aborting the stream.
    ///
    /// Anything else (an unbound required input, a type mismatch) is
    /// a genuine evaluation failure and propagates.
    pub fn expand(&self, matched: Match) -> Result<Vec<Match>, EvaluationError> {
        self.expand_with(matched, &FormulaCache::with_capacity(1))
    }

    /// Whether this formula makes text of what it reads. An application's
    /// may, where a cell it gives holds one or anything.
    pub(crate) fn makes_text(&self) -> bool {
        match self {
            FormulaQuery::Concatenate(_)
            | FormulaQuery::Uppercase(_)
            | FormulaQuery::Lowercase(_) => true,
            FormulaQuery::Application(query) => query.cells().iter().any(|(_, cell)| {
                !cell.requirement().is_required()
                    && cell
                        .content_type()
                        .as_ref()
                        .is_none_or(|kind| kind.admits(&Value::String(String::new())))
            }),
            _ => false,
        }
    }

    /// [`expand`](Self::expand), through `cache`: a formula derived with
    /// `#[formula(cached)]` computes each set of inputs once for as long as
    /// the cache remembers it.
    pub fn expand_with(
        &self,
        matched: Match,
        cache: &FormulaCache,
    ) -> Result<Vec<Match>, EvaluationError> {
        self.expand_telling(matched, cache, |_, _| {})
    }

    /// [`expand_with`](Self::expand_with), telling `told` of a row left out
    /// because the text it would hold is past a limit.
    fn expand_telling(
        &self,
        matched: Match,
        cache: &FormulaCache,
        told: impl Fn(ValueLimit, &Match),
    ) -> Result<Vec<Match>, EvaluationError> {
        let formula = Arc::new(self.clone());
        let parameters = self.adapt_literals(&matched);
        // One that makes text makes no more than a few times what it reads.
        if self.makes_text() {
            let names = parameters.leaves().filter_map(|term| term.name());
            let reads = names.filter_map(|name| matched.value_of(name));
            if reads.map(weight).sum::<usize>() > largest(matched.is_bounded()) {
                if matched.is_bounded() {
                    return Err(outgrown());
                }
                // A text it is compared with is within the limit, and not it.
                let schema = self.schema();
                let compared = parameters.iter().any(|(cell, term)| {
                    let field = schema.get(cell);
                    field.is_some_and(|field| !field.requirement.is_required())
                        && matched.lookup(term).is_ok()
                });
                if !compared {
                    told(ValueLimit::Size, &matched);
                }
                return Ok(vec![]);
            }
        }
        let mut bindings = Bindings::new(formula, matched, parameters);
        match self.resolve_with(&mut bindings, cache) {
            Ok(output) => Ok(output),
            Err(EvaluationError::Conflict { .. })
            | Err(EvaluationError::Absent { .. })
            // A row value outside an input's type is a row-local
            // non-match (a scalar slot filters), same as at a scan.
            | Err(EvaluationError::TypeMismatch { .. }) => Ok(vec![]),
            Err(e) => Err(e),
        }
    }

    /// Evaluate this formula against the given selection stream, keeping
    /// the outputs of a formula that asks for it in the cache `env` holds
    /// (see [`FormulaCache`]).
    pub fn evaluate<M: Selection, Env: Holds + ?Sized>(
        self,
        selection: M,
        env: &Env,
    ) -> impl Selection {
        self.evaluate_telling(selection, env, |_, _| {})
    }

    /// [`evaluate`](Self::evaluate), telling `told` of each row left out
    /// because the text it would hold is past a limit.
    pub(crate) fn evaluate_telling<M: Selection, Env: Holds + ?Sized>(
        self,
        selection: M,
        env: &Env,
        told: impl Fn(ValueLimit, &Match) + ConditionalSend,
    ) -> impl Selection {
        let formula = self;
        let cache = FormulaCache::of(env);
        // What the environment holds for a supplied formula is looked up
        // for one alone: a query that asks none looks nothing up.
        let held = match &formula {
            FormulaQuery::SyntaxRead(_) => Held::Read(supplied::reader(env)),
            FormulaQuery::SyntaxExpand(_) => Held::Expand(supplied::expander(env)),
            _ => Held::Builtin,
        };
        try_stream! {
            // A declared formula whose implementation another crate
            // supplies is asked of what the environment holds, and a
            // query asking one where none is held fails before it reads a
            // row: it is never a query that answers nothing.
            let unsupplied = || EvaluationError::Unsupplied {
                formula: formula.name().into(),
            };
            match (&formula, held) {
                (FormulaQuery::SyntaxRead(query), Held::Read(reader)) => {
                    let reader = reader.ok_or_else(unsupplied)?;
                    for await candidate in selection {
                        for row in query.expand(candidate?, reader.as_ref())? {
                            yield row;
                        }
                    }
                    return;
                }
                (FormulaQuery::SyntaxExpand(query), Held::Expand(expander)) => {
                    let expander = expander.ok_or_else(unsupplied)?;
                    for await candidate in selection {
                        for row in query.expand(candidate?, expander.as_ref())? {
                            yield row;
                        }
                    }
                    return;
                }
                _ => {}
            }
            for await candidate in selection {
                for extension in formula.expand_telling(candidate?, &cache, &told)? {
                    yield extension;
                }
            }
        }
    }
}

/// What the environment holds for the formula a premise asks: the
/// implementation of a supplied one, if held, or nothing to look up
/// for one of the engine's own.
enum Held {
    Builtin,
    Read(Option<Arc<dyn supplied::SyntaxRead>>),
    Expand(Option<Arc<dyn supplied::SyntaxExpand>>),
}

/// The engine's own formulas alone, read as [`FormulaQuery`] derives it: what
/// says why a cell of one does not fit.
struct Builtin(FormulaQuery);

impl<'de> Deserialize<'de> for Builtin {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        FormulaQuery::deserialize(deserializer).map(Self)
    }
}

/// An application's formula as it is written.
#[derive(Deserialize)]
struct Written {
    #[serde(rename = "assert")]
    _name: String,
    #[serde(rename = "where")]
    terms: Parameters,
}

impl FormulaQuery {
    /// The formula `raw` spells, the engine's or one an application
    /// registered.
    pub(crate) fn read(raw: serde_json::Value) -> Result<Self, serde_json::Error> {
        let name = raw.get("assert").and_then(serde_json::Value::as_str);
        match name.and_then(registered::find) {
            Some(formula) => {
                let written: Written = body::from_value(raw)?;
                formula
                    .applied(written.terms)
                    .map(Self::Application)
                    .map_err(de::Error::custom)
            }
            None => body::from_value::<Builtin>(raw).map(|Builtin(formula)| formula),
        }
    }

    /// The premise `query` of `F`, a formula of an application's.
    pub fn application<F: ApplicationFormula>(query: F::Application) -> Self {
        Self::Application(ApplicationFormulaQuery::of::<F>(query))
    }
}

impl Serialize for FormulaQuery {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Application(query) => query.serialize(serializer),
            builtin => Self::serialize(builtin, serializer),
        }
    }
}

impl<'de> Deserialize<'de> for FormulaQuery {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::read(buffer(deserializer)?).map_err(de::Error::custom)
    }
}

impl Display for FormulaQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let params = self.parameters();
        write!(f, "{} {{", self.name())?;
        for (name, term) in params.iter() {
            write!(f, "{}: {},", name, term)?;
        }
        write!(f, "}}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Proposition;
    use crate::Query;
    use crate::constraint::Constraint;
    use crate::constraint::coalesce::Coalesce;
    use crate::constraint::equality::Equality;
    use crate::formula::entity::Derive;
    use crate::formula::entity::FromRecord;
    use crate::formula::entity::MemoryLayer;
    use crate::term::Term;
    use crate::types::Any;
    use serde_json::json;

    /// A `3` written bare as what a floor makes is read as the integer, the
    /// same formula as one applied to it, and is read again from the body it
    /// is stored as. A sum's numbers are of whichever type the row is, and
    /// are read as they were written.
    #[dialog_common::test]
    fn it_reads_a_number_written_as_the_result_in_the_type_made() -> anyhow::Result<()> {
        let mut terms = Parameters::new();
        terms.insert("of".into(), Term::var("x"));
        terms.insert("is".into(), Term::Constant(Value::UnsignedInt(3)));
        let applied = FormulaQuery::from(Floor::<Numeric>::apply(terms)?);
        assert_eq!(
            applied.parameters().get("is"),
            Some(&Term::Constant(Value::SignedInt(3)))
        );
        let written: FormulaQuery = serde_json::from_value(json!({
            "assert": "math/floor",
            "where": { "of": { "?": { "name": "x" } }, "is": 3 }
        }))?;
        assert_eq!(written, applied);
        let stored = serde_json::to_value(&applied)?;
        assert_eq!(serde_json::from_value::<FormulaQuery>(stored)?, applied);

        let sum: FormulaQuery = serde_json::from_value(json!({
            "assert": "math/sum",
            "where": { "of": { "?": { "name": "x" } }, "with": 1, "is": 3 }
        }))?;
        assert_eq!(
            sum.parameters().get("is"),
            Some(&Term::Constant(Value::UnsignedInt(3)))
        );
        Ok(())
    }

    fn assert_round_trip(fq: FormulaQuery, expected_name: &str, expected_fields: &[&str]) {
        let json = serde_json::to_value(&fq).unwrap();

        assert_eq!(
            json["assert"], expected_name,
            "assert field should match formal name"
        );
        assert!(json["where"].is_object(), "where field should be an object");

        for field in expected_fields {
            assert!(
                json["where"].get(*field).is_some(),
                "where should contain field \"{}\"",
                field
            );
        }

        let deserialized: FormulaQuery = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(fq.name(), deserialized.name());

        let orig_params = fq.parameters();
        let deser_params = deserialized.parameters();
        for field in expected_fields {
            assert_eq!(
                orig_params.get(field).and_then(|t| t.name()),
                deser_params.get(field).and_then(|t| t.name()),
                "variable names should match for field \"{}\"",
                field
            );
        }
    }

    #[test]
    fn it_serializes_sum_formula() {
        let fq = FormulaQuery::Sum(Query::<Sum> {
            of: Term::var("x"),
            with: Term::var("y"),
            is: Term::var("result"),
        });
        assert_round_trip(fq, "math/sum", &["of", "with", "is"]);
    }

    #[test]
    fn it_serializes_difference_formula() {
        let fq = FormulaQuery::Difference(Query::<Difference> {
            of: Term::var("a"),
            subtract: Term::var("b"),
            is: Term::var("diff"),
        });
        assert_round_trip(fq, "math/difference", &["of", "subtract", "is"]);
    }

    #[test]
    fn it_serializes_product_formula() {
        let fq = FormulaQuery::Product(Query::<Product> {
            of: Term::var("a"),
            times: Term::var("b"),
            is: Term::var("prod"),
        });
        assert_round_trip(fq, "math/product", &["of", "times", "is"]);
    }

    #[test]
    fn it_serializes_quotient_formula() {
        let fq = FormulaQuery::Quotient(Query::<Quotient> {
            of: Term::var("a"),
            by: Term::var("b"),
            is: Term::var("quot"),
        });
        assert_round_trip(fq, "math/quotient", &["of", "by", "is"]);
    }

    #[test]
    fn it_serializes_modulo_formula() {
        let fq = FormulaQuery::Modulo(Query::<Modulo> {
            of: Term::var("a"),
            by: Term::var("b"),
            is: Term::var("rem"),
        });
        assert_round_trip(fq, "math/modulo", &["of", "by", "is"]);
    }

    #[test]
    fn it_serializes_concatenate_formula() {
        let fq = FormulaQuery::Concatenate(Query::<Concatenate> {
            first: Term::var("left"),
            second: Term::var("right"),
            is: Term::var("joined"),
        });
        assert_round_trip(fq, "text/concatenate", &["first", "second", "is"]);
    }

    #[test]
    fn it_serializes_length_formula() {
        let fq = FormulaQuery::Length(Query::<Length> {
            of: Term::var("text"),
            is: Term::var("len"),
        });
        assert_round_trip(fq, "text/length", &["of", "is"]);
    }

    #[test]
    fn it_serializes_uppercase_formula() {
        let fq = FormulaQuery::Uppercase(Query::<Uppercase> {
            of: Term::var("text"),
            is: Term::var("upper"),
        });
        assert_round_trip(fq, "text/upper-case", &["of", "is"]);
    }

    #[test]
    fn it_serializes_lowercase_formula() {
        let fq = FormulaQuery::Lowercase(Query::<Lowercase> {
            of: Term::var("text"),
            is: Term::var("lower"),
        });
        assert_round_trip(fq, "text/lower-case", &["of", "is"]);
    }

    #[test]
    fn it_serializes_like_formula() {
        let fq = FormulaQuery::Like(Query::<Like> {
            text: Term::var("text"),
            pattern: Term::var("pat"),
            is: Term::var("matches"),
        });
        assert_round_trip(fq, "text/like", &["text", "pattern", "is"]);
    }

    #[test]
    fn it_serializes_to_string_formula() {
        let fq = FormulaQuery::ToString(Query::<conversions::ToString> {
            value: Term::var("value"),
            is: Term::var("text"),
        });
        assert_round_trip(fq, "text/from", &["value", "is"]);
    }

    #[test]
    fn it_serializes_derive_entity_formula() {
        let fq = FormulaQuery::DeriveEntity(Query::<Derive> {
            of: Term::var("of"),
            with: Term::var("with"),
            is: Term::var("entity"),
        });
        assert_round_trip(fq, "entity/derive", &["of", "with", "is"]);
    }

    #[test]
    fn it_serializes_entity_from_formula() {
        let fq = FormulaQuery::EntityFrom(Query::<FromRecord> {
            of: Term::var("record"),
            is: Term::var("entity"),
        });
        assert_round_trip(fq, "entity/from", &["of", "is"]);
    }

    #[test]
    fn it_serializes_parse_unsigned_integer_formula() {
        let fq = FormulaQuery::ParseUnsignedInteger(Query::<ParseUnsignedInteger> {
            text: Term::var("text"),
            is: Term::var("num"),
        });
        assert_round_trip(fq, "unsigned-integer/parse", &["text", "is"]);
    }

    #[test]
    fn it_serializes_parse_signed_integer_formula() {
        let fq = FormulaQuery::ParseSignedInteger(Query::<ParseSignedInteger> {
            text: Term::var("text"),
            is: Term::var("num"),
        });
        assert_round_trip(fq, "signed-integer/parse", &["text", "is"]);
    }

    #[test]
    fn it_serializes_memory_layer_formula() {
        let fq = FormulaQuery::MemoryLayer(Query::<MemoryLayer> {
            name: Term::var("name"),
            is: Term::var("layer"),
        });
        assert_round_trip(fq, "layer/memory", &["name", "is"]);
    }

    #[test]
    fn it_serializes_parse_float_formula() {
        let fq = FormulaQuery::ParseFloat(Query::<ParseFloat> {
            text: Term::var("text"),
            is: Term::var("num"),
        });
        assert_round_trip(fq, "float/parse", &["text", "is"]);
    }

    #[test]
    fn it_serializes_and_formula() {
        let fq = FormulaQuery::And(Query::<And> {
            left: Term::var("a"),
            right: Term::var("b"),
            is: Term::var("result"),
        });
        assert_round_trip(fq, "boolean/and", &["left", "right", "is"]);
    }

    #[test]
    fn it_serializes_or_formula() {
        let fq = FormulaQuery::Or(Query::<Or> {
            left: Term::var("a"),
            right: Term::var("b"),
            is: Term::var("result"),
        });
        assert_round_trip(fq, "boolean/or", &["left", "right", "is"]);
    }

    #[test]
    fn it_serializes_not_formula() {
        let fq = FormulaQuery::Not(Query::<Not> {
            value: Term::var("flag"),
            is: Term::var("negated"),
        });
        assert_round_trip(fq, "boolean/not", &["value", "is"]);
    }

    #[test]
    fn it_parses_formula_from_json() {
        let json = json!({
            "assert": "math/sum",
            "where": {
                "of": { "?": { "name": "x" } },
                "with": { "?": { "name": "y" } },
                "is": { "?": { "name": "result" } }
            }
        });

        let fq: FormulaQuery = serde_json::from_value(json).unwrap();
        assert_eq!(fq.name(), "math/sum");
        let params = fq.parameters();
        assert_eq!(params.get("of").and_then(|t| t.name()), Some("x"));
        assert_eq!(params.get("with").and_then(|t| t.name()), Some("y"));
        assert_eq!(params.get("is").and_then(|t| t.name()), Some("result"));
    }

    #[test]
    fn it_parses_formula_with_constants() {
        let json = json!({
            "assert": "math/sum",
            "where": {
                "of": 5,
                "with": 3,
                "is": { "?": { "name": "result" } }
            }
        });

        let fq: FormulaQuery = serde_json::from_value(json).unwrap();
        assert_eq!(fq.name(), "math/sum");
    }

    #[test]
    fn it_rejects_unknown_formula() {
        let json = json!({
            "assert": "unknown/formula",
            "where": {}
        });

        let result: Result<FormulaQuery, _> = serde_json::from_value(json);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("unknown variant"),
            "error should mention unknown variant: {err}"
        );
    }

    #[test]
    fn it_rejects_missing_assert() {
        let json = json!({ "where": {} });
        let result: Result<FormulaQuery, _> = serde_json::from_value(json);
        assert!(result.is_err());
    }

    #[test]
    fn it_rejects_missing_where() {
        let json = json!({ "assert": "math/sum" });
        let result: Result<FormulaQuery, _> = serde_json::from_value(json);
        assert!(result.is_err());
    }

    #[test]
    fn it_round_trips_formula_as_proposition() {
        let fq = FormulaQuery::Sum(Query::<Sum> {
            of: Term::var("x"),
            with: Term::var("y"),
            is: Term::var("result"),
        });
        let prop = Proposition::Formula(fq);

        let json = serde_json::to_value(&prop).unwrap();
        assert_eq!(json["assert"], "math/sum");
        assert!(json["where"].is_object());

        let deserialized: Proposition = serde_json::from_value(json).unwrap();
        match &deserialized {
            Proposition::Formula(fq) => {
                assert_eq!(fq.name(), "math/sum");
            }
            other => panic!("Expected Formula, got {:?}", other),
        }
    }

    #[test]
    fn it_round_trips_equality_as_proposition() {
        let eq = Equality::new(Term::<Any>::var("x"), Term::<Any>::var("y"));
        let prop = Proposition::Constraint(Constraint::Equality(eq));

        let json = serde_json::to_value(&prop).unwrap();
        assert_eq!(json["assert"], "==");
        assert!(json["where"]["this"].is_object());
        assert!(json["where"]["is"].is_object());

        let deserialized: Proposition = serde_json::from_value(json).unwrap();
        match &deserialized {
            Proposition::Constraint(Constraint::Equality(eq)) => {
                assert_eq!(eq.this, Term::<Any>::var("x"));
                assert_eq!(eq.is, Term::<Any>::var("y"));
            }
            other => panic!("Expected Constraint(Equality), got {:?}", other),
        }
    }

    /// Coalesce round-trips through Proposition. Regression for
    /// the bug where Proposition::deserialize matched only "==" as
    /// a constraint and routed every other string to FormulaQuery.
    #[dialog_common::test]
    fn it_round_trips_coalesce_as_proposition() {
        let coalesce = Coalesce::new(
            Term::<Any>::var("source"),
            Term::<Any>::var("fallback"),
            Term::<Any>::var("is"),
        );
        let prop = Proposition::Constraint(Constraint::Coalesce(coalesce));

        let json = serde_json::to_value(&prop).unwrap();
        assert_eq!(json["assert"], "coalesce");

        let deserialized: Proposition = serde_json::from_value(json).unwrap();
        match &deserialized {
            Proposition::Constraint(Constraint::Coalesce(c)) => {
                assert_eq!(c.source.name(), Some("source"));
                assert_eq!(c.fallback.name(), Some("fallback"));
                assert_eq!(c.is.name(), Some("is"));
            }
            other => panic!("Expected Constraint(Coalesce), got {:?}", other),
        }
    }

    #[test]
    fn it_round_trips_concept_as_proposition() {
        let json_str = r#"{
            "assert": {
                "with": {
                    "name": { "the": "person/name" },
                    "age": { "the": "person/age" }
                }
            },
            "where": {
                "name": { "?": { "name": "n" } },
                "age": { "?": { "name": "a" } }
            }
        }"#;

        let prop: Proposition = serde_json::from_str(json_str).unwrap();
        match &prop {
            Proposition::Concept(cq) => {
                assert_eq!(cq.terms.get("name"), Some(&Term::<Any>::var("n")));
                assert_eq!(cq.terms.get("age"), Some(&Term::<Any>::var("a")));
            }
            other => panic!("Expected Concept, got {:?}", other),
        }

        let json = serde_json::to_value(&prop).unwrap();
        assert!(json["assert"]["with"].is_object());
        assert!(json["where"].is_object());
    }

    #[test]
    fn it_distinguishes_formula_from_constraint() {
        let formula_json = json!({
            "assert": "math/sum",
            "where": {
                "of": { "?": { "name": "x" } },
                "with": { "?": { "name": "y" } },
                "is": { "?": { "name": "r" } }
            }
        });

        let constraint_json = json!({
            "assert": "==",
            "where": {
                "this": { "?": { "name": "x" } },
                "is": { "?": { "name": "y" } }
            }
        });

        let formula: Proposition = serde_json::from_value(formula_json).unwrap();
        let constraint: Proposition = serde_json::from_value(constraint_json).unwrap();

        assert!(matches!(formula, Proposition::Formula(_)));
        assert!(matches!(constraint, Proposition::Constraint(_)));
    }

    #[test]
    fn it_preserves_variant_type_through_round_trip() {
        let fq = FormulaQuery::Length(Query::<Length> {
            of: Term::var("input"),
            is: Term::var("len"),
        });

        let json = serde_json::to_value(&fq).unwrap();
        let deserialized: FormulaQuery = serde_json::from_value(json).unwrap();

        assert!(matches!(deserialized, FormulaQuery::Length(_)));
    }
}
