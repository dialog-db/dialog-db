//! Built-in formulas for common data transformations
//!
//! - Mathematical operations (sum, difference, product, quotient, modulo)
//! - String operations (concatenate, length, uppercase, lowercase)
//! - Type conversions (to_string, parse_number)
//! - Boolean logic (and, or, not)

/// How the arguments of a formula are written, beside the engine's cells.
pub mod arguments;
/// Bindings for reading/writing values during formula evaluation.
pub mod bindings;
pub mod cache;
/// Formula cell types for parameter slot definitions.
pub mod cell;

/// Input type alias for formula input cells.
pub mod input;
/// The names of formulas: the engine's, the full and the short one.
pub mod name;
/// Numeric scheme machinery: `Number`, `Numeric`, `SchemeBound`.
pub mod number;
/// Formula query for computed values.
pub mod query;

pub use bindings::*;
pub use cache::{FORMULA_CACHE_CAPACITY, FormulaCache};
pub use cell::*;
pub use input::*;
pub use number::*;
pub use query::*;

/// Formulas over a collection held as one value (collection/member)
pub mod collection;
/// Type conversion formulas (to_string, parse_number)
pub mod conversions;
/// Exact decimal formulas and their precision checks.
pub mod decimal;
/// Deriving an entity (entity/derive, entity/from)
pub mod entity;
/// Boolean logic formulas (and, or, not)
pub mod logic;
/// Mathematical operation formulas (sum, difference, product, quotient, modulo)
pub mod math;
/// String manipulation formulas (concatenate, length, uppercase, lowercase, like)
pub mod string;

/// Attribute decomposition (attribute-parts)
pub mod attribute;
/// Index-key decomposition formulas (key-part, separator-part)
pub mod key;
/// Fractional-position formulas for ordered relations
pub mod position;
/// Version-control revision record projections (revision, revision-parent)
pub mod revision;

pub use attribute::AttributeParts as AttributePartsFormula;
pub use collection::Member as CollectionMember;
pub use conversions::{ParseFloat, ParseSignedInteger, ParseUnsignedInteger, ToString};
pub use entity::Derive as DeriveEntity;
pub use entity::FromRecord as EntityFromFormula;
pub use key::{KeyPart as KeyPartFormula, SeparatorPart as SeparatorPartFormula};
pub use logic::{And, Not, Or};
pub use math::{Difference, Floor, Modulo, Product, Quotient, Round, Sum, Truncate};
pub use position::{Position as PositionFormula, PositionParts as PositionPartsFormula};
pub use revision::{
    Revision as RevisionFormula, RevisionParent as RevisionParentFormula,
    RevisionSlot as RevisionSlotFormula,
};
pub use string::{CommonSuffixLength, Concatenate, Length, Like, Lowercase, Suffix, Uppercase};

use crate::Parameters;
use crate::Predicate;
use crate::Schema;
use crate::error::{EvaluationError, TypeError};
use crate::selection::Match;

/// Core trait for implementing formulas in the query system
///
/// The `Formula` trait defines the interface that all formulas must implement.
/// It provides a type-safe way to transform data during query evaluation.
///
/// # Type Parameters
///
/// - `Input`: The input type that can be constructed from a [`Bindings`].
///   This type should contain all the fields the formula needs to read.
///
/// # Implementation Guide
///
/// To implement a formula:
///
/// 1. Define an input type that implements `TryFrom<Bindings>`
/// 2. Implement `name()` to return the formula's identifier
/// 3. Implement `dependencies()` to declare parameter requirements
/// 4. Implement `compute` to create output instances from input
/// 5. Implement `write` to write computed values back to the bindings
///
/// # Example
///
/// See the module-level documentation for a complete example.
pub trait Formula: Predicate + Sized + Clone {
    /// The input type for this formula
    ///
    /// This type must be constructible from a Bindings and should contain
    /// all the fields that the formula needs to read from the input.
    type Input: In;

    /// Returns the estimated cost of evaluating this formula.
    fn cost() -> usize;
    /// Returns the static cell definitions for this formula's parameters.
    fn cells() -> &'static Cells;

    /// Returns the schema derived from this formula's cell definitions.
    fn schema() -> Schema {
        Self::cells().into()
    }

    /// Returns an iterator over the operand names of this formula.
    fn operands(&self) -> impl Iterator<Item = &str> {
        Self::cells().keys()
    }

    /// Resolve bindings by orchestrating the full read-compute-write cycle.
    ///
    /// 1. Calls `compute` to produce outputs from input
    /// 2. For each output, calls `write` to add values to bindings
    /// 3. Returns the Match with the output values bound
    ///
    /// A write that disagrees with what the row already holds — a
    /// `Conflict` on a pre-bound output slot, an `Absent` binding, a
    /// `TypeMismatch` — is local to *that* output: the row filters it
    /// and keeps the outputs that do agree. A multi-row formula (e.g.
    /// `dialog/revision-parent`, one row per parent) evaluated with an
    /// output already bound is a membership test, and one non-matching
    /// sibling must not discard the row that matches. Any other write
    /// error is a genuine failure and propagates.
    ///
    /// This default implementation should work for most formulas.
    fn resolve(bindings: &mut Bindings) -> Result<Vec<Match>, EvaluationError> {
        let input: Self::Input = bindings.try_into()?;
        emit(bindings, &Self::compute(input))
    }

    /// [`resolve`](Self::resolve), with a cache the formula may keep its
    /// outputs in.
    ///
    /// A formula derived with `#[formula(cached)]` computes through
    /// `cache`, so the same inputs are computed once for as long as the
    /// cache remembers them. Any other formula ignores it.
    fn resolve_with(
        bindings: &mut Bindings,
        cache: &FormulaCache,
    ) -> Result<Vec<Match>, EvaluationError> {
        let _ = cache;
        Self::resolve(bindings)
    }

    /// Create a formula application from raw parameters.
    ///
    /// Validates parameters against the formula's cell definitions,
    /// then constructs the typed application struct.
    fn apply(terms: Parameters) -> Result<<Self as Predicate>::Application, TypeError>;

    /// Pure computation: given bound inputs, produce output instances.
    fn compute(input: Self::Input) -> Vec<Self>;

    /// Write this formula instance's output values to the bindings.
    ///
    /// This method is called for each output instance produced by `compute`
    /// to write the computed values back to the bindings.
    fn write(&self, bindings: &mut Bindings) -> Result<(), EvaluationError>;
}

/// Writes each of a formula's `outputs` to its own copy of `bindings`,
/// answering with the matches that agree with what the row already holds:
/// the write half of [`Formula::resolve`], shared by formulas that compute
/// their outputs some other way.
///
/// A write that disagrees with what the row already holds (a `Conflict`
/// on a pre-bound output slot, an `Absent` binding, a `TypeMismatch`) is
/// local to that output: the row filters it and keeps the outputs that do
/// agree. Any other write error is a genuine failure and propagates.
pub fn emit<F: Formula>(bindings: &Bindings, outputs: &[F]) -> Result<Vec<Match>, EvaluationError> {
    let mut results = Vec::new();
    for output in outputs {
        let mut bindings = bindings.clone();
        match output.write(&mut bindings) {
            Ok(()) => results.push(bindings.source),
            Err(EvaluationError::Conflict { .. })
            | Err(EvaluationError::Absent { .. })
            | Err(EvaluationError::TypeMismatch { .. }) => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(results)
}

/// Trait alias for types that can be constructed from a [`Bindings`] as formula input.
pub trait In: for<'a> TryFrom<&'a mut Bindings, Error = EvaluationError> {}
impl<T: for<'a> TryFrom<&'a mut Bindings, Error = EvaluationError>> In for T {}
