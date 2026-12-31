//! The group-by fold behind the `reduce` clause on deductive rules
//! (`notes/aggregation.md`).
//!
//! This module is the pure runtime core: given a [`Selection`] of rows,
//! the names of the grouping fields, and a list of [`ReduceEntry`]
//! folds, it groups the rows and emits one output [`Match`] per group.
//! It knows nothing about rules, descriptors, or the analyzer — those
//! wire in at milestone A3.
//!
//! Static typing (milestone A2) lives beside the fold:
//! [`Aggregator::input_requirement`] states what a fold can consume as
//! a [`Type`], [`Aggregator::output_type`] computes what it produces —
//! including the optionality algebra below — and the checked
//! constructor [`ReduceEntry::try_new`] rejects an entry whose input
//! type cannot feed its aggregator at construction, as a
//! [`TypeError`]. The dynamic path ([`ReduceEntry::new`]) stays open
//! for untyped callers; for it, every semantic violation an entry can
//! express remains a loud runtime [`EvaluationError`] backstop.
//!
//! # Semantics
//!
//! - **Group key**: the tuple of the grouping fields' bindings, one
//!   `Option<Value>` per field, compared by its canonical dag-cbor
//!   bytes (the fixpoint `AnswerTable` precedent; [`Value`] has no
//!   `Ord`). An [`Binding::Absent`] grouping binding is a legitimate
//!   key component: it encodes as dag-cbor `null`, which no present
//!   [`Value`] produces, so all-absent rows group together, distinct
//!   from every present value (as SQL groups NULLs). A grouping field
//!   that is *unbound* — not in the [`Match`] at all — is an
//!   [`EvaluationError::UnboundVariable`], never a group.
//! - **What is folded**: every row, or the distinct combinations of the
//!   variables [`Reduce::over`] names. A rule folds over those its head
//!   names, a [`Fold`](crate::query::Fold) over those its queries answer.
//! - **Absent inputs are skipped**: folds consume only `Present`
//!   bindings. `count` counts present bindings; `count-distinct`
//!   counts distinct present values by their dag-cbor bytes.
//! - **`sum`** accumulates integers (`UnsignedInt` *and* `SignedInt`
//!   — one integer band, because the accumulator is `i128`) with
//!   checked arithmetic and errors loudly on overflow, including an
//!   unsigned input beyond `i128::MAX`. The result is the narrowest
//!   fitting variant: non-negative sums come back `UnsignedInt`,
//!   negative sums `SignedInt`. Floats accumulate in `f64`, and a
//!   group mixing whole numbers with floats sums as floats, as formula
//!   arithmetic computes a whole number and a float: its whole numbers
//!   sum exactly first (and overflow as above), and their total is read
//!   once as the float nearest it, so a total past `2^53` loses what a
//!   float cannot hold. Floats sum in `total_cmp` order, so the order
//!   rows reach the fold does not move the result. The empty (all-absent) group returns the identity
//!   `UnsignedInt(0)`.
//! - **`min`/`max`** use the range-predicate ordering: same-variant
//!   comparison via [`Numeric::compare`] for numeric values —
//!   without literal adaptation, because fold inputs are data —
//!   extended across the COMPARABLE primitive set (strings, symbols,
//!   bytes, entities order by their natural `Ord`). Any incomparable
//!   pair inside a group (mixed variants, NaN) is an error; A2 makes
//!   that unconstructable statically, this is the runtime backstop.
//!   Compare-equal but distinct representations (`-0.0` vs `0.0`)
//!   resolve to the representation with the smaller dag-cbor bytes, a
//!   whole number past 64 bits, which has none, standing just before the
//!   decimal of it, keeping the output independent of row order.
//! - **`avg`** is the `f64` mean of the present numeric values and
//!   always returns [`Value::Float`]; because every input converts
//!   to `f64` anyway, mixed numeric variants are permitted here.
//! - **Empty groups do not exist**: groups arise from rows, so an
//!   empty input stream yields zero output rows even with no
//!   grouping fields. A group whose fold inputs are all Absent
//!   yields the identity for `count`/`sum` and binds the output
//!   field Absent for `min`/`max`/`avg`.
//! - **Determinism**: groups are held in a `BTreeMap` over key bytes
//!   and every fold buffers its column and folds it in a canonical
//!   order (integers sort numerically, floats by `total_cmp`), so
//!   the output — including float rounding and overflow behavior —
//!   is identical for every permutation of the input rows.
//!
//! # Example
//!
//! ```
//! use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
//! use dialog_query::term::Term;
//!
//! // Per department: total and average salary.
//! let reduce = Reduce::new(
//!     vec!["dept".to_string()],
//!     vec![
//!         ReduceEntry::new("total", Aggregator::Sum, Term::var("salary")),
//!         ReduceEntry::new("mean", Aggregator::Avg, Term::var("salary")),
//!     ],
//! );
//! // `reduce.fold(selection, &mut met)` folds a stream of rows into one
//! // output row per department.
//! ```

use std::cmp::Ordering;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::fmt::Display;
use std::pin::pin;

use futures_util::TryStreamExt;

use crate::Standing;
use crate::corpus::Type as ValueType;
use crate::corpus::{Composite, CompositeError, Value};
use crate::error::{EvaluationError, TypeError};
use crate::formula::number::Numeric;
use crate::matching::as_read;
use crate::pattern::Pattern;
use crate::selection::{Binding, Match, Selection};
use crate::selective::Selective;
use crate::term::Term;
use crate::type_system::{Primitive, Type};
use crate::types::Any;
use crate::unmade::{LimitsMet, ValueLimit};
use dialog_corpus::Contender;
use std::sync::Arc;

mod running;
pub use running::Running;

/// The fold applied to a reduced field's inputs, one group at a time.
///
/// The phase-1 set from `notes/aggregation.md`. `median`, `variance`,
/// `stddev` are addable behind this same enum; `rand`/`sample` are
/// permanently excluded (nondeterministic in a convergent system).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Aggregator {
    /// Number of present bindings in the group.
    Count,
    /// Number of distinct present values in the group, compared by
    /// dag-cbor bytes.
    CountDistinct,
    /// Checked `i128` sum over the integer band, `f64` sum over
    /// floats; identity `0` for the all-absent group.
    Sum,
    /// Least present value under the range-predicate ordering.
    Min,
    /// Greatest present value under the range-predicate ordering.
    Max,
    /// `f64` mean of the present numeric values.
    Avg,
    /// Exact accumulation followed by a single, explicitly rounded division.
    DecimalAvg {
        /// Number of fractional places in the answer.
        places: u32,
        /// How to round a non-integral number of units.
        round: dialog_number::Rounding,
    },
    /// The newest present value: the one bound from the fact standing
    /// greatest, as a cardinality-one read elects among a cell's
    /// claims.
    Last,
    /// The present value listed first in the attribute's `as`. Never
    /// spelled in a rule's `reduce`:
    /// only a concept field picking `top`
    /// folds with it, its listing carried on the entry
    /// ([`ReduceEntry::listed`]).
    #[serde(skip_deserializing)]
    Top,
    /// The set of distinct present values in the group, compared by
    /// identity as [`Aggregator::CountDistinct`] compares them, as a
    /// composite set ([`Composite::set`]). One number held as two types
    /// is held once, as the narrowest of them.
    /// The empty set over a group whose inputs are all absent. A
    /// deduction stores it as a write's fold (`Fold`), as a premise's
    /// `(distinct ?s)` reads it; a folding query gives it too.
    Distinct,
    /// The group's present inputs as a list, in the order of the
    /// position each was bound beside ([`ReduceEntry::by`]): the rows of
    /// a positional relation read as one ordered value. Two inputs at
    /// one position come in the order of their identities, and an input
    /// held at one position twice is listed once. The empty list over a
    /// group whose inputs are all absent.
    List,
}

impl Display for Aggregator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = match self {
            Aggregator::Count => "count",
            Aggregator::CountDistinct => "count-distinct",
            Aggregator::Sum => "sum",
            Aggregator::Min => "min",
            Aggregator::Max => "max",
            Aggregator::Avg => "avg",
            Aggregator::DecimalAvg { places, round } => {
                return write!(f, "decimal-avg({places},{round:?})");
            }
            Aggregator::Last => "last",
            Aggregator::Top => "top",
            Aggregator::Distinct => "distinct",
            Aggregator::List => "list",
        };
        write!(f, "{name}")
    }
}

impl Aggregator {
    /// Whether this fold chooses its value by the standing of the facts
    /// its inputs were bound from: `last` always, and `top` among the
    /// values its listing leaves out, which any later input may be. A
    /// group of such a fold gives the right value only when folded over
    /// rows that carry their standing, as a fresh evaluation's do; a row
    /// kept from a subscription's conclusion carries none, so such a
    /// fold is not folded again from kept rows.
    pub fn orders_by_standing(self) -> bool {
        matches!(self, Aggregator::Last | Aggregator::Top)
    }

    /// Whether this fold gives over a value it is given twice what it
    /// gives over it once: not a `count`, a `sum` or an average, and not
    /// one that chooses by the standing of a fact, of which two equal
    /// values can have two.
    pub fn takes_a_value_once(self) -> bool {
        match self {
            Aggregator::CountDistinct
            | Aggregator::Min
            | Aggregator::Max
            | Aggregator::Distinct
            | Aggregator::List => true,
            Aggregator::Count
            | Aggregator::Sum
            | Aggregator::Avg
            | Aggregator::DecimalAvg { .. }
            | Aggregator::Last
            | Aggregator::Top => false,
        }
    }

    /// Whether this fold gives a value over a group with no present
    /// input: `count` and `count-distinct` give 0, `sum` 0 and
    /// `distinct` the empty set. `min`, `max`, `avg`, `last` and `top`
    /// have nothing to give, and are absent there.
    pub fn has_identity(self) -> bool {
        match self {
            Aggregator::Count
            | Aggregator::CountDistinct
            | Aggregator::Sum
            | Aggregator::Distinct
            | Aggregator::List => true,
            Aggregator::Min
            | Aggregator::Max
            | Aggregator::Avg
            | Aggregator::DecimalAvg { .. }
            | Aggregator::Last
            | Aggregator::Top => false,
        }
    }

    /// The type this fold's inputs must inhabit when present.
    ///
    /// `sum`/`avg` consume the numeric band; `min`/`max` the
    /// COMPARABLE set — exactly the range-predicate ordering they
    /// fold with; `count`/`count-distinct` accept anything present.
    /// Expressed as a [`Type`] so compatibility is a meet: an input
    /// type can feed this fold iff the meet of its present part with
    /// this requirement is non-empty.
    pub fn input_requirement(self) -> Type {
        let primitive = match self {
            Aggregator::Count
            | Aggregator::CountDistinct
            | Aggregator::Last
            | Aggregator::Top
            | Aggregator::Distinct
            | Aggregator::List => Primitive::ALL,
            Aggregator::Sum | Aggregator::DecimalAvg { .. } => Primitive::NUMBERS,
            Aggregator::Avg => Primitive::NUMERIC,
            Aggregator::Min | Aggregator::Max => Primitive::COMPARABLE,
        };
        Type::from(primitive)
    }

    /// The output type of this fold over an input of the given type
    /// — the algebra from `notes/aggregation.md` — or `None` when
    /// the input cannot feed this fold at all: no present shape of
    /// the input meets [`Aggregator::input_requirement`] (a
    /// `Nothing`-only input, being never present, feeds nothing).
    ///
    /// - `count`/`count-distinct` produce `UnsignedInt`, never
    ///   optional: the identity 0 exists, so even an optional input
    ///   yields a present output.
    /// - `sum` produces the input's numeric band, never optional
    ///   (identity 0). The integer band stays integral — the `i128`
    ///   accumulator narrows per group to `UnsignedInt` or
    ///   `SignedInt`, so an input touching either integer type
    ///   admits both — and floats stay `Float`.
    /// - `min`/`max` produce the input type itself (the result is
    ///   one of the inputs, so a refinement rides along); `avg`
    ///   produces `Float`. These three have no identity: an
    ///   optional input propagates `Nothing` into the output type.
    ///   That propagation is what lets the existing
    ///   `RequiredHeadFromOptional` check enforce — with no new
    ///   analyzer rule — that a head field fed by `min`/`max`/`avg`
    ///   over an optional input must itself be declared optional.
    pub fn output_type(self, input: &Type) -> Option<Type> {
        // What the fold consumes: the present shapes of the input
        // that meet the requirement.
        let consumed = input
            .clone()
            .required()
            .intersect(&self.input_requirement())?;
        let optional = input.is_optional();
        Some(match self {
            Aggregator::Count | Aggregator::CountDistinct => Type::from(ValueType::UnsignedInt),
            // A set, which is of the type list, and a tuple: never
            // optional, since the empty one is the identity of each.
            Aggregator::Distinct => Type::from(ValueType::List),
            Aggregator::List => Type::from(ValueType::Tuple),
            Aggregator::Sum => {
                let integers = Primitive::singleton(ValueType::UnsignedInt)
                    .union(Primitive::singleton(ValueType::SignedInt));
                let consumed = consumed.primitive_part();
                let mut band = Primitive::EMPTY;
                // A sum of naturals is a natural; once any input may be
                // negative the sum may be.
                if consumed.contains(ValueType::SignedInt) {
                    band = band.union(integers);
                } else if consumed.contains(ValueType::UnsignedInt) {
                    band = band.union(Primitive::singleton(ValueType::UnsignedInt));
                }
                if consumed.contains(ValueType::Float) {
                    band = band.union(Primitive::singleton(ValueType::Float));
                }
                if consumed.contains(ValueType::Decimal) {
                    band = band.union(Primitive::singleton(ValueType::Decimal));
                }
                Type::from(band)
            }
            Aggregator::Min | Aggregator::Max | Aggregator::Last | Aggregator::Top => {
                if optional {
                    consumed.optional()
                } else {
                    consumed
                }
            }
            Aggregator::DecimalAvg { places, .. } => {
                let mean = Type::from(ValueType::DecimalPlaces(places));
                if optional { mean.optional() } else { mean }
            }
            Aggregator::Avg => {
                let mean = Type::from(ValueType::Float);
                if optional { mean.optional() } else { mean }
            }
        })
    }
}

/// One `reduce` block entry in the formal notation: the fold to
/// apply and the term supplying its input. The output field name is
/// the entry's *key* in the descriptor's name-keyed `reduce` map, so
/// a field being both grouped and reduced is unrepresentable — a
/// `BTreeMap` key is either present (reduced) or absent (grouping).
///
/// ```json
/// "reduce": { "total": { "apply": "sum", "of": { "?": { "name": "salary" } } } }
/// ```
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ReduceSpec {
    /// The fold applied to the group's inputs.
    pub apply: Aggregator,
    /// The term supplying the fold's input, one lookup per body row.
    pub of: Term<Any>,
    /// The values the field's attribute lists, least first: what a
    /// `top` ranks by, and a `max` or `min` when there are any. Set
    /// only by a concept field picking `top`, `max` or `min`.
    #[serde(skip)]
    pub listed: Vec<Value>,
    /// The term each input's position is read from, for a `list`: the
    /// list is in the order of the positions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<Term<Any>>,
    /// What the other folds of the head read, which tells the rows of this
    /// one apart too ([`Reduce::over`]). Set only for a rule that concludes
    /// one of several folds of the rule it was split from.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub with: Vec<Term<Any>>,
    /// What the chosen value has to be, for a `max` or a `min`
    /// ([`ReduceEntry::fits`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fits: Option<Pattern>,
}

impl ReduceSpec {
    /// `apply` folded over `of`.
    pub fn new(apply: Aggregator, of: Term<Any>) -> Self {
        ReduceSpec {
            apply,
            of,
            listed: Vec::new(),
            by: None,
            with: Vec::new(),
            fits: None,
        }
    }

    /// This fold, ordering its inputs by the positions `by` reads.
    pub fn by(mut self, by: Term<Any>) -> Self {
        self.by = Some(by);
        self
    }

    /// The fold a concept field declaring the selective aggregator
    /// `aggregate` reads its claims
    /// through: `of` the claims, ranked by `listed` under `top`. A `max` or
    /// a `min` over no listing ranks by the claim itself, so any two rank, as
    /// they do where no rule derives the claims.
    pub fn selective(aggregate: Selective, of: Term<Any>, listed: Vec<Value>) -> Self {
        let apply = match aggregate {
            Selective::Last => Aggregator::Last,
            Selective::Max => Aggregator::Max,
            Selective::Min => Aggregator::Min,
            Selective::Top => Aggregator::Top,
        };
        let by = (matches!(apply, Aggregator::Max | Aggregator::Min) && listed.is_empty())
            .then(|| of.clone());
        ReduceSpec {
            apply,
            of,
            listed,
            by,
            with: Vec::new(),
            fits: None,
        }
    }
}

impl From<&ReduceEntry> for ReduceSpec {
    fn from(entry: &ReduceEntry) -> Self {
        ReduceSpec {
            apply: entry.aggregator,
            of: entry.input.clone(),
            listed: entry.listed.clone(),
            by: entry.by.clone(),
            with: entry.with.clone(),
            fits: entry.fits.clone(),
        }
    }
}

/// One reduced output field: the field name, the fold to apply, and
/// the term supplying the fold's input from each row.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ReduceEntry {
    /// Name of the output field this fold binds on every emitted row.
    pub field: String,
    /// The fold applied to the group's inputs.
    pub aggregator: Aggregator,
    /// The term supplying the fold's input, looked up per row. An
    /// `Absent` binding is skipped; an unbound variable is an
    /// evaluation error.
    pub input: Term<Any>,
    /// The values a `top` ranks by, and a `max` or `min` when there
    /// are any, least first; empty for every fold a concept field's
    /// pick over a listed attribute did not make.
    #[serde(skip)]
    pub listed: Vec<Value>,
    /// The term each input's position is read from, for a `list`,
    /// looked up per row beside the input. A row whose position is
    /// absent adds nothing to the list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<Term<Any>>,
    /// What tells the rows of this fold apart beside what it reads
    /// ([`ReduceSpec::with`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub with: Vec<Term<Any>>,
    /// What the value a `max` or a `min` chose has to be: a pattern of
    /// blanks, each of the type its place takes. It is asked of the one
    /// chosen among all, so where that does not fit, the group has no value:
    /// not the best of those that would have fitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fits: Option<Pattern>,
}

impl ReduceEntry {
    /// Create a reduce entry binding `field` to `aggregator` folded
    /// over `input`.
    ///
    /// This is the *dynamic* path: no input type is known, so
    /// nothing is checked and every violation surfaces as a runtime
    /// [`EvaluationError`]. Wherever the input's type is declared or
    /// inferred, construct through [`ReduceEntry::try_new`] instead.
    pub fn new(field: impl Into<String>, aggregator: Aggregator, input: Term<Any>) -> Self {
        Self {
            field: field.into(),
            aggregator,
            input,
            listed: Vec::new(),
            by: None,
            with: Vec::new(),
            fits: None,
        }
    }

    /// This entry, ordering its inputs by the positions `by` reads.
    pub fn by(mut self, by: Term<Any>) -> Self {
        self.by = Some(by);
        self
    }

    /// Whether the fold is a selective aggregator, returning one of its
    /// inputs (`min`, `max`, `last`), rather than a computing one, whose
    /// value none of them is. A selected value stands as the newest fact of
    /// the row it was selected from, a computed one as the newest of the
    /// rows it was computed from.
    pub fn is_selective(&self) -> bool {
        matches!(
            self.aggregator,
            Aggregator::Min | Aggregator::Max | Aggregator::Last | Aggregator::Top
        )
    }

    /// `chosen` as what it has to be reads it ([`Self::fits`]), or `None`
    /// where it is none of that.
    fn fitted(&self, chosen: Input) -> Result<Option<Input>, EvaluationError> {
        let Some(fits) = &self.fits else {
            return Ok(Some(chosen));
        };
        let read = fits.reading(&chosen.value)?;
        Ok(read.map(|value| Input { value, ..chosen }))
    }

    /// Whether the fold gives another value over a row and its repeat than
    /// over the row: `count`, `sum` and the averages. One that chooses, or
    /// takes a value once, does not.
    pub(crate) fn weighs(&self) -> bool {
        matches!(
            self.typed(),
            Aggregator::Count | Aggregator::Sum | Aggregator::Avg | Aggregator::DecimalAvg { .. }
        )
    }

    /// Checked construction against the declared or inferred type of
    /// the input — the valid-by-construction path (the
    /// `NamedAttributes::try_new` precedent).
    ///
    /// Fails with [`TypeError::ReduceInput`] when no present shape
    /// of `input_type` meets the aggregator's requirement: `sum`
    /// over a `String` input, `min` over a non-comparable input, or
    /// any fold over a `Nothing`-only input is unwriteable here, at
    /// construction, rather than a fold-time failure.
    pub fn try_new(
        field: impl Into<String>,
        aggregator: Aggregator,
        input: Term<Any>,
        input_type: &Type,
    ) -> Result<Self, TypeError> {
        let field = field.into();
        if aggregator.output_type(input_type).is_none() {
            return Err(TypeError::ReduceInput {
                field,
                aggregator,
                required: Box::new(aggregator.input_requirement()),
                actual: Box::new(input_type.clone()),
            });
        }
        Ok(Self {
            field,
            aggregator,
            input,
            listed: Vec::new(),
            by: None,
            with: Vec::new(),
            fits: None,
        })
    }

    /// [`ReduceEntry::try_new`] ranking by `listed`, the values a
    /// concept field's attribute lists, least first. A `max` or `min`
    /// over a listing ranks by it as `top` does, so it takes an input of
    /// any type, comparable or not.
    pub fn try_listed(
        field: impl Into<String>,
        aggregator: Aggregator,
        input: Term<Any>,
        listed: Vec<Value>,
        input_type: &Type,
    ) -> Result<Self, TypeError> {
        let entry = Self {
            field: field.into(),
            aggregator,
            input,
            listed,
            by: None,
            with: Vec::new(),
            fits: None,
        };
        entry.output_type(input_type)?;
        Ok(entry)
    }

    /// The fold whose type rules this entry follows: a `max` or `min`
    /// over a listing ranks by the listing as `top` does, and takes and
    /// gives what `top` does; any other entry its own fold's.
    fn typed(&self) -> Aggregator {
        match self.aggregator {
            Aggregator::Min | Aggregator::Max if !self.listed.is_empty() || self.by.is_some() => {
                Aggregator::Top
            }
            aggregator => aggregator,
        }
    }

    /// Whether this entry chooses its value by the standing of the
    /// facts its inputs were bound from (see
    /// [`Aggregator::orders_by_standing`]): a `max` or `min` over a
    /// listing does, as `top` does, among the values the listing leaves
    /// out.
    pub fn orders_by_standing(&self) -> bool {
        self.typed().orders_by_standing()
    }

    /// The type this entry binds its output field to, given the
    /// input's type: [`Aggregator::output_type`] with the entry's
    /// field attached to the failure.
    pub fn output_type(&self, input_type: &Type) -> Result<Type, TypeError> {
        let typed = self.typed();
        typed
            .output_type(input_type)
            .ok_or_else(|| TypeError::ReduceInput {
                field: self.field.clone(),
                aggregator: self.aggregator,
                required: Box::new(typed.input_requirement()),
                actual: Box::new(input_type.clone()),
            })
    }
}

/// The group-by fold: grouping field names plus reduce entries.
///
/// Grouping fields are the non-reduced head fields of the eventual
/// `reduce` clause; an empty list means one global group (per input
/// row — an empty input still yields zero rows).
///
/// Each row counts, unless [`over`](Self::over) says which variables tell one
/// from another.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Reduce {
    /// Names of the grouping fields. Every input row must have each
    /// of these bound (Present or Absent).
    pub groups: Vec<String>,
    /// The folds computed per group.
    pub entries: Vec<ReduceEntry>,
    /// The variables that tell one row from another ([`Self::over`]).
    /// `None` takes every row for one of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub over: Option<Vec<Term<Any>>>,
}

/// A present input of a fold that chooses among them.
#[derive(Debug, Clone)]
struct Input {
    value: Value,
    /// What the value is ranked by, where the fold ranks by something
    /// else than the value ([`ReduceEntry::by`]).
    rank: Option<Value>,
    /// The standing of the fact the value was bound from, when one was:
    /// what the fold ranks it by.
    standing: Option<Standing>,
    /// The standing of the newest fact its row cites, where it is newer
    /// than the value's own: what a chosen value stands as.
    newer: Option<Standing>,
}

impl Input {
    /// The input `entry` takes from `row`, which binds it to `value`.
    fn of(entry: &ReduceEntry, value: Value, row: &Match) -> Self {
        let standing = entry
            .input
            .name()
            .and_then(|variable| row.standing_of(variable));
        let newer = row
            .newest()
            .filter(|newest| Some(*newest) > standing.as_ref());
        Self {
            value,
            rank: None,
            newer: newer.cloned(),
            standing,
        }
    }

    /// This input, ranked by `rank`, among inputs that stand as new as
    /// their rows: of two of one rank the newer row's is chosen.
    fn ranked(self, rank: Value) -> Self {
        let standing = match (self.standing, self.newer) {
            (Some(own), Some(newer)) => Some(own.beside(&newer)),
            // Computed in its row, and so drawn from no fact of its own.
            (None, Some(newer)) => Some(newer.computed()),
            (own, None) => own,
        };
        Self {
            value: self.value,
            rank: Some(rank),
            standing,
            newer: None,
        }
    }

    /// What the input is ranked by: its rank, or the value itself.
    fn ranks(&self) -> &Value {
        self.rank.as_ref().unwrap_or(&self.value)
    }

    /// Bind the value to `out` in `row`, a fold's, which stands as new as
    /// the row the input came from.
    fn bind(&self, out: &str, row: &mut Match) -> Result<(), EvaluationError> {
        row.bind(&Term::<Any>::var(out), self.value.clone())?;
        let standing = match (&self.standing, &self.newer) {
            (Some(own), Some(newer)) => Some(own.beside(newer)),
            // Computed in its row, and so drawn from no fact of its own.
            (None, Some(newer)) => Some(newer.clone().computed()),
            (own, None) => own.clone(),
        };
        if let Some(standing) = standing {
            row.cite_variable_standing(&Arc::from(out), standing);
        }
        Ok(())
    }
}

/// What a group keeps of the rows one entry folds.
#[derive(Default)]
struct Column {
    /// The present inputs of an entry that chooses among them.
    inputs: Vec<Input>,
    /// The present inputs of an entry that computes a value from them.
    values: Vec<Value>,
    /// For an entry ordering by a position ([`ReduceEntry::by`]), the
    /// position of each of `values`, at its index.
    positions: Vec<Value>,
    /// The newest fact a row whose input `values` holds cites: what the
    /// computed value stands as.
    newest: Option<Standing>,
    /// The newest fact cited by a row that gave no input, which a value
    /// computed from no input stands as.
    absent: Option<Standing>,
}

/// Raise `held` to the newest fact `row` cites.
fn raise_to(held: &mut Option<Standing>, row: &Match) {
    if let Some(newest) = row.newest()
        && held.as_ref().is_none_or(|held| held < newest)
    {
        *held = Some(newest.clone());
    }
}

/// Buffered per-group state: the decoded key tuple and one column per
/// reduce entry.
struct Group {
    key: Vec<Option<Value>>,
    columns: Vec<Column>,
    /// The combinations folded so far ([`Reduce::combination`]).
    folded: HashSet<Vec<u8>>,
}

/// The groups a fold has read so far, by key bytes, each with its
/// columns of present input values.
struct Table {
    group_terms: Vec<Term<Any>>,
    entries: Vec<ReduceEntry>,
    /// What tells one row from another ([`Reduce::over`]).
    over: Option<Vec<Term<Any>>>,
    /// The type each entry's inputs are chosen among through, where they
    /// are held as stored ([`Reduce::fold_held`]).
    read: Vec<Option<Type>>,
    groups: BTreeMap<Vec<u8>, Group>,
}

impl Table {
    fn new(reduce: Reduce) -> Self {
        let Reduce {
            groups,
            entries,
            over,
        } = reduce;
        Self {
            group_terms: groups.iter().map(|name| Term::var(name.as_str())).collect(),
            read: vec![None; entries.len()],
            entries,
            over,
            groups: BTreeMap::new(),
        }
    }

    /// Put a row's present inputs into its group's columns.
    fn add(&mut self, row: &Match) -> Result<(), EvaluationError> {
        let mut key = Vec::with_capacity(self.group_terms.len());
        for term in &self.group_terms {
            // Unbound propagates as UnboundVariable; Absent is a
            // legitimate key component.
            match row.lookup(term)? {
                Binding::Present(value) => key.push(Some(value)),
                Binding::Absent => key.push(None),
            }
        }
        let key_bytes = group_key(&key);
        let entries = &self.entries;
        let group = match self.groups.entry(key_bytes) {
            Entry::Vacant(vacant) => vacant.insert(Group {
                key,
                columns: entries.iter().map(|_| Column::default()).collect(),
                folded: HashSet::new(),
            }),
            // One number held as two types is one group, whose key reads
            // as the narrowest of them, whatever order its rows arrive in.
            Entry::Occupied(occupied) => {
                let group = occupied.into_mut();
                for (held, value) in group.key.iter_mut().zip(key) {
                    if let (Some(held), Some(value)) = (held, value)
                        && value.narrower(held)
                    {
                        *held = value;
                    }
                }
                group
            }
        };
        let repeated = Reduce::combination(self.over.as_deref(), row)?
            .is_some_and(|combination| !group.folded.insert(combination));
        for (column, entry) in group.columns.iter_mut().zip(entries) {
            // An input with no position has no place in the list.
            if let Some(by) = &entry.by {
                if let (Binding::Present(value), Binding::Present(position)) =
                    (row.lookup(&entry.input)?, row.lookup(by)?)
                {
                    if entry.is_selective() {
                        let input = Input::of(entry, value, row).ranked(position);
                        column.inputs.push(input);
                        continue;
                    }
                    column.positions.push(position);
                    column.values.push(value);
                    raise_to(&mut column.newest, row);
                } else {
                    raise_to(&mut column.absent, row);
                }
                continue;
            }
            match row.lookup(&entry.input)? {
                Binding::Present(value) if entry.is_selective() => {
                    column.inputs.push(Input::of(entry, value, row));
                }
                Binding::Present(value) => {
                    // A repeat adds nothing to the value, which still stands as
                    // new as it: which of the rows comes first says nothing.
                    if !(repeated && entry.weighs()) {
                        column.values.push(value);
                    }
                    raise_to(&mut column.newest, row);
                }
                Binding::Absent => raise_to(&mut column.absent, row),
            }
        }
        Ok(())
    }

    /// One row for each group, in the order of the key bytes.
    ///
    /// A group a list or a set of which would nest too deep, or be too
    /// large, is left out, and the limit joins `met`.
    fn finish(self, met: &mut LimitsMet) -> Result<Vec<Match>, EvaluationError> {
        let Self {
            group_terms,
            entries,
            read,
            groups,
            ..
        } = self;
        let mut output = Vec::with_capacity(groups.len());
        'groups: for group in groups.into_values() {
            let mut row = Match::new();
            for (term, value) in group_terms.iter().zip(group.key) {
                match value {
                    Some(value) => row.bind(term, value)?,
                    None => row.bind_absent(term)?,
                }
            }
            for ((entry, read), column) in entries.iter().zip(&read).zip(group.columns) {
                let out: Term<Any> = Term::var(entry.field.as_str());
                // A chosen value stands as the rows that hold it do
                // together; a computed one as the newest of those it was
                // computed from.
                if entry.is_selective() {
                    let chosen = match choose(entry, read.as_ref(), column.inputs)? {
                        Some(chosen) => entry.fitted(chosen)?,
                        None => None,
                    };
                    match chosen {
                        Some(chosen) => chosen.bind(&entry.field, &mut row)?,
                        None => row.bind_absent(&out)?,
                    }
                    continue;
                }
                let folded = match entry.by {
                    Some(_) => fold_positioned(entry, column.values, column.positions),
                    None => fold_values(entry, column.values),
                };
                let folded = match folded {
                    Ok(folded) => folded,
                    Err(Unfolded::Outgrown(limit)) => {
                        met.insert(limit);
                        continue 'groups;
                    }
                    Err(Unfolded::Failed(error)) => return Err(error),
                };
                match folded {
                    Some(value) => {
                        row.bind(&out, value)?;
                        if let Some(standing) = column.newest.or(column.absent) {
                            let standing = standing.computed();
                            row.cite_variable_standing(&Arc::from(entry.field.as_str()), standing);
                        }
                    }
                    None => row.bind_absent(&out)?,
                }
            }
            output.push(row);
        }
        Ok(output)
    }
}

impl Reduce {
    /// Create a reduce over the given grouping field names and
    /// entries.
    pub fn new(groups: Vec<String>, entries: Vec<ReduceEntry>) -> Self {
        Self {
            groups,
            entries,
            over: None,
        }
    }

    /// This fold over the distinct combinations of `names`, as a query of
    /// Datomic folds what it finds: rows that agree on them are one, however
    /// many ways the premises hold for it (#1716). So three items read beside
    /// two values of another relation count 3, and two inputs that are equal
    /// are summed once, unless `names` hold what tells them apart.
    pub fn over<N: AsRef<str>>(mut self, names: impl IntoIterator<Item = N>) -> Self {
        // A fold that chooses, or that takes a value once, gives the same
        // over a row and its repeats, so nothing is kept to tell them by.
        self.over = self.entries.iter().any(ReduceEntry::weighs).then(|| {
            let names = names.into_iter();
            names.map(|name| Term::var(name.as_ref())).collect()
        });
        self
    }

    /// What tells `row` from the others of its group: what it binds of `over`,
    /// or `None` where each row is one of its own. A variable the row does not
    /// bind tells nothing.
    fn combination(
        over: Option<&[Term<Any>]>,
        row: &Match,
    ) -> Result<Option<Vec<u8>>, EvaluationError> {
        let Some(over) = over else {
            return Ok(None);
        };
        let values = over
            .iter()
            .map(|term| match row.lookup(term) {
                Ok(Binding::Present(value)) => Ok(Some(value)),
                Ok(Binding::Absent) | Err(EvaluationError::UnboundVariable { .. }) => Ok(None),
                Err(error) => Err(error),
            })
            .collect::<Result<Vec<_>, EvaluationError>>()?;
        Ok(Some(group_key(&values)))
    }

    /// Consume the selection, group its rows, and fold each group
    /// into one output row.
    ///
    /// Output rows bind the grouping fields to the group key values
    /// (Present or Absent) and each reduce output field to its fold
    /// result: Absent for the identity-less folds over an all-absent
    /// column. Rows come back ordered by group key bytes, so the
    /// result is independent of input row order.
    ///
    /// A group that would fold to a value past a limit is left out, and
    /// the limit joins `met`: the caller says it of whoever asked the fold
    /// ([`crate::unmade`]).
    pub async fn fold(
        self,
        selection: impl Selection,
        met: &mut LimitsMet,
    ) -> Result<Vec<Match>, EvaluationError> {
        let mut table = Table::new(self);
        let mut selection = pin!(selection);
        while let Some(row) = selection.try_next().await? {
            table.add(&row)?;
        }
        table.finish(met)
    }

    /// [`fold`](Self::fold) of the rule by which a concept reads fields that
    /// pick, over rows holding each number as it is stored. A pick chooses by
    /// what the type `declared` for its field reads, and gives the number
    /// held, which a number written out is met by.
    pub(crate) async fn fold_held(
        self,
        selection: impl Selection,
        declared: impl Fn(&str) -> Option<Type>,
        met: &mut LimitsMet,
    ) -> Result<Vec<Match>, EvaluationError> {
        let mut table = Table::new(self);
        table.read = table
            .entries
            .iter()
            .map(|entry| declared(&entry.field))
            .collect();
        let mut selection = pin!(selection);
        while let Some(row) = selection.try_next().await? {
            table.add(&row)?;
        }
        table.finish(met)
    }

    /// [`fold`](Self::fold) over rows already in hand, without awaiting:
    /// the same grouping and the same folds, so the same rows. A group that
    /// would fold to a value past a limit is left out, and nothing says so:
    /// [`fold_rows_met`](Self::fold_rows_met) does.
    pub fn fold_rows<'r>(
        self,
        rows: impl IntoIterator<Item = &'r Match>,
    ) -> Result<Vec<Match>, EvaluationError> {
        self.fold_rows_met(rows, &mut LimitsMet::new())
    }

    /// [`fold_rows`](Self::fold_rows), where each limit a group is left out
    /// for joins `met`.
    pub fn fold_rows_met<'r>(
        self,
        rows: impl IntoIterator<Item = &'r Match>,
        met: &mut LimitsMet,
    ) -> Result<Vec<Match>, EvaluationError> {
        let mut table = Table::new(self);
        for row in rows {
            table.add(row)?;
        }
        table.finish(met)
    }
}

/// Where a value stands among those a fold prefers alike, the first of which
/// it keeps: by its DAG-CBOR bytes, where it has them.
///
/// DAG-CBOR has no integer past 64 bits, and a fact may hold one, `1.0e30`.
/// Such a number stands where the decimal of it does, which is encoded as
/// text, and just before that decimal, so nothing that has bytes moves. Two
/// values that differ have two places.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Tied {
    /// The DAG-CBOR bytes of a value, or of the decimal it stands before, and
    /// which it is: a natural, an integer, or the value the bytes are of.
    Encoded(Vec<u8>, u8),
    /// The identity ([`Value::identity_key`]) and the bytes of any other value
    /// that has no encoding.
    Held(Vec<u8>, Vec<u8>),
}

impl Tied {
    fn of(value: &Value) -> Self {
        if let Ok(bytes) = serde_ipld_dagcbor::to_vec(value) {
            return Tied::Encoded(bytes, 2);
        }
        let whole = match value {
            Value::UnsignedInt(_) => Some(0),
            Value::SignedInt(_) => Some(1),
            _ => None,
        };
        let decimal = value.number().and_then(|it| Value::decimal(it).ok());
        if let Some(whole) = whole
            && let Some(decimal) = decimal
            && let Ok(bytes) = serde_ipld_dagcbor::to_vec(&decimal)
        {
            return Tied::Encoded(bytes, whole);
        }
        Tied::Held(value.identity_key(), value.to_bytes())
    }
}

/// The bytes a group is keyed by: each component's identity
/// ([`Value::identity_key`]), so one number held as two types is one
/// group, or a marker for an absent one. Each component is written with
/// its length, so no two keys run together.
pub fn group_key(key: &[Option<Value>]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for component in key {
        match component {
            Some(value) => {
                let identity = value.identity_key();
                bytes.push(1);
                bytes.extend_from_slice(&(identity.len() as u64).to_be_bytes());
                bytes.extend_from_slice(&identity);
            }
            None => bytes.push(0),
        }
    }
    bytes
}

/// A fold failure scoped to its entry.
/// Why a group folds to no value.
#[derive(Debug)]
enum Unfolded {
    /// The value would be past this limit.
    Outgrown(ValueLimit),
    /// The fold failed.
    Failed(EvaluationError),
}

impl From<EvaluationError> for Unfolded {
    fn from(error: EvaluationError) -> Self {
        Unfolded::Failed(error)
    }
}

/// Why the values of `entry` make no list or set.
fn uncollected(entry: &ReduceEntry, error: CompositeError) -> Unfolded {
    match error {
        CompositeError::TooDeep => Unfolded::Outgrown(ValueLimit::Depth),
        CompositeError::TooLarge => Unfolded::Outgrown(ValueLimit::Size),
        error => Unfolded::Failed(fault(entry, error.to_string())),
    }
}

fn fault(entry: &ReduceEntry, reason: impl Into<String>) -> EvaluationError {
    EvaluationError::Reduce {
        field: entry.field.clone(),
        aggregator: entry.aggregator.to_string(),
        reason: reason.into(),
    }
}

/// The input a selective fold returns: the least or the greatest value
/// (`min`, `max`) or the newest (`last`). Every one falls back on the order a
/// cardinality-one read elects a cell's claims by
/// ([`Cardinality::newer`]): `last` is that order alone, and the others
/// take the newest among the values they hold equal. Among equal
/// values the one standing greatest is returned, standing as every input
/// that holds the value does together ([`Standing::raise`]): each is a
/// derivation of it, as two rules concluding it are.
///
/// Inputs held as stored are chosen among by what `read` reads them as,
/// and by what they hold where that is one number.
fn choose(
    entry: &ReduceEntry,
    read: Option<&Type>,
    mut inputs: Vec<Input>,
) -> Result<Option<Input>, EvaluationError> {
    // A fold that says what it ranks by ranks any two values.
    if matches!(entry.aggregator, Aggregator::Min | Aggregator::Max)
        && entry.listed.is_empty()
        && entry.by.is_none()
    {
        for pair in inputs.windows(2) {
            if order(
                &as_read(read, pair[0].ranks()),
                &as_read(read, pair[1].ranks()),
            )
            .is_none()
            {
                return Err(fault(
                    entry,
                    format!(
                        "cannot order {:?} against {:?}",
                        pair[0].ranks(),
                        pair[1].ranks()
                    ),
                ));
            }
        }
    }
    join_inputs(&mut inputs);
    let mut best: Option<&Input> = None;
    for candidate in &inputs {
        best = Some(match best {
            None => candidate,
            Some(incumbent) => {
                let (ours, theirs) = (
                    (candidate.ranks(), candidate.standing.as_ref()),
                    (incumbent.ranks(), incumbent.standing.as_ref()),
                );
                let ahead = prefers(entry, read, ours, theirs);
                let behind = prefers(entry, read, theirs, ours);
                // Neither is preferred: values that compare equal and
                // stand equal (`-0.0` and `0.0`). The smaller one by
                // `Tied` is kept, and of one fact in two rows the newer row, so
                // the choice is independent of row order.
                let tied = !ahead && !behind;
                if ahead
                    || (tied
                        && Tied::of(&incumbent.value)
                            .cmp(&Tied::of(&candidate.value))
                            .then_with(|| candidate.newer.cmp(&incumbent.newer))
                            .is_gt())
                {
                    candidate
                } else {
                    incumbent
                }
            }
        });
    }
    let Some(best) = best else {
        return Ok(None);
    };
    let mut chosen = best.clone();
    for input in &inputs {
        if input.newer > chosen.newer && input.value.same_number(&chosen.value) {
            chosen.newer = input.newer.clone();
        }
    }
    chosen.newer = chosen
        .newer
        .filter(|newer| Some(newer) > chosen.standing.as_ref());
    Ok(Some(chosen))
}

/// Stand each of `inputs` as all those of its value do together, so that a
/// value is ranked by the facts behind it, whichever rows hold them. Of those
/// ranked by something else, only the ones of its rank count: a row that is
/// not chosen says nothing for the value where it is. Where each stands as the
/// one claim it was drawn from, the greatest says what all of them do, and is
/// the one chosen.
fn join_inputs(inputs: &mut [Input]) {
    let apart = |input: &Input| {
        let standing = input.standing.as_ref();
        standing.is_some_and(Standing::is_drawn_apart)
    };
    if inputs.len() < 2 || !inputs.iter().any(apart) {
        return;
    }
    let key = |input: &Input| {
        let rank = input.rank.as_ref().map(Value::identity_key);
        (input.value.identity_key(), rank)
    };
    let mut together: HashMap<_, Standing> = HashMap::new();
    for input in inputs.iter() {
        if let Some(standing) = &input.standing {
            together
                .entry(key(input))
                .and_modify(|held| held.raise(standing))
                .or_insert_with(|| standing.clone());
        }
    }
    for input in inputs {
        if let Some(standing) = together.get(&key(input)) {
            input.standing = Some(standing.clone());
        }
    }
}

/// Whether a selective fold takes `candidate` over `incumbent`: as the
/// aggregate of the same name elects (see [`Selective::prefers_as`]), by the
/// value, as `read` reads it, and then by standing.
fn prefers(
    entry: &ReduceEntry,
    read: Option<&Type>,
    candidate: Contender<'_>,
    incumbent: Contender<'_>,
) -> bool {
    let aggregate = match entry.aggregator {
        Aggregator::Max => Selective::Max,
        Aggregator::Min => Selective::Min,
        Aggregator::Top => Selective::Top,
        _ => Selective::Last,
    };
    aggregate.prefers_as(&entry.listed, read, candidate, incumbent)
}

/// Fold one group's column of present inputs, each at the position
/// beside it, into the list of them in the order of their positions
/// ([`Place`]), two inputs at one position in the order of their
/// identities, and an input held at one position twice listed once, as the
/// narrowest of the types its numbers are held as. Only a `list` takes
/// positions; any other fold given them is refused.
fn fold_positioned(
    entry: &ReduceEntry,
    values: Vec<Value>,
    positions: Vec<Value>,
) -> Result<Option<Value>, Unfolded> {
    if entry.aggregator != Aggregator::List {
        return Err(fault(entry, "only a list is ordered by a position").into());
    }
    let mut placed: Vec<(Place, Vec<u8>, Value)> = positions
        .iter()
        .zip(values)
        .filter(|(_, value)| holdable(value))
        .map(|(position, value)| (Place::of(position), value.identity_key(), value))
        .collect();
    placed.sort_by(|a, b| {
        (&a.0, &a.1)
            .cmp(&(&b.0, &b.1))
            .then_with(|| by_width(&a.2, &b.2))
    });
    placed.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
    Composite::tuple(placed.into_iter().map(|(_, _, value)| value))
        .map(|tuple| Some(Value::Composite(tuple)))
        .map_err(|error| uncollected(entry, error))
}

/// Which of two values that are one comes first: the one that holds a number
/// as the narrower type ([`Value::narrower`]), and of two composites the one
/// whose first part that differs does. So which of them is kept is the same
/// whatever order they came in.
fn by_width(one: &Value, other: &Value) -> Ordering {
    match (one, other) {
        (Value::Composite(one), Value::Composite(other)) => {
            let entries = one.entries().zip(other.entries());
            let values = entries.map(|((_, one), (_, other))| (one, other));
            one.items()
                .zip(other.items())
                .chain(values)
                .map(|(one, other)| by_width(&one, &other))
                .find(|order| order.is_ne())
                .unwrap_or(Ordering::Equal)
        }
        _ => other.narrower(one).cmp(&one.narrower(other)),
    }
}

/// Where a position stands among others: by its type, numbers of every
/// type as one, and then as its values order, texts as texts and numbers
/// as numbers. A tuple stands by its parts, the first first, each as it
/// would alone, a tuple among them by its own. Every replica orders any two positions alike, and two
/// stand together exactly when they are one value
/// ([`Value::identity_key`]).
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Place {
    /// Any value but a tuple.
    One(Vec<u8>),
    /// A tuple, part by part.
    Parts(Vec<Place>),
}

impl Place {
    fn of(position: &Value) -> Self {
        match position {
            Value::Composite(parts) if parts.is_tuple() => {
                Self::Parts(parts.items().map(|part| Self::of(&part)).collect())
            }
            one => Self::One(one.identity_key()),
        }
    }
}

/// Whether a set or a list can hold `value`: every one but NaN, which no
/// writer here can commit and a peer may have stored. What is gathered leaves it
/// out and keeps every other value.
fn holdable(value: &Value) -> bool {
    !matches!(value, Value::Float(float) if float.is_nan())
}

/// Fold one group's column of present values into a computed one.
fn fold_values(entry: &ReduceEntry, values: Vec<Value>) -> Result<Option<Value>, Unfolded> {
    match entry.aggregator {
        Aggregator::Count => Ok(Some(Value::UnsignedInt(values.len() as u128))),
        Aggregator::CountDistinct => {
            let mut distinct = BTreeSet::new();
            for value in &values {
                distinct.insert(value.identity_key());
            }
            Ok(Some(Value::UnsignedInt(distinct.len() as u128)))
        }
        Aggregator::Distinct => {
            // Keyed by identity, as `count-distinct` is, so one number
            // held as two types is listed once, as its narrowest type.
            let mut distinct: BTreeMap<Vec<u8>, Value> = BTreeMap::new();
            for value in values.into_iter().filter(holdable) {
                match distinct.entry(value.identity_key()) {
                    Entry::Vacant(slot) => {
                        slot.insert(value);
                    }
                    Entry::Occupied(mut held) => {
                        if value.narrower(held.get()) {
                            held.insert(value);
                        }
                    }
                }
            }
            Composite::set(distinct.into_values())
                .map(|set| Some(Value::Composite(set)))
                .map_err(|error| uncollected(entry, error))
        }
        // A list without positions is in the order of its identities.
        Aggregator::List => {
            let mut values: Vec<(Vec<u8>, Value)> = values
                .into_iter()
                .filter(holdable)
                .map(|value| (value.identity_key(), value))
                .collect();
            values.sort_by(|a, b| a.0.cmp(&b.0));
            values.dedup_by(|a, b| a.0 == b.0);
            Composite::tuple(values.into_iter().map(|(_, value)| value))
                .map(|tuple| Some(Value::Composite(tuple)))
                .map_err(|error| uncollected(entry, error))
        }
        Aggregator::Sum => Ok(Some(fold_sum(entry, values)?)),
        Aggregator::Avg => Ok(fold_avg(entry, values)?),
        Aggregator::DecimalAvg { places, round } => {
            let values = decimal_inputs(values);
            if values.is_empty() {
                return Ok(None);
            }
            let count = dialog_number::Number::from(values.len() as u128);
            let total = decimal_sum(entry, values)?;
            let mean = total
                .decimal_divide_rounded(&count, places, round)
                .map_err(EvaluationError::from)?;
            Ok(Some(Value::decimal(mean).map_err(EvaluationError::from)?))
        }
        Aggregator::Min | Aggregator::Max | Aggregator::Last | Aggregator::Top => {
            unreachable!("a selective fold is folded by `choose`")
        }
    }
}

/// The values a decimal fold reads: a decimal past the place limit, a
/// peer's, is left out, as every decimal read leaves it out (#1159).
fn decimal_inputs(values: Vec<Value>) -> Vec<Value> {
    values
        .into_iter()
        .filter(|v| !matches!(v, Value::Decimal(n) if n.exceeds_decimal_places()))
        .collect()
}

fn decimal_sum(
    entry: &ReduceEntry,
    values: Vec<Value>,
) -> Result<dialog_number::Number, EvaluationError> {
    let mut numbers = decimal_inputs(values)
        .into_iter()
        .map(|v| {
            v.number()
                .ok_or_else(|| fault(entry, format!("non-numeric input {v:?}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    numbers.sort_unstable();
    Ok(numbers
        .into_iter()
        .try_fold(dialog_number::Number::from(0i128), |sum, n| {
            sum.decimal_add(&n)
        })?)
}

/// Checked sum: integers in `i128`, and floats, or whole numbers mixed
/// with floats, in `f64`.
/// Folds in sorted order so overflow behavior and float rounding are
/// independent of row order.
fn fold_sum(entry: &ReduceEntry, values: Vec<Value>) -> Result<Value, EvaluationError> {
    if values.iter().any(|v| matches!(v, Value::Decimal(_))) {
        return Ok(Value::decimal(decimal_sum(entry, values)?)?);
    }
    let mut integers: Vec<i128> = Vec::new();
    let mut floats: Vec<f64> = Vec::new();
    for value in values {
        match value {
            Value::UnsignedInt(value) => integers
                .push(i128::try_from(value).map_err(|_| {
                    fault(entry, format!("{value} overflows the i128 accumulator"))
                })?),
            Value::SignedInt(value) => integers.push(value),
            Value::Float(value) => floats.push(value),
            other => {
                return Err(fault(entry, format!("non-numeric input {other:?}")));
            }
        }
    }
    integers.sort_unstable();
    let mut total: i128 = 0;
    for value in integers {
        total = total
            .checked_add(value)
            .ok_or_else(|| fault(entry, "sum overflows the i128 accumulator"))?;
    }
    if floats.is_empty() {
        return Ok(if total >= 0 {
            Value::UnsignedInt(total as u128)
        } else {
            Value::SignedInt(total)
        });
    }
    // Whole numbers and floats in one group sum as floats, as formula
    // arithmetic computes them. The whole numbers sum exactly first, and
    // their total is read as the float nearest it, once: `2^53 + 1` and
    // `-(2^53)` are `1` before they meet a float. The floats sum in
    // `total_cmp` order, so the rows' order does not move the rounding.
    floats.push(total as f64);
    floats.sort_unstable_by(|a, b| a.total_cmp(b));
    Ok(Value::Float(floats.into_iter().sum()))
}

/// `f64` mean of the present numeric values; `None` (Absent) over an
/// empty column. Folds in `total_cmp` order for row-order-independent
/// rounding.
fn fold_avg(entry: &ReduceEntry, values: Vec<Value>) -> Result<Option<Value>, EvaluationError> {
    if values.is_empty() {
        return Ok(None);
    }
    let mut samples = Vec::with_capacity(values.len());
    for value in values {
        match value {
            Value::UnsignedInt(value) => samples.push(value as f64),
            Value::SignedInt(value) => samples.push(value as f64),
            Value::Float(value) => samples.push(value),
            other => {
                return Err(fault(entry, format!("non-numeric input {other:?}")));
            }
        }
    }
    samples.sort_unstable_by(|a, b| a.total_cmp(b));
    let count = samples.len() as f64;
    let total: f64 = samples.into_iter().sum();
    Ok(Some(Value::Float(total / count)))
}

/// The range-predicate ordering over data: same-variant numeric
/// comparison via [`Numeric::compare`] (no literal adaptation — fold
/// inputs are data), extended to the rest of the COMPARABLE set by
/// each variant's natural order. `None` is an incomparable pair.
fn order(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Decimal(_), _) | (_, Value::Decimal(_)) => a.cmp_number(b),
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        (Value::Symbol(a), Value::Symbol(b)) => Some(a.cmp(b)),
        (Value::Bytes(a), Value::Bytes(b)) => Some(a.cmp(b)),
        (Value::Entity(a), Value::Entity(b)) => Some(a.cmp(b)),
        _ => {
            let a = Numeric::try_from(a.clone()).ok()?;
            let b = Numeric::try_from(b.clone()).ok()?;
            a.compare(b)
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use futures_util::stream::iter;

    #[dialog_common::test]
    fn decimal_folds_keep_an_exact_sum_and_round_the_mean_once() {
        let decimal = |text: &str| Value::Decimal(text.parse().unwrap());
        let values = vec![decimal("0.1"), decimal("0.2"), decimal("0.7")];
        let entry = |apply| ReduceEntry::new("answer", apply, Term::var("amount"));
        let avg: Aggregator = serde_json::from_value(
            serde_json::json!({"decimal-avg":{"round":"nearest","places":2}}),
        )
        .unwrap();
        assert_eq!(
            fold_values(&entry(Aggregator::Sum), values.clone()).unwrap(),
            Some(decimal("1"))
        );
        assert_eq!(
            fold_values(&entry(avg), values).unwrap(),
            Some(decimal("0.33"))
        );
        assert_eq!(fold_values(&entry(avg), vec![]).unwrap(), None);
        assert!(
            serde_json::from_value::<Aggregator>(serde_json::json!({"decimal-avg":{"places":2}}))
                .is_err()
        );
    }

    /// A decimal fold leaves out a decimal past the place limit, a peer's,
    /// as every decimal read does, rather than failing the group: the sum
    /// and the mean are of the rest, and a mean of it alone is none.
    #[dialog_common::test]
    fn decimal_folds_leave_out_a_decimal_past_the_place_limit() {
        let decimal = |text: &str| Value::Decimal(text.parse().unwrap());
        let places = usize::try_from(dialog_number::MAX_DECIMAL_PLACES).unwrap() + 5;
        let past = decimal(&format!("0.4{}1", "0".repeat(places - 2)));
        let entry = |apply| ReduceEntry::new("answer", apply, Term::var("amount"));
        let avg: Aggregator = serde_json::from_value(
            serde_json::json!({"decimal-avg":{"round":"nearest","places":2}}),
        )
        .unwrap();
        let values = vec![past.clone(), decimal("0.1"), decimal("0.2")];
        assert_eq!(
            fold_values(&entry(Aggregator::Sum), values.clone()).unwrap(),
            Some(decimal("0.3"))
        );
        assert_eq!(
            fold_values(&entry(avg), values).unwrap(),
            Some(decimal("0.15"))
        );
        assert_eq!(fold_values(&entry(avg), vec![past]).unwrap(), None);
    }

    /// A number past 64 bits, which DAG-CBOR has no integer for, is picked as
    /// any other is, by `max` and by `min`, whichever row comes first and
    /// however many hold it. No two of them tie where they are not one value.
    #[dialog_common::test]
    fn it_picks_a_number_past_64_bits() -> Result<(), EvaluationError> {
        let natural = Value::UnsignedInt(10u128.pow(30));
        let next = Value::UnsignedInt(u128::from(u64::MAX) + 1);
        let below = Value::SignedInt(-i128::from(u64::MAX) - 2);
        let float = Value::Float(1e30);
        let small = Value::UnsignedInt(7);
        let pick = |aggregator, values: &[&Value]| -> Result<Value, EvaluationError> {
            let rows: Vec<Match> = values
                .iter()
                .map(|value| row(&[("x", Some((*value).clone()))]))
                .collect();
            let entry = ReduceEntry::new("answer", aggregator, Term::var("x"));
            let folded = Reduce::new(Vec::new(), vec![entry]).fold_rows(&rows)?;
            Ok(present(&folded[0], "answer"))
        };
        let half = Value::Float(0.5);
        for (large, small) in [(&natural, &small), (&next, &small), (&float, &half)] {
            for group in [
                vec![large, large],
                vec![large, large, small],
                vec![small, large, large],
            ] {
                for turned in 0..group.len() {
                    let mut group = group.clone();
                    group.rotate_left(turned);
                    let most = pick(Aggregator::Max, &group)?;
                    assert_eq!(most, *large, "{group:?}");
                }
            }
        }
        let negative = Value::SignedInt(-7);
        for group in [[&below, &below, &negative], [&negative, &below, &below]] {
            assert_eq!(pick(Aggregator::Min, &group)?, below);
        }
        // Past 64 bits a number held as two types is the narrower, whichever
        // comes first.
        for (number, text) in [
            (&next, "18446744073709551616"),
            (&natural, "1000000000000000000000000000000"),
            (&below, "-18446744073709551617"),
        ] {
            let decimal = Value::Decimal(text.parse().expect("a decimal"));
            for group in [[number, &decimal], [&decimal, number]] {
                for aggregator in [Aggregator::Max, Aggregator::Min] {
                    assert_eq!(&pick(aggregator, &group)?, number, "{group:?}");
                }
            }
        }
        let signed = Value::SignedInt(i128::from(u64::MAX) + 1);
        let decimal = Value::Decimal("18446744073709551616".parse().expect("a decimal"));
        let nan = Value::Float(f64::NAN);
        let held = Composite::tuple([natural.clone()]).expect("a tuple");
        let held = Value::Composite(held);
        let places = [
            &natural, &next, &signed, &decimal, &below, &float, &small, &nan, &held,
        ];
        assert!(Tied::of(&next) < Tied::of(&signed));
        assert!(Tied::of(&signed) < Tied::of(&decimal));
        assert!(matches!(Tied::of(&held), Tied::Encoded(_, 2)));
        for (at, a) in places.iter().enumerate() {
            for (other, b) in places.iter().enumerate() {
                let same = Tied::of(a).cmp(&Tied::of(b)).is_eq();
                assert_eq!(same, at == other, "{a:?} {b:?}");
            }
        }
        Ok(())
    }

    /// What a fold keeps of values that rank alike is what it kept before a
    /// number past 64 bits had a place: the one with the smaller DAG-CBOR
    /// bytes, whatever types the group holds, whichever row comes first.
    #[dialog_common::test]
    fn it_keeps_the_smaller_encoding_of_values_that_rank_alike() -> Result<(), EvaluationError> {
        let decimal = |text: &str| Value::Decimal(text.parse().expect("a decimal"));
        let values = [
            Value::UnsignedInt(2),
            Value::UnsignedInt(3),
            Value::SignedInt(3),
            Value::SignedInt(-3),
            Value::Float(3.0),
            Value::Float(2.5),
            Value::Float(-2.5),
            Value::Float(1e30),
            decimal("3"),
            decimal("2.5"),
            decimal("18446744073709551616"),
            Value::String("3".into()),
            Value::Bytes(vec![3]),
            Value::Boolean(true),
        ];
        let encode = |value: &Value| serde_ipld_dagcbor::to_vec(value).expect("it encodes");
        for a in &values {
            for b in &values {
                let kept = if encode(a) <= encode(b) { a } else { b };
                for aggregator in [Aggregator::Max, Aggregator::Min] {
                    let mut entry = ReduceEntry::new("answer", aggregator, Term::var("x"));
                    entry.by = Some(Term::var("by"));
                    let rows = [a, b].map(|value| {
                        row(&[
                            ("x", Some(value.clone())),
                            ("by", Some(Value::UnsignedInt(1))),
                        ])
                    });
                    let folded = Reduce::new(Vec::new(), vec![entry]).fold_rows(&rows)?;
                    assert_eq!(present(&folded[0], "answer"), *kept, "{a:?} {b:?}");
                }
            }
        }
        Ok(())
    }

    /// A selection over owned rows, in the given order.
    fn selection(rows: Vec<Match>) -> impl Selection {
        iter(rows.into_iter().map(Ok))
    }

    /// A row binding each `(name, value)` pair Present and each
    /// `(name, None)` Absent.
    fn row(bindings: &[(&str, Option<Value>)]) -> Match {
        let mut row = Match::new();
        for (name, value) in bindings {
            let term: Term<Any> = Term::var(*name);
            match value {
                Some(value) => row.bind(&term, value.clone()).unwrap(),
                None => row.bind_absent(&term).unwrap(),
            }
        }
        row
    }

    /// Find the output row whose `field` is bound to `value`.
    fn find<'a>(rows: &'a [Match], field: &str, value: &Value) -> &'a Match {
        rows.iter()
            .find(|row| {
                row.lookup(&Term::var(field))
                    .ok()
                    .and_then(|binding| binding.as_value().cloned())
                    .as_ref()
                    == Some(value)
            })
            .unwrap_or_else(|| panic!("no row with {field} = {value:?}"))
    }

    fn present(row: &Match, field: &str) -> Value {
        row.lookup(&Term::var(field)).unwrap().content().unwrap()
    }

    fn dept(name: &str) -> Value {
        Value::String(name.to_string())
    }

    /// A row that repeats a combination adds nothing to a value, which stands
    /// as new as the newest of the repeats all the same, whichever of them is
    /// read first.
    #[dialog_common::test]
    async fn it_stands_as_the_newest_of_the_rows_that_repeat() {
        use dialog_corpus::history::Edition;
        let at = |edition: u64| Standing::new(Some((Edition::new(edition), [0; 32])));
        let read = |x: u128, beside: u64| {
            let mut row = row(&[
                ("dept", Some(dept("eng"))),
                ("x", Some(Value::UnsignedInt(x))),
                ("beside", Some(Value::UnsignedInt(beside.into()))),
            ]);
            row.cite_variable_standing(&Arc::from("x"), at(1));
            row.cite_variable_standing(&Arc::from("beside"), at(beside));
            row
        };
        let rows = [read(4, 2), read(4, 7), read(4, 3), read(8, 5)];
        for (apply, value) in [
            (Aggregator::Count, Value::UnsignedInt(2)),
            (Aggregator::Sum, Value::UnsignedInt(12)),
            (Aggregator::Avg, Value::Float(6.0)),
        ] {
            for order in [[0, 1, 2, 3], [1, 0, 2, 3], [3, 2, 1, 0], [2, 3, 0, 1]] {
                let rows = order.map(|at| rows[at].clone()).to_vec();
                let entry = ReduceEntry::new("n", apply, Term::var("x"));
                let reduce = Reduce::new(vec!["dept".to_string()], vec![entry]).over(["x"]);
                let folded = reduce
                    .fold(selection(rows), &mut LimitsMet::new())
                    .await
                    .unwrap();
                let given = folded[0].lookup(&Term::<Any>::var("n")).unwrap();
                assert_eq!(
                    given,
                    Binding::Present(value.clone()),
                    "{apply:?} {order:?}"
                );
                assert_eq!(
                    folded[0].standing_of("n"),
                    Some(at(7)),
                    "{apply:?} {order:?}"
                );
            }
        }
    }

    /// Every fold stands as the newest fact that contributed to it: a
    /// computed one as the newest row whose input was there, whichever
    /// premise read that fact, and a chosen one as the row it was chosen
    /// from. A row with no input counts only where none has one.
    #[dialog_common::test]
    async fn it_stands_as_the_newest_fact_it_folded() {
        use dialog_corpus::history::Edition;
        let at = |edition: u64| Standing::new(Some((Edition::new(edition), [0; 32])));
        let read = |x: Option<u128>, own: u64, beside: u64| {
            let mut row = row(&[
                ("dept", Some(dept("eng"))),
                ("x", x.map(Value::UnsignedInt)),
                ("beside", Some(Value::Boolean(true))),
            ]);
            row.cite_variable_standing(&Arc::from("x"), at(own));
            row.cite_variable_standing(&Arc::from("beside"), at(beside));
            row
        };
        let rows = [
            read(Some(5), 1, 2),
            read(Some(9), 3, 4),
            read(Some(7), 5, 6),
            read(None, 8, 9),
        ];
        let stands = |apply: Aggregator, rows: Vec<Match>| async move {
            let entry = ReduceEntry::new("n", apply, Term::var("x"));
            let folded = Reduce::new(vec!["dept".to_string()], vec![entry])
                .fold(selection(rows), &mut LimitsMet::new())
                .await
                .unwrap();
            folded[0].standing_of("n")
        };
        for apply in [
            Aggregator::Count,
            Aggregator::CountDistinct,
            Aggregator::Sum,
            Aggregator::Avg,
        ] {
            for order in [[0, 1, 2, 3], [3, 2, 1, 0]] {
                let rows = order.map(|at| rows[at].clone()).to_vec();
                assert_eq!(stands(apply, rows).await, Some(at(6)), "{apply:?}");
            }
        }
        for (apply, own, beside) in [
            (Aggregator::Min, 1, 2),
            (Aggregator::Max, 3, 4),
            (Aggregator::Last, 5, 6),
        ] {
            let chosen = at(own).beside(&at(beside));
            assert_eq!(
                stands(apply, rows.to_vec()).await,
                Some(chosen),
                "{apply:?}"
            );
        }
        let none = vec![rows[3].clone()];
        assert_eq!(stands(Aggregator::Count, none).await, Some(at(9)));
    }

    /// A value several rows hold is ranked by the facts behind all of them,
    /// and stands as they do together: `7` is drawn from a newer fact than
    /// `8`, though the row of it that cites the newest is not. A fact behind
    /// the other value does not count.
    #[dialog_common::test]
    async fn it_ranks_a_value_by_every_row_that_holds_it() {
        use dialog_corpus::history::Edition;
        let at = |edition: u64| Standing::new(Some((Edition::new(edition), [0; 32])));
        let read = |x: u128, standing: Standing| {
            let mut row = row(&[
                ("dept", Some(dept("eng"))),
                ("x", Some(Value::UnsignedInt(x))),
            ]);
            row.cite_variable_standing(&Arc::from("x"), standing);
            row
        };
        let rows = [
            read(7, at(1).beside(&at(9))),
            read(8, at(4).beside(&at(9))),
            read(7, at(5)),
        ];
        for order in [[0, 1, 2], [2, 1, 0], [1, 0, 2]] {
            for (apply, value, stands) in [
                (Aggregator::Last, 7, at(5).beside(&at(9))),
                (Aggregator::Min, 7, at(5).beside(&at(9))),
                (Aggregator::Max, 8, at(4).beside(&at(9))),
            ] {
                let entry = ReduceEntry::new("n", apply, Term::var("x"));
                let rows = order.map(|at| rows[at].clone()).to_vec();
                let folded = Reduce::new(vec!["dept".to_string()], vec![entry])
                    .fold(selection(rows), &mut LimitsMet::new())
                    .await
                    .unwrap();
                assert_eq!(present(&folded[0], "n"), Value::UnsignedInt(value));
                assert_eq!(folded[0].standing_of("n"), Some(stands), "{apply:?}");
            }
        }
    }

    /// So is a value picked by a rank, among the rows of its rank: the newest
    /// row of `7` is of a lower one and does not count.
    #[dialog_common::test]
    async fn it_ranks_a_value_picked_by_a_rank_by_the_rows_of_that_rank() {
        use dialog_corpus::history::Edition;
        let at = |edition: u64| Standing::new(Some((Edition::new(edition), [0; 32])));
        let read = |x: u128, rank: u128, standing: Standing| {
            let mut row = row(&[
                ("dept", Some(dept("eng"))),
                ("x", Some(Value::UnsignedInt(x))),
                ("rank", Some(Value::UnsignedInt(rank))),
            ]);
            row.cite_variable_standing(&Arc::from("x"), standing);
            row
        };
        let both = [
            read(7, 2, at(1).beside(&at(9))),
            read(8, 2, at(4).beside(&at(9))),
            read(7, 2, at(5)),
        ];
        let lower = [
            read(7, 1, at(9)),
            read(8, 2, at(4).beside(&at(5))),
            read(7, 2, at(1).beside(&at(5))),
        ];
        for (rows, value, stands) in [
            (both, 7, at(5).beside(&at(9))),
            (lower, 8, at(4).beside(&at(5))),
        ] {
            for order in [[0, 1, 2], [2, 1, 0], [1, 0, 2]] {
                let mut entry = ReduceEntry::new("n", Aggregator::Max, Term::var("x"));
                entry.by = Some(Term::var("rank"));
                let rows = order.map(|at| rows[at].clone()).to_vec();
                let folded = Reduce::new(vec!["dept".to_string()], vec![entry])
                    .fold(selection(rows), &mut LimitsMet::new())
                    .await
                    .unwrap();
                assert_eq!(present(&folded[0], "n"), Value::UnsignedInt(value));
                assert_eq!(folded[0].standing_of("n"), Some(stands.clone()));
            }
        }
    }

    /// One number held as two types is one distinct value, and one
    /// group, whatever order its rows arrive in; the group's key reads
    /// as the narrowest type, the natural.
    #[dialog_common::test]
    async fn it_counts_and_groups_one_number_of_two_types_as_one() {
        for (first, second) in [
            (Value::UnsignedInt(3), Value::Float(3.0)),
            (Value::Float(3.0), Value::UnsignedInt(3)),
        ] {
            let distinct = Reduce::new(
                vec!["dept".to_string()],
                vec![ReduceEntry::new(
                    "n",
                    Aggregator::CountDistinct,
                    Term::var("x"),
                )],
            );
            let rows = distinct
                .fold(
                    selection(vec![
                        row(&[("dept", Some(dept("eng"))), ("x", Some(first.clone()))]),
                        row(&[("dept", Some(dept("eng"))), ("x", Some(second.clone()))]),
                    ]),
                    &mut LimitsMet::new(),
                )
                .await
                .unwrap();
            assert_eq!(
                present(&rows[0], "n"),
                Value::UnsignedInt(1),
                "{first:?} first"
            );

            let grouped = Reduce::new(
                vec!["g".to_string()],
                vec![ReduceEntry::new("n", Aggregator::Count, Term::var("x"))],
            );
            let rows = grouped
                .fold(
                    selection(vec![
                        row(&[("g", Some(first.clone())), ("x", Some(dept("a")))]),
                        row(&[("g", Some(second.clone())), ("x", Some(dept("b")))]),
                    ]),
                    &mut LimitsMet::new(),
                )
                .await
                .unwrap();
            assert_eq!(rows.len(), 1, "{first:?} first: one group");
            assert_eq!(
                present(&rows[0], "g"),
                Value::UnsignedInt(3),
                "{first:?} first"
            );
            assert_eq!(
                present(&rows[0], "n"),
                Value::UnsignedInt(2),
                "{first:?} first"
            );
        }
    }

    #[dialog_common::test]
    async fn it_groups_and_folds_multiple_entries() {
        let reduce = Reduce::new(
            vec!["dept".to_string()],
            vec![
                ReduceEntry::new("total", Aggregator::Sum, Term::var("salary")),
                ReduceEntry::new("n", Aggregator::Count, Term::var("salary")),
            ],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[
                        ("dept", Some(dept("eng"))),
                        ("salary", Some(Value::UnsignedInt(10))),
                    ]),
                    row(&[
                        ("dept", Some(dept("eng"))),
                        ("salary", Some(Value::UnsignedInt(20))),
                    ]),
                    row(&[
                        ("dept", Some(dept("ops"))),
                        ("salary", Some(Value::UnsignedInt(5))),
                    ]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();

        assert_eq!(rows.len(), 2);
        let eng = find(&rows, "dept", &dept("eng"));
        assert_eq!(present(eng, "total"), Value::UnsignedInt(30));
        assert_eq!(present(eng, "n"), Value::UnsignedInt(2));
        let ops = find(&rows, "dept", &dept("ops"));
        assert_eq!(present(ops, "total"), Value::UnsignedInt(5));
        assert_eq!(present(ops, "n"), Value::UnsignedInt(1));
    }

    #[dialog_common::test]
    async fn it_skips_absent_inputs() {
        let reduce = Reduce::new(
            vec!["dept".to_string()],
            vec![
                ReduceEntry::new("total", Aggregator::Sum, Term::var("salary")),
                ReduceEntry::new("n", Aggregator::Count, Term::var("salary")),
            ],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[
                        ("dept", Some(dept("eng"))),
                        ("salary", Some(Value::UnsignedInt(10))),
                    ]),
                    row(&[("dept", Some(dept("eng"))), ("salary", None)]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(present(&rows[0], "total"), Value::UnsignedInt(10));
        assert_eq!(present(&rows[0], "n"), Value::UnsignedInt(1));
    }

    /// An Absent grouping binding is a legitimate group-key value,
    /// distinct from every present value.
    #[dialog_common::test]
    async fn it_groups_absent_keys_together_and_apart_from_present() {
        let reduce = Reduce::new(
            vec!["dept".to_string()],
            vec![ReduceEntry::new("n", Aggregator::Count, Term::var("x"))],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[
                        ("dept", Some(dept("eng"))),
                        ("x", Some(Value::UnsignedInt(1))),
                    ]),
                    row(&[("dept", None), ("x", Some(Value::UnsignedInt(2)))]),
                    row(&[("dept", None), ("x", Some(Value::UnsignedInt(3)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();

        assert_eq!(rows.len(), 2);
        let absent_group = rows
            .iter()
            .find(|row| row.lookup(&Term::var("dept")).unwrap() == Binding::Absent)
            .expect("the Absent-keyed group exists");
        assert_eq!(present(absent_group, "n"), Value::UnsignedInt(2));
        let eng = find(&rows, "dept", &dept("eng"));
        assert_eq!(present(eng, "n"), Value::UnsignedInt(1));
    }

    /// All-absent group: `count`/`sum` produce their identities,
    /// `min`/`avg` bind the output field Absent.
    #[dialog_common::test]
    async fn it_folds_the_all_absent_group() {
        let reduce = Reduce::new(
            vec!["dept".to_string()],
            vec![
                ReduceEntry::new("n", Aggregator::Count, Term::var("salary")),
                ReduceEntry::new("total", Aggregator::Sum, Term::var("salary")),
                ReduceEntry::new("least", Aggregator::Min, Term::var("salary")),
                ReduceEntry::new("mean", Aggregator::Avg, Term::var("salary")),
            ],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("dept", Some(dept("eng"))), ("salary", None)]),
                    row(&[("dept", Some(dept("eng"))), ("salary", None)]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();

        assert_eq!(rows.len(), 1);
        assert_eq!(present(&rows[0], "n"), Value::UnsignedInt(0));
        assert_eq!(present(&rows[0], "total"), Value::UnsignedInt(0));
        assert_eq!(
            rows[0].lookup(&Term::var("least")).unwrap(),
            Binding::Absent
        );
        assert_eq!(rows[0].lookup(&Term::var("mean")).unwrap(), Binding::Absent);
    }

    /// A grouping field no premise touched is an evaluation error,
    /// distinct from Absent.
    #[dialog_common::test]
    async fn it_errors_on_unbound_grouping_field() {
        let reduce = Reduce::new(
            vec!["dept".to_string()],
            vec![ReduceEntry::new("n", Aggregator::Count, Term::var("x"))],
        );
        let result = reduce
            .fold(
                selection(vec![row(&[("x", Some(Value::UnsignedInt(1)))])]),
                &mut LimitsMet::new(),
            )
            .await;
        match result {
            Err(EvaluationError::UnboundVariable { variable_name }) => {
                assert_eq!(variable_name, "dept");
            }
            other => panic!("expected UnboundVariable, got {other:?}"),
        }
    }

    #[dialog_common::test]
    async fn it_errors_loudly_on_sum_overflow() {
        // An unsigned input beyond i128::MAX cannot enter the
        // accumulator.
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("total", Aggregator::Sum, Term::var("x"))],
        );
        let result = reduce
            .fold(
                selection(vec![row(&[("x", Some(Value::UnsignedInt(u128::MAX)))])]),
                &mut LimitsMet::new(),
            )
            .await;
        assert!(
            matches!(result, Err(EvaluationError::Reduce { .. })),
            "u128::MAX must overflow the accumulator, got {result:?}"
        );

        // A running total past i128::MAX overflows.
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("total", Aggregator::Sum, Term::var("x"))],
        );
        let result = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::SignedInt(i128::MAX)))]),
                    row(&[("x", Some(Value::SignedInt(1)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await;
        assert!(
            matches!(result, Err(EvaluationError::Reduce { .. })),
            "i128::MAX + 1 must overflow, got {result:?}"
        );
    }

    /// Both integer variants share the i128 accumulator; the result
    /// takes the narrowest fitting variant.
    #[dialog_common::test]
    async fn it_sums_signed_and_unsigned_in_one_band() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("total", Aggregator::Sum, Term::var("x"))],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::SignedInt(-3)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(present(&rows[0], "total"), Value::SignedInt(-2));

        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("total", Aggregator::Sum, Term::var("x"))],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::SignedInt(2)))]),
                    row(&[("x", Some(Value::SignedInt(3)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            present(&rows[0], "total"),
            Value::UnsignedInt(5),
            "a non-negative sum narrows to UnsignedInt"
        );
    }

    /// Integer and float inputs in one group sum as floats, as formula
    /// arithmetic computes a whole number and a float.
    #[dialog_common::test]
    async fn it_sums_mixed_integer_and_float_inputs_as_a_float() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("total", Aggregator::Sum, Term::var("x"))],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::Float(1.5)))]),
                    row(&[("x", Some(Value::SignedInt(-3)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(present(&rows[0], "total"), Value::Float(-0.5));
    }

    /// The whole numbers of a mixed group sum exactly before their total
    /// meets the floats: `2^53 + 1` and `-(2^53)` are `1`, and `1` plus
    /// `0.5` is `1.5`. Read as floats one by one, `2^53 + 1` is `2^53`
    /// and the sum is `0.5`.
    #[dialog_common::test]
    async fn it_sums_the_whole_numbers_of_a_mixed_group_exactly() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("total", Aggregator::Sum, Term::var("x"))],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt((1 << 53) + 1)))]),
                    row(&[("x", Some(Value::SignedInt(-(1 << 53))))]),
                    row(&[("x", Some(Value::Float(0.5)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(present(&rows[0], "total"), Value::Float(1.5));
    }

    /// A mixed group whose whole numbers overflow the exact total fails
    /// as a group of whole numbers alone does, rather than summing them
    /// as floats.
    #[dialog_common::test]
    async fn it_errors_on_a_mixed_group_whose_whole_numbers_overflow() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("total", Aggregator::Sum, Term::var("x"))],
        );
        let result = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(i128::MAX as u128)))]),
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::Float(0.5)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await;
        assert!(
            matches!(result, Err(EvaluationError::Reduce { .. })),
            "the whole numbers overflow the exact total, got {result:?}"
        );
    }

    /// A NaN a peer stored is left out of the set and the list it is gathered
    /// into, by its position too, and the values beside it are kept.
    #[dialog_common::test]
    async fn it_gathers_every_value_beside_a_nan() {
        for (aggregator, positioned) in [
            (Aggregator::Distinct, false),
            (Aggregator::List, false),
            (Aggregator::List, true),
        ] {
            let entry = ReduceEntry::new("held", aggregator, Term::var("x"));
            let values = vec![Value::Float(0.5), Value::Float(f64::NAN), Value::Float(1.5)];
            let positions = vec![1u128, 2, 3]
                .into_iter()
                .map(Value::UnsignedInt)
                .collect();
            let held = match positioned {
                true => fold_positioned(&entry, values, positions),
                false => fold_values(&entry, values),
            };
            let Some(Value::Composite(held)) = held.unwrap() else {
                panic!("{aggregator}: nothing is gathered");
            };
            let held: Vec<Value> = held.items().collect();
            assert_eq!(held, [Value::Float(0.5), Value::Float(1.5)], "{aggregator}");
        }
    }

    /// count-distinct dedups by dag-cbor bytes: equal values collapse,
    /// same-lexeme values of different types stay distinct.
    #[dialog_common::test]
    async fn it_counts_distinct_values_by_bytes() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new(
                "kinds",
                Aggregator::CountDistinct,
                Term::var("x"),
            )],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::String("1".to_string())))]),
                    row(&[("x", None)]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(present(&rows[0], "kinds"), Value::UnsignedInt(2));
    }

    /// Groups arise from rows: no rows, no groups — even with no
    /// grouping fields.
    #[dialog_common::test]
    async fn it_yields_no_rows_for_an_empty_stream() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("n", Aggregator::Count, Term::var("x"))],
        );
        let rows = reduce
            .fold(selection(vec![]), &mut LimitsMet::new())
            .await
            .unwrap();
        assert!(rows.is_empty());
    }

    /// No grouping fields = one global group over all rows.
    #[dialog_common::test]
    async fn it_folds_one_global_group_without_grouping_fields() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("total", Aggregator::Sum, Term::var("x"))],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::UnsignedInt(2)))]),
                    row(&[("x", Some(Value::UnsignedInt(3)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(present(&rows[0], "total"), Value::UnsignedInt(6));
    }

    /// The output — including float accumulation — is identical for
    /// every permutation of the input rows.
    #[dialog_common::test]
    async fn it_is_deterministic_across_permutations() {
        let base = [
            row(&[("dept", Some(dept("eng"))), ("x", Some(Value::Float(1e16)))]),
            row(&[("dept", Some(dept("eng"))), ("x", Some(Value::Float(1.0)))]),
            row(&[
                ("dept", Some(dept("eng"))),
                ("x", Some(Value::Float(-1e16))),
            ]),
            row(&[("dept", Some(dept("ops"))), ("x", Some(Value::Float(0.1)))]),
            row(&[("dept", Some(dept("ops"))), ("x", Some(Value::Float(0.2)))]),
        ];
        let entries = || {
            vec![
                ReduceEntry::new("total", Aggregator::Sum, Term::var("x")),
                ReduceEntry::new("mean", Aggregator::Avg, Term::var("x")),
                ReduceEntry::new("least", Aggregator::Min, Term::var("x")),
                ReduceEntry::new("greatest", Aggregator::Max, Term::var("x")),
                ReduceEntry::new("n", Aggregator::Count, Term::var("x")),
                ReduceEntry::new("kinds", Aggregator::CountDistinct, Term::var("x")),
            ]
        };

        let mut outputs = Vec::new();
        for permutation in [[0, 1, 2, 3, 4], [4, 3, 2, 1, 0], [2, 0, 4, 1, 3]] {
            let rows = permutation
                .into_iter()
                .map(|index: usize| base[index].clone())
                .collect();
            let reduce = Reduce::new(vec!["dept".to_string()], entries());
            outputs.push(
                reduce
                    .fold(selection(rows), &mut LimitsMet::new())
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(outputs[0], outputs[1]);
        assert_eq!(outputs[0], outputs[2]);
    }

    /// `distinct` folds a group to the set of its present values, a
    /// composite set, each value once, whatever order the rows came in;
    /// a group whose inputs are all absent folds to the empty set.
    #[dialog_common::test]
    async fn it_folds_a_group_to_the_set_of_its_values() {
        let base = [
            row(&[("dept", Some(dept("eng"))), ("x", Some(dept("b")))]),
            row(&[("dept", Some(dept("eng"))), ("x", Some(dept("a")))]),
            row(&[("dept", Some(dept("eng"))), ("x", Some(dept("b")))]),
            row(&[("dept", Some(dept("ops"))), ("x", None)]),
        ];
        let mut outputs = Vec::new();
        for permutation in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2]] {
            let rows = permutation
                .into_iter()
                .map(|index: usize| base[index].clone())
                .collect();
            let reduce = Reduce::new(
                vec!["dept".to_string()],
                vec![ReduceEntry::new(
                    "values",
                    Aggregator::Distinct,
                    Term::var("x"),
                )],
            );
            outputs.push(
                reduce
                    .fold(selection(rows), &mut LimitsMet::new())
                    .await
                    .unwrap(),
            );
        }
        assert_eq!(outputs[0], outputs[1]);
        assert_eq!(outputs[0], outputs[2]);
        let eng = find(&outputs[0], "dept", &dept("eng"));
        assert_eq!(
            present(eng, "values"),
            Value::Composite(Composite::set([dept("b"), dept("a")]).unwrap())
        );
        let ops = find(&outputs[0], "dept", &dept("ops"));
        assert_eq!(
            present(ops, "values"),
            Value::Composite(Composite::set([]).unwrap())
        );
    }

    /// `distinct` holds one number held as two types once, as its
    /// narrowest type, as `count-distinct` counts it once, whatever order
    /// the rows came in; numbers are kept in numeric order.
    #[dialog_common::test]
    async fn it_lists_one_number_held_as_two_types_once() {
        let base = [
            row(&[("dept", Some(dept("eng"))), ("x", Some(Value::Float(3.0)))]),
            row(&[
                ("dept", Some(dept("eng"))),
                ("x", Some(Value::UnsignedInt(3))),
            ]),
            row(&[
                ("dept", Some(dept("eng"))),
                ("x", Some(Value::SignedInt(-1))),
            ]),
            row(&[("dept", Some(dept("eng"))), ("x", Some(Value::Float(-1.0)))]),
            row(&[("dept", Some(dept("eng"))), ("x", Some(Value::Float(2.5)))]),
        ];
        for permutation in [[0, 1, 2, 3, 4], [4, 3, 2, 1, 0], [1, 3, 0, 4, 2]] {
            let rows = permutation
                .into_iter()
                .map(|index: usize| base[index].clone())
                .collect();
            let reduce = Reduce::new(
                vec!["dept".to_string()],
                vec![
                    ReduceEntry::new("values", Aggregator::Distinct, Term::var("x")),
                    ReduceEntry::new("count", Aggregator::CountDistinct, Term::var("x")),
                ],
            );
            let output = reduce
                .fold(selection(rows), &mut LimitsMet::new())
                .await
                .unwrap();
            let eng = find(&output, "dept", &dept("eng"));
            assert_eq!(
                present(eng, "values"),
                Value::Composite(
                    Composite::set([
                        Value::SignedInt(-1),
                        Value::Float(2.5),
                        Value::UnsignedInt(3),
                    ])
                    .unwrap()
                )
            );
            assert_eq!(present(eng, "count"), Value::UnsignedInt(3));
        }
    }

    /// A fold over a group whose inputs are all absent is present exactly
    /// when its aggregator has an identity.
    #[dialog_common::test]
    async fn it_gives_a_value_over_no_inputs_exactly_where_it_has_an_identity() {
        for aggregator in [
            Aggregator::Count,
            Aggregator::CountDistinct,
            Aggregator::Sum,
            Aggregator::Distinct,
            Aggregator::Min,
            Aggregator::Max,
            Aggregator::Avg,
        ] {
            let reduce = Reduce::new(
                vec!["dept".to_string()],
                vec![ReduceEntry::new("out", aggregator, Term::var("x"))],
            );
            let rows = reduce
                .fold(
                    selection(vec![row(&[("dept", Some(dept("ops"))), ("x", None)])]),
                    &mut LimitsMet::new(),
                )
                .await
                .unwrap();
            let folded = rows[0].lookup(&Term::<Any>::var("out")).unwrap();
            assert_eq!(
                matches!(folded, Binding::Present(_)),
                aggregator.has_identity(),
                "{aggregator}: {folded:?}"
            );
        }
        assert!(!Aggregator::Last.has_identity());
        assert!(!Aggregator::Top.has_identity());
    }

    /// `distinct` takes any present value and gives a list that is never
    /// absent; a deduction stores it as a write's fold, so it reads back.
    #[dialog_common::test]
    fn it_types_distinct_as_a_list_a_stored_fold_reads_back() {
        assert_eq!(
            Aggregator::Distinct.input_requirement(),
            Type::from(Primitive::ALL)
        );
        assert_eq!(
            Aggregator::Distinct.output_type(&Type::from(ValueType::String).optional()),
            Some(Type::from(ValueType::List))
        );
        assert_eq!(Aggregator::Distinct.to_string(), "distinct");
        // A deduction stores it as a write's fold, and reads it back.
        assert_eq!(
            serde_json::from_value::<Aggregator>(serde_json::json!("distinct")).ok(),
            Some(Aggregator::Distinct)
        );
    }

    /// A row listed once at one position, though a number in it is held as two
    /// types, holds it as the narrowest, whichever came first.
    #[dialog_common::test]
    fn it_lists_a_row_with_the_narrowest_of_one_number() {
        let entry = ReduceEntry::new("answer", Aggregator::List, Term::var("row"));
        let tuple = |parts: Vec<Value>| Value::Composite(Composite::tuple(parts).unwrap());
        let record = |value: Value| {
            let entries = [(Value::String("x".into()), value)];
            Value::Composite(Composite::map(entries).unwrap())
        };
        let position = tuple(vec![Value::UnsignedInt(3)]);
        for shape in
            [&|value| value, &|value| tuple(vec![value]), &record] as [&dyn Fn(Value) -> Value; 3]
        {
            let (natural, float) = (shape(Value::UnsignedInt(3)), shape(Value::Float(3.0)));
            for values in [
                vec![natural.clone(), float.clone()],
                vec![float.clone(), natural.clone()],
            ] {
                let folded = fold_positioned(&entry, values, vec![position.clone(); 2]).unwrap();
                let Some(Value::Composite(rows)) = folded else {
                    panic!("a list");
                };
                let rows: Vec<Value> = rows.items().collect();
                assert_eq!(rows.len(), 1, "{rows:?}");
                assert_eq!(format!("{:?}", rows[0]), format!("{natural:?}"));
            }
        }
    }

    /// Positions that are tuples order part by part, each as its values do:
    /// a text by its letters and not its length, a number by its size
    /// whatever type holds it, and a part that is no value at all, no bytes,
    /// before any other.
    #[dialog_common::test]
    fn it_orders_tuple_positions_by_their_parts() {
        let text = |text: &str| Value::String(text.into());
        let tuple = |parts: Vec<Value>| Value::Composite(Composite::tuple(parts).unwrap());
        let entry = ReduceEntry::new("answer", Aggregator::List, Term::var("row"));
        let orders = |parts: Vec<Value>| {
            for reversed in [false, true] {
                let mut positions: Vec<Value> = parts
                    .iter()
                    .flat_map(|part| ["a", "b"].map(|then| tuple(vec![part.clone(), text(then)])))
                    .collect();
                let expected = tuple(positions.clone());
                if reversed {
                    positions.reverse();
                }
                let folded = fold_positioned(&entry, positions.clone(), positions).unwrap();
                assert_eq!(folded, Some(expected));
            }
        };
        orders(vec![text("Air"), text("Eggs"), text("Ice"), text("Milk")]);
        orders(vec![
            Value::SignedInt(-4),
            Value::UnsignedInt(0),
            Value::Float(2.5),
            Value::UnsignedInt(3),
            Value::UnsignedInt(12),
        ]);
        orders(vec![
            Value::Bytes(Vec::new()),
            text(""),
            text("a"),
            Value::Float(1.0),
        ]);
        // A tuple among the parts stands by its own.
        orders(vec![
            tuple(vec![Value::UnsignedInt(1), text("Eggs")]),
            tuple(vec![Value::UnsignedInt(2), text("Air")]),
            tuple(vec![Value::UnsignedInt(12), text("A")]),
        ]);
    }

    /// min/max order through the range-predicate machinery for
    /// numerics and through natural order for strings.
    #[dialog_common::test]
    async fn it_orders_min_max_via_the_compare_machinery() {
        let reduce = Reduce::new(
            vec![],
            vec![
                ReduceEntry::new("least", Aggregator::Min, Term::var("x")),
                ReduceEntry::new("greatest", Aggregator::Max, Term::var("x")),
            ],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(3)))]),
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::UnsignedInt(2)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(present(&rows[0], "least"), Value::UnsignedInt(1));
        assert_eq!(present(&rows[0], "greatest"), Value::UnsignedInt(3));

        let reduce = Reduce::new(
            vec![],
            vec![
                ReduceEntry::new("least", Aggregator::Min, Term::var("x")),
                ReduceEntry::new("greatest", Aggregator::Max, Term::var("x")),
            ],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::String("pear".to_string())))]),
                    row(&[("x", Some(Value::String("apple".to_string())))]),
                    row(&[("x", Some(Value::String("quince".to_string())))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            present(&rows[0], "least"),
            Value::String("apple".to_string())
        );
        assert_eq!(
            present(&rows[0], "greatest"),
            Value::String("quince".to_string())
        );
    }

    /// An incomparable pair inside a group is a loud error — the A1
    /// runtime backstop for what A2 makes unconstructable.
    #[dialog_common::test]
    async fn it_errors_on_incomparable_min_inputs() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("least", Aggregator::Min, Term::var("x"))],
        );
        let result = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::String("a".to_string())))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await;
        assert!(
            matches!(result, Err(EvaluationError::Reduce { .. })),
            "string vs integer must error, got {result:?}"
        );

        // Mixed integer variants are incomparable data, exactly like
        // the range predicates.
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("least", Aggregator::Min, Term::var("x"))],
        );
        let result = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::SignedInt(-1)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await;
        assert!(
            matches!(result, Err(EvaluationError::Reduce { .. })),
            "unsigned vs signed data must error, got {result:?}"
        );
    }

    #[dialog_common::test]
    async fn it_averages_to_float() {
        let reduce = Reduce::new(
            vec![],
            vec![ReduceEntry::new("mean", Aggregator::Avg, Term::var("x"))],
        );
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[("x", Some(Value::UnsignedInt(1)))]),
                    row(&[("x", Some(Value::UnsignedInt(2)))]),
                    row(&[("x", Some(Value::UnsignedInt(6)))]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();
        assert_eq!(present(&rows[0], "mean"), Value::Float(3.0));
    }

    fn typed(vt: ValueType) -> Type {
        Type::from(vt)
    }

    /// The integer band `sum` produces: `UnsignedInt|SignedInt`.
    fn int_band() -> Type {
        Type::from(
            Primitive::singleton(ValueType::UnsignedInt)
                .union(Primitive::singleton(ValueType::SignedInt)),
        )
    }

    /// Constructing an entry whose input type cannot feed its
    /// aggregator fails at construction with the typed error, per
    /// aggregator: `sum`/`avg` reject non-numeric input, `min`/`max`
    /// reject non-comparable input, and even `count` rejects a
    /// `Nothing`-only input (never present, so nothing to count).
    #[dialog_common::test]
    fn it_rejects_incompatible_inputs_at_construction() {
        let rejected = [
            (Aggregator::Sum, typed(ValueType::String)),
            (Aggregator::Avg, typed(ValueType::String)),
            (Aggregator::Sum, typed(ValueType::Boolean)),
            (Aggregator::Min, typed(ValueType::Boolean)),
            (Aggregator::Max, typed(ValueType::Record)),
            (Aggregator::Count, Type::nothing()),
            (Aggregator::CountDistinct, Type::nothing()),
        ];
        for (aggregator, input_type) in rejected {
            let result = ReduceEntry::try_new("out", aggregator, Term::var("x"), &input_type);
            match result {
                Err(TypeError::ReduceInput {
                    field,
                    aggregator: reported,
                    required,
                    actual,
                }) => {
                    assert_eq!(field, "out");
                    assert_eq!(reported, aggregator);
                    assert_eq!(*required, aggregator.input_requirement());
                    assert_eq!(*actual, input_type);
                }
                other => panic!("{aggregator} over {input_type} must fail, got {other:?}"),
            }
        }
    }

    /// `count`/`count-distinct` accept anything present, including
    /// non-comparable, non-numeric shapes.
    #[dialog_common::test]
    fn it_accepts_any_present_input_for_count() {
        for aggregator in [Aggregator::Count, Aggregator::CountDistinct] {
            for input_type in [
                typed(ValueType::String),
                typed(ValueType::Boolean),
                typed(ValueType::Record),
                typed(ValueType::Record).optional(),
            ] {
                assert!(
                    ReduceEntry::try_new("n", aggregator, Term::var("x"), &input_type).is_ok(),
                    "{aggregator} over {input_type} must construct"
                );
            }
        }
    }

    /// `count`/`count-distinct` produce `UnsignedInt` and — because
    /// the identity 0 exists — a *required* output even over an
    /// optional input.
    #[dialog_common::test]
    fn it_types_count_output_as_required_unsigned() {
        for aggregator in [Aggregator::Count, Aggregator::CountDistinct] {
            for input_type in [
                typed(ValueType::String),
                typed(ValueType::String).optional(),
            ] {
                let output = aggregator.output_type(&input_type).unwrap();
                assert_eq!(output, typed(ValueType::UnsignedInt));
                assert!(!output.is_optional(), "count has an identity");
            }
        }
    }

    /// `sum` keeps the input's numeric band: naturals sum to a
    /// natural, an input that may be negative admits the whole integer
    /// band (the accumulator narrows per group), floats stay `Float`,
    /// and — identity 0 — the output is required even over an optional
    /// input.
    #[dialog_common::test]
    fn it_types_sum_output_by_numeric_band() {
        for input_type in [
            typed(ValueType::UnsignedInt),
            typed(ValueType::UnsignedInt).optional(),
        ] {
            let output = Aggregator::Sum.output_type(&input_type).unwrap();
            assert_eq!(
                output,
                typed(ValueType::UnsignedInt),
                "naturals sum to a natural"
            );
            assert!(!output.is_optional(), "sum has an identity");
        }
        for input_type in [typed(ValueType::SignedInt), int_band()] {
            let output = Aggregator::Sum.output_type(&input_type).unwrap();
            assert_eq!(output, int_band(), "integer input sums to the integer band");
            assert!(!output.is_optional(), "sum has an identity");
        }

        let output = Aggregator::Sum
            .output_type(&typed(ValueType::Float).optional())
            .unwrap();
        assert_eq!(output, typed(ValueType::Float), "float input sums to Float");

        let numeric = Type::from(Primitive::NUMERIC);
        let output = Aggregator::Sum.output_type(&numeric).unwrap();
        assert_eq!(
            output, numeric,
            "the full numeric band sums to the full numeric band"
        );
    }

    /// `min`/`max` produce the input type itself and `avg` produces
    /// `Float`; none has an identity, so optionality propagates:
    /// optional input, optional output — required input, required
    /// output. This propagation is what routes the A3 head check
    /// through the existing `RequiredHeadFromOptional` rule.
    #[dialog_common::test]
    fn it_propagates_optionality_for_identityless_folds() {
        for aggregator in [Aggregator::Min, Aggregator::Max] {
            let output = aggregator.output_type(&typed(ValueType::String)).unwrap();
            assert_eq!(output, typed(ValueType::String));
            assert!(!output.is_optional(), "required input, required output");

            let output = aggregator
                .output_type(&typed(ValueType::Float).optional())
                .unwrap();
            assert_eq!(output, typed(ValueType::Float).optional());
            assert!(output.is_optional(), "optional input, optional output");
        }

        let output = Aggregator::Avg
            .output_type(&typed(ValueType::UnsignedInt))
            .unwrap();
        assert_eq!(output, typed(ValueType::Float));
        let output = Aggregator::Avg
            .output_type(&typed(ValueType::UnsignedInt).optional())
            .unwrap();
        assert_eq!(output, typed(ValueType::Float).optional());
    }

    /// `min`/`max` consume only the comparable part of a mixed
    /// input: the output narrows to the meet with COMPARABLE, and
    /// the entry's own `output_type` reports the same result with
    /// field context on failure.
    #[dialog_common::test]
    fn it_narrows_min_max_output_to_the_comparable_meet() {
        let mixed = Type::from(
            Primitive::singleton(ValueType::Float).union(Primitive::singleton(ValueType::Boolean)),
        );
        let output = Aggregator::Min.output_type(&mixed).unwrap();
        assert_eq!(output, typed(ValueType::Float));

        let entry = ReduceEntry::try_new("least", Aggregator::Min, Term::var("x"), &mixed).unwrap();
        assert_eq!(
            entry.output_type(&mixed).unwrap(),
            typed(ValueType::Float),
            "the entry reports the aggregator's output type"
        );
        match entry.output_type(&typed(ValueType::Boolean)) {
            Err(TypeError::ReduceInput { field, .. }) => assert_eq!(field, "least"),
            other => panic!("expected ReduceInput with field context, got {other:?}"),
        }
    }

    /// A well-typed entry constructs through the checked path and
    /// still folds correctly through the A1 engine; the folded
    /// values inhabit the statically computed output types.
    #[dialog_common::test]
    async fn it_folds_checked_entries_and_matches_output_types() {
        let salary = typed(ValueType::UnsignedInt);
        let name = typed(ValueType::String).optional();
        let total = ReduceEntry::try_new("total", Aggregator::Sum, Term::var("salary"), &salary)
            .expect("sum over UnsignedInt is well-typed");
        let first = ReduceEntry::try_new("first", Aggregator::Min, Term::var("name"), &name)
            .expect("min over optional String is well-typed");
        let total_type = total.output_type(&salary).unwrap();
        let first_type = first.output_type(&name).unwrap();
        assert_eq!(total_type, typed(ValueType::UnsignedInt));
        assert_eq!(first_type, typed(ValueType::String).optional());

        let reduce = Reduce::new(vec!["dept".to_string()], vec![total, first]);
        let rows = reduce
            .fold(
                selection(vec![
                    row(&[
                        ("dept", Some(dept("eng"))),
                        ("salary", Some(Value::UnsignedInt(10))),
                        ("name", Some(Value::String("ada".to_string()))),
                    ]),
                    row(&[
                        ("dept", Some(dept("eng"))),
                        ("salary", Some(Value::UnsignedInt(20))),
                        ("name", None),
                    ]),
                ]),
                &mut LimitsMet::new(),
            )
            .await
            .unwrap();

        assert_eq!(rows.len(), 1);
        let folded_total = present(&rows[0], "total");
        assert_eq!(folded_total, Value::UnsignedInt(30));
        assert!(total_type.admits(&folded_total));
        let folded_first = present(&rows[0], "first");
        assert_eq!(folded_first, Value::String("ada".to_string()));
        assert!(first_type.admits(&folded_first));
    }
}
