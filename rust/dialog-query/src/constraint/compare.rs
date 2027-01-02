//! Range predicates: `<`, `<=`, `>`, `>=` as premises.
//!
//! Four constraints over the COMPARABLE kinds (numbers, strings,
//! symbols, entities, bytes), sharing one comparison core. Like
//! every scalar premise they *filter*: a row whose sides cannot be
//! ordered — a non-comparable value, a number against a value of
//! another type, a NaN — is a non-match, never an error. Two numbers
//! of data order by value whatever types they were read as: a read of
//! the band yields each number as its narrowest type, so the types two
//! compared numbers arrive in depend on the data, not on what was
//! written, and the band's keys sort numbers by value. A *constant*
//! NUMERIC side is a polymorphic literal that adapts losslessly to the
//! data's type per row (`1` compares against floats as `1.0`), and one
//! no type of the data takes (`1.5` against integer data) orders by
//! value; non-numeric literals never adapt (a string literal orders only
//! against string rows).
//!
//! Non-numeric comparables order within one type by their
//! ORDER-PRESERVING encoding — the same order the value index sorts
//! by, so a pushed scan range and this residual filter can never
//! disagree about a row.
//!
//! Inference: both slots carry the COMPARABLE bound, narrowing the
//! variables on use. A constant side additionally proves an
//! interval refinement on the other side, which rides inference
//! into the scan-range pushdown.

use std::cmp::Ordering;
use std::fmt;
use std::fmt::Display;
use std::ops::Not;

use crate::corpus::{Value, encode_value_owned};
use crate::error::EvaluationError;
use crate::formula::number::Numeric;
use crate::selection::Selection;
use crate::type_system::Primitive;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Binding, Cardinality, Environment, Field, Parameters, Requirement, Schema, Term};
use crate::{Constraint, Negation, Premise, Proposition, try_stream};

/// Cost for evaluating a comparison (single row lookup + ordering).
const COMPARE_COST: usize = 1;

/// Order two values for comparison, adapting numeric literal sides.
///
/// `None` is a non-match: a non-comparable value, a NaN, or a pair of a
/// number and a value of another type. Two numbers order by value,
/// whatever types they were read as, a literal adapted to the data's
/// type where it can be and by value where it cannot.
fn ordering(
    of: &Value,
    of_is_literal: bool,
    with: &Value,
    with_is_literal: bool,
) -> Option<Ordering> {
    let of_type = of.data_type();
    let with_type = with.data_type();
    if matches!(of, Value::Decimal(_)) || matches!(with, Value::Decimal(_)) {
        return of.cmp_number(with);
    }
    if Primitive::NUMERIC.contains(of_type) && Primitive::NUMERIC.contains(with_type) {
        let of = Numeric::try_from(of.clone()).ok()?;
        let with = Numeric::try_from(with.clone()).ok()?;
        if of.value_type() == with.value_type() {
            return of.compare(with);
        }
        if with_is_literal && let Some(adapted) = with.instantiate(of.value_type()) {
            return of.compare(adapted);
        }
        if of_is_literal && let Some(adapted) = of.instantiate(with.value_type()) {
            return adapted.compare(with);
        }
        // Two numbers of different types order by value: a read of the
        // band yields each number as its narrowest type, so the types two
        // compared numbers arrive in depend on the data, and a literal no
        // type of the data takes (a fraction against whole data) still
        // has a place among them. The band's keys sort numbers by value,
        // as a pushed range does.
        let (of, with) = (Value::from(of), Value::from(with));
        let nan = |value: &Value| matches!(value, Value::Float(float) if float.is_nan());
        if nan(&of) || nan(&with) {
            return None;
        }
        return of.cmp_number(&with);
    }
    // Non-numeric comparables order within one type by their
    // order-preserving encoding: exactly the byte order the value
    // index sorts by, so a pushed range and this filter agree on
    // every row by construction.
    if of_type == with_type && Primitive::COMPARABLE.contains(of_type) {
        return Some(encode_value_owned(of).cmp(&encode_value_owned(with)));
    }
    None
}

macro_rules! define_comparison {
    (
        $(#[$doc:meta])*
        $name:ident, $symbol:literal, [$($accepts:pat),+], $sugar:ident,
        lower: $lower:literal, inclusive: $inclusive:literal
    ) => {
        $(#[$doc])*
        ///
        /// Constructed via the [`Term`] sugar of the same name.
        #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
        pub struct $name {
            /// The left side of the comparison.
            pub of: Term<Any>,
            /// The right side of the comparison.
            pub with: Term<Any>,
        }

        impl $name {
            /// Create a comparison over the given sides.
            pub fn new(of: Term<Any>, with: Term<Any>) -> Self {
                Self { of, with }
            }

            /// Whether the comparison holds of `of` and `with`, the
            /// values its two sides take: what
            /// [`evaluate`](Self::evaluate) judges a row by.
            pub fn holds_of(&self, of: &Value, with: &Value) -> bool {
                Self::holds(of, self.of.is_constant(), with, self.with.is_constant())
            }

            /// Schema: both sides are *hard* requirements (the
            /// predicate consumes bound values; the planner orders
            /// it after the premises binding them), bounded
            /// COMPARABLE.
            ///
            /// A constant side additionally proves an interval bound
            /// on the OTHER side, carried as a
            /// [`Refinement`](crate::type_system::Refinement) — how
            /// the bound travels through inference to the scan-range
            /// pushdown. The interval records the literal's own type;
            /// consumers must honor the per-row numeric literal
            /// adaptation (see the pushdown's single-type gate).
            pub fn schema(&self) -> Schema {
                let comparable = Kind::from(Primitive::COMPARABLE);
                let (of_content, with_content) =
                    match (self.of.as_constant(), self.with.as_constant()) {
                        // `of REL bound`: the bound constrains `of` on
                        // this relation's own side.
                        (None, Some(bound)) => (
                            comparable
                                .clone()
                                .with_interval(bound, $inclusive, $lower)
                                .unwrap_or_else(|| comparable.clone()),
                            comparable.clone(),
                        ),
                        // `bound REL with`: mirrored — the bound sits on
                        // the opposite side of `with`.
                        (Some(bound), None) => (
                            comparable.clone(),
                            comparable
                                .clone()
                                .with_interval(bound, $inclusive, !$lower)
                                .unwrap_or_else(|| comparable.clone()),
                        ),
                        _ => (comparable.clone(), comparable.clone()),
                    };
                let mut schema = Schema::new();
                schema.insert(
                    "of".to_string(),
                    Field {
                        description: "Left side of the comparison".to_string(),
                        content_type: Some(of_content),
                        requirement: Requirement::required(),
                        cardinality: Cardinality::One,
                    },
                );
                schema.insert(
                    "with".to_string(),
                    Field {
                        description: "Right side of the comparison".to_string(),
                        content_type: Some(with_content),
                        requirement: Requirement::required(),
                        cardinality: Cardinality::One,
                    },
                );
                schema
            }

            /// Whether `of` stands in this relation to `with`, as
            /// [`Self::evaluate`] decides it of a row whose sides are
            /// these two values. A side that is a literal of the
            /// premise, a constant rather than a value read from data,
            /// says so with `of_is_literal` or `with_is_literal`: a
            /// numeric literal adapts to the type of the other side
            /// where it can. A pair that cannot be ordered, a value
            /// that is not comparable, a number against a value of
            /// another type, or a NaN, stands in no relation.
            pub fn holds(
                of: &Value,
                of_is_literal: bool,
                with: &Value,
                with_is_literal: bool,
            ) -> bool {
                ordering(of, of_is_literal, with, with_is_literal)
                    .is_some_and(|order| matches!(order, $($accepts)|+))
            }

            /// Estimate cost. Constant — a row-local ordering.
            pub fn estimate(&self, _env: &Environment) -> Option<usize> {
                Some(COMPARE_COST)
            }

            /// Returns the named parameters for this constraint.
            pub fn parameters(&self) -> Parameters {
                let mut params = Parameters::new();
                params.insert("of".to_string(), self.of.clone());
                params.insert("with".to_string(), self.with.clone());
                params
            }

            /// Evaluate: filter rows whose sides do not stand in the
            /// relation — or cannot be ordered at all (non-numeric,
            /// mixed types with no adaptable literal, NaN). An
            /// `Absent` side matches nothing; an unbound side is a
            /// planner-contract violation, surfaced as an error.
            pub fn evaluate<M: Selection>(self, selection: M) -> impl Selection {
                let of = self.of;
                let with = self.with;
                let of_is_literal = of.is_constant();
                let with_is_literal = with.is_constant();
                try_stream! {
                    for await candidate in selection {
                        let base = candidate?;
                        match (base.lookup(&of), base.lookup(&with)) {
                            (Ok(Binding::Present(left)), Ok(Binding::Present(right))) => {
                                if Self::holds(&left, of_is_literal, &right, with_is_literal) {
                                    yield base;
                                }
                            }
                            (Ok(_), Ok(_)) => {}
                            (Err(_), _) => {
                                Err(EvaluationError::UnboundVariable {
                                    variable_name: of.name().unwrap_or("of").to_string(),
                                })?;
                            }
                            (_, Err(_)) => {
                                Err(EvaluationError::UnboundVariable {
                                    variable_name: with.name().unwrap_or("with").to_string(),
                                })?;
                            }
                        }
                    }
                }
            }
        }

        impl Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{} {} {}", self.of, $symbol, self.with)
            }
        }

        impl From<$name> for Constraint {
            fn from(predicate: $name) -> Self {
                Constraint::$name(predicate)
            }
        }

        impl Not for $name {
            type Output = Premise;

            fn not(self) -> Self::Output {
                Premise::Unless(Negation::not(Proposition::Constraint(
                    Constraint::$name(self),
                )))
            }
        }

        impl Term<Any> {
            $(#[$doc])*
            pub fn $sugar(self, with: impl Into<Term<Any>>) -> Premise {
                Premise::Assert(Proposition::Constraint(Constraint::$name(
                    $name::new(self, with.into()),
                )))
            }
        }
    };
}

define_comparison!(
    /// Range predicate: `of` is strictly less than `with`.
    LessThan, "<", [Ordering::Less], less_than,
    lower: false, inclusive: false
);

define_comparison!(
    /// Range predicate: `of` is less than or equal to `with`.
    AtMost, "<=", [Ordering::Less, Ordering::Equal], at_most,
    lower: false, inclusive: true
);

define_comparison!(
    /// Range predicate: `of` is strictly greater than `with`.
    GreaterThan, ">", [Ordering::Greater], greater_than,
    lower: true, inclusive: false
);

define_comparison!(
    /// Range predicate: `of` is greater than or equal to `with`.
    AtLeast, ">=", [Ordering::Greater, Ordering::Equal], at_least,
    lower: true, inclusive: true
);

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::corpus::{CorpusRelation, Type as ValueType, decode_value};
    use crate::rule::TypeEnv;
    use crate::selection::Match;
    use crate::types::Scalar;
    use futures_util::TryStreamExt;

    async fn count(premise: LessThan, x: Value) -> Result<usize, EvaluationError> {
        let mut row = Match::new();
        row.bind(&Term::var("x"), x)?;
        let results: Vec<Match> = premise.evaluate(row.seed()).try_collect().await?;
        Ok(results.len())
    }

    fn below(limit: impl Scalar) -> LessThan {
        LessThan::new(Term::var("x"), Term::constant(limit))
    }

    /// Same-type sides order by value; each relation accepts its
    /// orderings.
    #[dialog_common::test]
    async fn it_orders_within_one_type() -> Result<(), EvaluationError> {
        assert_eq!(count(below(5u64), Value::UnsignedInt(3)).await?, 1);
        assert_eq!(count(below(5u64), Value::UnsignedInt(5)).await?, 0);
        assert_eq!(count(below(5u64), Value::UnsignedInt(7)).await?, 0);

        let at_most = AtMost::new(Term::var("x"), Term::constant(5u64));
        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::UnsignedInt(5))?;
        let results: Vec<Match> = at_most.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 1, "<= accepts equality");

        let at_least = AtLeast::new(Term::var("x"), Term::constant(-2i64));
        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::SignedInt(-1))?;
        let results: Vec<Match> = at_least.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 1, "signed comparison orders negatives");

        let greater = GreaterThan::new(Term::var("x"), Term::constant(0.5f64));
        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::Float(1.5))?;
        let results: Vec<Match> = greater.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 1, "float comparison orders");
        Ok(())
    }

    /// A literal side adapts losslessly to the data's type, and one that
    /// cannot (a fraction against whole data, a negative against
    /// naturals) orders against the data by value, from either side.
    #[dialog_common::test]
    async fn it_orders_literals_by_value() -> Result<(), EvaluationError> {
        assert_eq!(
            count(below(1u64), Value::Float(0.5)).await?,
            1,
            "integer literal compares against float data as 1.0"
        );
        assert_eq!(
            count(below(2u64), Value::SignedInt(-3)).await?,
            1,
            "unsigned literal adapts to signed data"
        );
        assert_eq!(
            count(below(1.5f64), Value::UnsignedInt(1)).await?,
            1,
            "1 < 1.5"
        );
        assert_eq!(
            count(below(1.5f64), Value::UnsignedInt(2)).await?,
            0,
            "2 < 1.5"
        );
        assert_eq!(
            count(below(1.5f64), Value::SignedInt(-3)).await?,
            1,
            "-3 < 1.5"
        );
        assert_eq!(
            count(below(-1i64), Value::UnsignedInt(0)).await?,
            0,
            "0 < -1"
        );
        let above = |limit: f64, x: Value| async move {
            let premise = LessThan::new(Term::constant(limit), Term::var("x"));
            count(premise, x).await
        };
        assert_eq!(above(1.5, Value::UnsignedInt(2)).await?, 1, "1.5 < 2");
        assert_eq!(above(1.5, Value::SignedInt(-3)).await?, 0, "1.5 < -3");
        let at_least = AtLeast::new(Term::var("x"), Term::constant(-1i64));
        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::UnsignedInt(0))?;
        let results: Vec<Match> = at_least.evaluate(row.seed()).try_collect().await?;
        assert_eq!(
            results.len(),
            1,
            "0 >= -1, a negative literal against a natural"
        );
        Ok(())
    }

    /// Two data sides of different numeric types order by value: a read
    /// of the band yields each number as its narrowest type, so `1 < 2.0`
    /// holds over a natural and a float. A NaN side, and a number against
    /// a text, stay non-matches.
    #[dialog_common::test]
    async fn it_orders_mixed_numeric_data_by_value() -> Result<(), EvaluationError> {
        let count = |x: Value, y: Value| async move {
            let premise = LessThan::new(Term::var("x"), Term::var("y"));
            let mut row = Match::new();
            row.bind(&Term::var("x"), x)?;
            row.bind(&Term::var("y"), y)?;
            let results: Vec<Match> = premise.evaluate(row.seed()).try_collect().await?;
            Ok::<usize, EvaluationError>(results.len())
        };
        assert_eq!(count(Value::UnsignedInt(1), Value::Float(2.0)).await?, 1);
        assert_eq!(count(Value::SignedInt(-5), Value::UnsignedInt(3)).await?, 1);
        assert_eq!(count(Value::Float(2.5), Value::UnsignedInt(2)).await?, 0);
        assert_eq!(
            count(Value::UnsignedInt(1), Value::Float(f64::NAN)).await?,
            0
        );
        assert_eq!(
            count(Value::UnsignedInt(1), Value::String("2".into())).await?,
            0
        );
        Ok(())
    }

    /// Non-numeric comparables order within one type, Datomic-style:
    /// strings, symbols, and bytes compare against same-typed
    /// literals; a mixed pair is a non-match (no adaptation exists
    /// between non-numeric types).
    #[dialog_common::test]
    async fn it_orders_non_numeric_comparables() -> Result<(), EvaluationError> {
        assert_eq!(
            count(below("m".to_string()), Value::String("alice".into())).await?,
            1,
            "strings order lexicographically"
        );
        assert_eq!(
            count(below("m".to_string()), Value::String("zed".into())).await?,
            0
        );
        assert_eq!(
            count(below("m".to_string()), Value::String("m".into())).await?,
            0,
            "< is strict"
        );

        let at_least = AtLeast::new(Term::var("x"), Term::constant(vec![0x10u8]));
        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::Bytes(vec![0x20]))?;
        let results: Vec<Match> = at_least.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 1, "bytes order bytewise");

        // A string literal orders against no symbol row and vice
        // versa: mixed non-numeric pairs never adapt.
        let symbol = Value::Symbol("user/name".to_string().try_into().expect("valid"));
        assert_eq!(count(below("zzz".to_string()), symbol.clone()).await?, 0);
        let below_symbol = LessThan::new(
            Term::var("x"),
            Term::constant(CorpusRelation::try_from("user/name".to_string()).expect("valid")),
        );
        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::String("aaa".into()))?;
        let results: Vec<Match> = below_symbol.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 0);
        Ok(())
    }

    /// A string constant proves an interval, same as a numeric one.
    #[dialog_common::test]
    fn it_stamps_string_interval_refinements() -> anyhow::Result<()> {
        let premises = vec![Term::<Any>::var("x").at_least(Term::constant("Q".to_string()))];
        let env = TypeEnv::infer(&premises)?;
        let interval = env
            .get("x")
            .expect("inferred")
            .refinement()
            .expect("refined")
            .interval
            .clone()
            .expect("interval recorded");
        assert_eq!(
            [&interval.lower, &interval.upper]
                .into_iter()
                .flatten()
                .map(|bound| bound.value_type)
                .collect::<Vec<_>>(),
            [ValueType::String]
        );
        let lower = interval.lower.expect("lower bound");
        assert!(lower.inclusive);
        assert_eq!(
            decode_value(ValueType::String, &lower.encoded).map(|(value, _)| value),
            Some(Value::String("Q".into())),
        );
        Ok(())
    }

    /// Values outside NUMERIC, NaN, and Absent are non-matches.
    #[dialog_common::test]
    async fn it_filters_unorderable_rows() -> Result<(), EvaluationError> {
        assert_eq!(count(below(5u64), Value::String("3".into())).await?, 0);
        assert_eq!(count(below(f64::MAX), Value::Float(f64::NAN)).await?, 0);

        let premise = AtLeast::new(Term::var("x"), Term::constant(f64::NAN));
        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::Float(1.0))?;
        let results: Vec<Match> = premise.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 0, "NaN stands in no relation");

        let premise = below(5u64);
        let mut row = Match::new();
        row.bind_absent(&Term::var("x"))?;
        let results: Vec<Match> = premise.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 0, "Absent matches nothing scalar");
        Ok(())
    }

    /// No comparison holds of a pair with a NaN, of data or a literal,
    /// whatever the other side is.
    #[dialog_common::test]
    fn it_holds_of_no_pair_with_a_nan() {
        let nan = Value::Float(f64::NAN);
        for other in [
            Value::Float(f64::NAN),
            Value::Float(1.0),
            Value::UnsignedInt(1),
            Value::SignedInt(-1),
        ] {
            for literal in [false, true] {
                for (of, with) in [(&nan, &other), (&other, &nan)] {
                    assert!(!LessThan::holds(of, literal, with, false));
                    assert!(!AtMost::holds(of, false, with, literal));
                    assert!(!GreaterThan::holds(of, literal, with, false));
                    assert!(!AtLeast::holds(of, false, with, literal));
                }
            }
        }
    }

    /// An unbound side is a planner-contract violation.
    #[dialog_common::test]
    async fn it_errors_on_unbound_sides() {
        let premise = below(5u64);
        let results: Result<Vec<Match>, _> =
            premise.evaluate(Match::new().seed()).try_collect().await;
        assert!(results.is_err(), "unbound left side must error");
    }

    /// Comparisons narrow both sides to COMPARABLE rule-wide.
    #[dialog_common::test]
    fn it_bounds_both_sides_comparable() -> anyhow::Result<()> {
        let premises = vec![Term::<Any>::var("x").less_than(Term::<Any>::var("y"))];
        let env = TypeEnv::infer(&premises)?;
        for var in ["x", "y"] {
            assert_eq!(
                env.get(var).expect("inferred").primitive_part(),
                Primitive::COMPARABLE,
                "{var} is bounded by the comparison"
            );
        }
        Ok(())
    }

    /// A constant side proves an interval on the variable side,
    /// carried through inference as a refinement — the vehicle for
    /// scan-range pushdown. The mirrored operand order flips the
    /// bound onto the opposite side of the relation.
    #[dialog_common::test]
    fn it_stamps_interval_refinements_via_inference() -> anyhow::Result<()> {
        // `x >= 5`: an inclusive lower bound on `x`.
        let premises = vec![Term::<Any>::var("x").at_least(Term::constant(5u64))];
        let env = TypeEnv::infer(&premises)?;
        let interval = env
            .get("x")
            .expect("inferred")
            .refinement()
            .expect("refined")
            .interval
            .clone()
            .expect("interval recorded");
        assert_eq!(
            [&interval.lower, &interval.upper]
                .into_iter()
                .flatten()
                .map(|bound| bound.value_type)
                .collect::<Vec<_>>(),
            [ValueType::UnsignedInt]
        );
        let lower = interval.lower.expect("lower bound");
        assert!(lower.inclusive, ">= is inclusive");
        assert!(interval.upper.is_none());
        assert_eq!(
            decode_value(ValueType::UnsignedInt, &lower.encoded).map(|(value, _)| value),
            Some(Value::UnsignedInt(5)),
            "the bound round-trips through the order-preserving encoding"
        );

        // `5 < x` mirrors to an exclusive lower bound on `x`.
        let premises = vec![Term::<Any>::constant(5u64).less_than(Term::<Any>::var("x"))];
        let env = TypeEnv::infer(&premises)?;
        let interval = env
            .get("x")
            .expect("inferred")
            .refinement()
            .expect("refined")
            .interval
            .clone()
            .expect("interval recorded");
        let lower = interval
            .lower
            .expect("the mirrored bound lands on the lower side");
        assert!(!lower.inclusive, "a strict relation stays strict");
        assert!(interval.upper.is_none());

        // `x <= 9.5`: an inclusive upper bound recording the
        // literal's own type.
        let premises = vec![Term::<Any>::var("x").at_most(Term::constant(9.5f64))];
        let env = TypeEnv::infer(&premises)?;
        let interval = env
            .get("x")
            .expect("inferred")
            .refinement()
            .expect("refined")
            .interval
            .clone()
            .expect("interval recorded");
        assert_eq!(
            [&interval.lower, &interval.upper]
                .into_iter()
                .flatten()
                .map(|bound| bound.value_type)
                .collect::<Vec<_>>(),
            [ValueType::Float]
        );
        assert!(interval.lower.is_none());
        assert!(interval.upper.expect("upper bound").inclusive);
        Ok(())
    }

    /// Two variable sides prove no interval: the bound must be a
    /// constant the schema can encode.
    #[dialog_common::test]
    fn it_stamps_no_interval_without_a_constant_side() -> anyhow::Result<()> {
        let premises = vec![Term::<Any>::var("x").less_than(Term::<Any>::var("y"))];
        let env = TypeEnv::infer(&premises)?;
        for var in ["x", "y"] {
            assert!(
                env.get(var).expect("inferred").refinement().is_none(),
                "{var} carries no interval from a variable-variable comparison"
            );
        }
        Ok(())
    }

    /// What a check says of two types is what a row is judged by: some order
    /// holds of a value of each exactly where the types are ordered.
    #[dialog_common::test]
    fn it_orders_the_values_of_the_types_it_says_it_orders() -> anyhow::Result<()> {
        let values = [
            Value::UnsignedInt(1),
            Value::SignedInt(-1),
            Value::Float(0.5),
            "0.1".parse::<Decimal>().map(Value::Decimal)?,
            Value::String("a".into()),
            Value::Boolean(true),
            Value::Bytes(vec![1]),
            Value::Entity("a:1".parse()?),
            Value::Symbol("a/b".parse()?),
        ];
        for of in &values {
            for with in &values {
                let (one, other) = (of.data_type().into(), with.data_type().into());
                assert_eq!(
                    Primitive::is_ordered_with(one, other),
                    ordering(of, false, with, false).is_some(),
                    "{of:?} {with:?}"
                );
            }
        }
        Ok(())
    }

    /// A side already known non-comparable is a compile-time
    /// conflict; a textual side is comparable and narrows cleanly.
    #[dialog_common::test]
    fn it_rejects_known_non_comparable_sides() -> anyhow::Result<()> {
        let premises = vec![
            Term::<Any>::var("x").boolean(),
            Term::<Any>::var("x").less_than(Term::constant(5u64)),
        ];
        assert!(
            TypeEnv::infer(&premises).is_err(),
            "Boolean and COMPARABLE have an empty meet"
        );

        let premises = vec![
            Term::<Any>::var("x").text(),
            Term::<Any>::var("x").less_than(Term::constant("Q".to_string())),
        ];
        let env = TypeEnv::infer(&premises)?;
        assert_eq!(
            env.get("x").expect("inferred").primitive_part(),
            Primitive::from(ValueType::String),
            "a string side is comparable, Datomic-style"
        );
        Ok(())
    }
}
