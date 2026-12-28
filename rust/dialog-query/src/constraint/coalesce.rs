//! Coalesce constraint: set-widening unwrap with a fallback.
//!
//! `Coalesce` is the v2 expression of "if `source` is `Present`,
//! bind `is` to it; otherwise bind `is` to `fallback`." It is
//! the operator a `Term::<Option<U>>::unwrap_or` builder produces:
//!
//! ```text
//! nickname.unwrap_or("Anon").is(display_name)
//! ```
//!
//! Evaluation is row-local: one row in, one row out. The
//! `source` term is looked up against the input row's bindings;
//! if [`Binding::Present`](crate::Binding::Present) the value
//! flows into `is`; if [`Binding::Absent`](crate::Binding::Absent)
//! the fallback value flows into `is` instead. An *unbound* source
//! is a planner-contract violation and errors: the constraint's
//! schema hard-requires `source`, so it is always scheduled after
//! the premise that resolves it. `fallback` may itself be a term
//! (variable or constant) and is resolved in the same row.

use std::fmt;
use std::fmt::Display;

use crate::EvaluationError;

use crate::selection::Match;
use crate::type_system::unifier::{Context, Type as UnifierType, UnifyError, lift};
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{
    Binding, Cardinality, Environment, Field, Parameters, Requirement, Schema, Selection, Term,
    Value, try_stream,
};

/// Cost for evaluating a coalesce constraint (single row lookup +
/// branch + bind).
const COALESCE_COST: usize = 1;

/// Set-widening unwrap: produce a non-optional value from an
/// optional `source`, falling back to `fallback` when the source
/// is `Absent`.
///
/// Builder shape:
/// ```no_run
/// # use dialog_query::Term;
/// let nickname: Term<Option<String>> = Term::var("nickname");
/// let display_name: Term<String> = Term::var("display_name");
/// let premise = nickname.unwrap_or("Anon").is(display_name);
/// ```
///
/// Type contract (checked at rule-compile time by
/// [`Coalesce::validate`]):
/// - `source` has kind `Optional<α>` for some `α`.
/// - `fallback` has kind `α`.
/// - `is` has kind `α`.
///
/// At runtime, evaluation is `.map`-style: one row in, one row
/// out:
/// - If `source` looks up to `Present(v)`: bind `is` to `v`.
/// - If `source` looks up to `Absent`: bind `is` to `fallback`'s
///   resolved value.
/// - If `source` is unbound: error, a planner-contract violation,
///   the constraint orders after the premise resolving its source.
/// - If `fallback` itself is an unbound variable, the row is
///   filtered out (we can't bind without a concrete value).
/// - If `is` has a kind, the value is read through it, as an attribute
///   query reads a value into a typed term ([`Kind::view`]): a natural
///   given as a float is that float, and a row given a value the kind
///   does not admit is filtered out. What is judged is what the row
///   gives, so a `fallback` of another kind takes no row away whose
///   `source` is `Present`.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Coalesce {
    /// The optional input term, typically a variable bound by an
    /// upstream optional attribute query.
    pub source: Term<Any>,
    /// The default value used when `source` is `Absent`.
    pub fallback: Term<Any>,
    /// The output term that receives either `source`'s value or
    /// `fallback`'s value.
    pub is: Term<Any>,
}

impl Coalesce {
    /// Create a new coalesce constraint.
    ///
    /// The typed builder
    /// [`Term::<Option<U>>::unwrap_or`](crate::Term::unwrap_or)
    /// enforces the type contract at Rust's type level: call
    /// sites with type mismatches fail to compile. For dynamic
    /// construction (wire-format deserialization, raw
    /// `Coalesce::new` calls), [`Self::validate`] checks the
    /// contract at runtime; it is invoked automatically by
    /// [`DeductiveRule::new`](crate::DeductiveRule::new) so any
    /// Coalesce reaching the rule compiler is checked, regardless
    /// of how it was constructed.
    pub fn new(source: Term<Any>, fallback: Term<Any>, is: Term<Any>) -> Self {
        Self {
            source,
            fallback,
            is,
        }
    }

    /// Validate the type contract of this coalesce against a
    /// unification context: pick a fresh `α`, then unify `α` with
    /// `source`'s underlying (non-Nothing) shape, `fallback`'s
    /// kind, and `is`'s kind.
    ///
    /// **A non-optional source is rejected, on purpose.** If
    /// `source` carries a static kind, it must be set-widened (admit
    /// `Nothing`); a source that can never be `Absent` is rejected
    /// with [`UnifyError::SourceNotOptional`].
    ///
    /// This is not a soundness requirement: feeding a never-absent
    /// `T` into something that accepts `Optional<T>` is type-safe,
    /// the fallback path would simply never run. We reject it anyway
    /// because such a coalesce is *redundant, and redundancy here
    /// signals a mistake*. `Coalesce` exists only to supply a value
    /// for an absent one; if the source can't be absent, the
    /// fallback is dead code the author wrote believing the source
    /// was optional. Failing at compile time surfaces that
    /// misunderstanding, where silently treating it as a no-op would
    /// let the logic error through to manifest later as "my fallback
    /// never applies." For example:
    ///
    /// ```text
    /// // `name` is a required (always-present) field, so `?name`
    /// // has a non-optional kind. The author likely meant `name`
    /// // to be optional; this is rejected rather than run as a
    /// // no-op that ignores "Anon".
    /// name.unwrap_or("Anon").is(?display)   // SourceNotOptional
    /// ```
    ///
    /// If `source` has no static kind (`kind() == None`), it is
    /// treated as fully unconstrained: the unifier may not narrow
    /// it. The caller is then responsible for ensuring the source is
    /// actually set-widened at runtime; the typed
    /// [`unwrap_or`](crate::Term::unwrap_or) builder enforces this
    /// at the Rust type level.
    ///
    /// **`fallback` and `is` with static kinds** must unify with
    /// `α`, so they agree with each other and with the source's
    /// underlying shape (when known).
    pub fn validate(&self, ctx: &mut Context) -> Result<(), UnifyError> {
        let alpha = ctx.fresh_var();

        match self.source.kind() {
            Some(source) if source.is_optional() => {
                // Strip the Nothing bit to get α's required shape.
                let underlying = source.required();
                ctx.unify(&UnifierType::Static(underlying), &alpha)?;
            }
            Some(_) => return Err(UnifyError::SourceNotOptional),
            None => {
                // No static kind on source: caller takes responsibility.
                // α stays open; fallback/is still link to it below.
            }
        }
        if let Some(k) = self.fallback.kind() {
            ctx.unify(&lift(&k), &alpha)?;
        }
        if let Some(k) = self.is.kind() {
            ctx.unify(&lift(&k), &alpha)?;
        }
        Ok(())
    }

    /// Schema describing the three slots.
    ///
    /// `source` and `fallback` are *hard* requirements (no choice
    /// group): coalesce consumes them, so the planner must order it
    /// after whichever premises resolve them. In particular the
    /// constant fallback must never make the source slot
    /// satisfiable: that would schedule the coalesce before its
    /// source is bound, and the fallback would fire for every row
    /// even when the source is Present. `is` is the output the
    /// constraint derives.
    pub fn schema(&self) -> Schema {
        let mut schema = Schema::new();
        schema.insert(
            "source".into(),
            Field {
                description:
                    "Optional input term: value flows to `is` when Present, else `fallback` does."
                        .into(),
                // An untyped source admits any value or none: the slot
                // reads absence, so it must not narrow the variable to
                // a present value. Were it to, the rule's inference
                // would strip `Nothing` from the source and the left
                // join binding it would be demoted to a plain scan,
                // dropping the very rows the fallback is for.
                content_type: Some(
                    self.source
                        .kind()
                        .unwrap_or_else(|| Kind::from(Primitive::ALL).optional()),
                ),
                requirement: Requirement::required(),
                cardinality: Cardinality::One,
            },
        );
        schema.insert(
            "fallback".into(),
            Field {
                description: "Default value used when `source` is `Absent`.".into(),
                content_type: self.fallback.kind(),
                requirement: Requirement::required(),
                cardinality: Cardinality::One,
            },
        );
        schema.insert(
            "is".into(),
            Field {
                description: "Output term: receives `source`'s value or `fallback`'s.".into(),
                content_type: self.is.kind(),
                requirement: Requirement::Optional,
                cardinality: Cardinality::One,
            },
        );
        schema
    }

    /// Estimate cost. Constant: coalesce is a row-local rewrite.
    pub fn estimate(&self, _env: &Environment) -> Option<usize> {
        Some(COALESCE_COST)
    }

    /// Returns the named parameters for this constraint.
    pub fn parameters(&self) -> Parameters {
        let mut params = Parameters::new();
        params.insert("source".to_string(), self.source.clone());
        params.insert("fallback".to_string(), self.fallback.clone());
        params.insert("is".to_string(), self.is.clone());
        params
    }

    /// Evaluate: row-local `.map`, for each input row, decide
    /// whether to bind `is` from `source` or from `fallback`.
    /// Never consumes the input stream into a buffer; passes rows
    /// through one at a time.
    pub fn evaluate<M: Selection>(self, selection: M) -> impl Selection {
        let source = self.source;
        let fallback = self.fallback;
        let is = self.is;
        try_stream! {
            for await candidate in selection {
                let base = candidate?;

                // Resolve the source binding: Present, Absent, or unbound.
                let source_binding = base.lookup(&source);

                // An unbound source is a planner-contract violation:
                // the schema hard-requires `source`, so the planner
                // only schedules this constraint once some premise
                // has resolved it (bound Present, or a left-join's
                // Absent). Silently taking the fallback here would
                // shadow Present values whenever ordering broke.
                if source_binding.is_err() {
                    Err(EvaluationError::UnboundVariable {
                        variable_name: source.name().unwrap_or("source").to_string(),
                    })?;
                }

                // Resolve the fallback value: must be concrete to bind output.
                let fallback_value = base.lookup(&fallback);

                // The value coalesce would bind into `is`: `source`
                // when Present, else `fallback` if it resolves to a
                // concrete value. `None` means there is nothing to
                // produce (Absent source and Absent/unbound fallback):
                // the row is filtered.
                let chosen = match source_binding {
                    Ok(Binding::Present(value)) => Some(value),
                    _ => match fallback_value {
                        Ok(Binding::Present(value)) => Some(value),
                        _ => None,
                    },
                };

                let given = match chosen {
                    Some(value) => Self::give(&base, &is, value)?,
                    None => None,
                };
                if let Some(given) = given {
                    yield given;
                }
            }
        }
    }

    /// `row` with `value` given to `is`, or `None` where that is no match: a
    /// value the kind of `is` does not read, or another than `is` is bound to.
    ///
    /// A variable takes it as any read binds one ([`Match::bind`]), so a row is
    /// the same whether `is` is bound before this or after it.
    fn give(row: &Match, is: &Term<Any>, value: Value) -> Result<Option<Match>, EvaluationError> {
        let given = match is {
            Term::Constant(constant) => value.same_number(constant),
            Term::Variable { name: None, .. } => {
                is.kind().is_none_or(|kind| kind.view(value).is_some())
            }
            Term::Variable { .. } => {
                let bound = row.lookup(is);
                let mut extension = row.clone();
                return match extension.bind(is, value) {
                    Ok(()) => Ok(Some(extension)),
                    Err(EvaluationError::KindMismatch { .. }) => Ok(None),
                    Err(EvaluationError::Assignment { .. }) if bound.is_ok() => Ok(None),
                    Err(error) => Err(error),
                };
            }
        };
        Ok(given.then(|| row.clone()))
    }
}

impl Display for Coalesce {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "coalesce({}, {}) -> {}",
            self.source, self.fallback, self.is
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EvaluationError;
    use crate::corpus::Type as ValueType;
    use crate::type_system::unifier::{Context, UnifyError};
    use futures_util::TryStreamExt;
    use futures_util::stream::iter as stream_iter;

    /// Source is Present: output binds to source's value.
    #[dialog_common::test]
    async fn it_binds_output_from_source_when_present() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(
            Term::var("source"),
            Term::Constant(Value::from("default".to_string())),
            Term::var("out"),
        );

        let mut candidate = Match::new();
        candidate.bind(&Term::var("source"), Value::from("hello".to_string()))?;

        let results: Vec<Match> = coalesce.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].lookup(&Term::var("out"))?.content()?,
            Value::from("hello".to_string()),
            "output should bind to source's value"
        );
        Ok(())
    }

    /// A typed output reads what it is given through its kind, as a scan
    /// does, and a value the kind does not admit is no match: the row is
    /// filtered, and the read goes on. A fallback of another kind takes no
    /// row away whose source is there.
    #[dialog_common::test]
    async fn it_judges_what_it_gives_by_the_outputs_kind() -> Result<(), EvaluationError> {
        let text = || Value::from("here".to_string());
        let natural = || Value::UnsignedInt(3);
        let string = Term::<Any>::from(Term::<String>::var("out"));
        let float = Term::<Any>::from(Term::<f64>::var("out"));
        for (is, source, fallback, given) in [
            (&string, Some(text()), natural(), Some(text())),
            (&string, None, natural(), None),
            (&string, None, text(), Some(text())),
            (&string, Some(natural()), text(), None),
            (&float, None, natural(), Some(Value::Float(3.0))),
            (&float, None, text(), None),
        ] {
            let coalesce = Coalesce::new(Term::var("source"), Term::var("fallback"), (*is).clone());
            let mut row = Match::new();
            match source {
                Some(value) => row.bind(&Term::var("source"), value)?,
                None => row.bind_absent(&Term::var("source"))?,
            };
            row.bind(&Term::var("fallback"), fallback)?;
            let rows: Vec<Match> = coalesce
                .clone()
                .evaluate(row.clone().seed())
                .try_collect()
                .await?;
            let found = match rows.first() {
                Some(row) => Some(row.lookup(&Term::var("out"))?.content()?),
                None => None,
            };
            assert_eq!(found, given, "{coalesce}");

            // The same where the output is bound to that value before.
            if let Some(value) = given {
                row.bind(&Term::var("out"), value)?;
                let rows: Vec<Match> = coalesce.evaluate(row.seed()).try_collect().await?;
                assert_eq!(rows.len(), 1);
            }
        }
        Ok(())
    }

    /// A row is the same whether the output is bound before a `coalesce` or
    /// after it, by a read with a type and by one with none. A constant is
    /// met by the number it is, and by no other its type would read as it.
    #[dialog_common::test]
    async fn it_gives_one_row_whichever_binds_the_output_first() -> Result<(), EvaluationError> {
        let natural = Value::UnsignedInt;
        let float = Value::Float;
        // One past 2^53, which no float is, and the float nearest it.
        let past = 9_007_199_254_740_993;
        let nearest = float(9_007_199_254_740_992.0);
        let of = |kind: ValueType| Term::<Any>::typed_var("out", kind.into());
        let untyped = Term::<Any>::var("out");
        for (is, given, read, bound, expected) in [
            (&untyped, natural(3), &untyped, float(3.0), Some(natural(3))),
            (&untyped, float(3.0), &untyped, natural(3), Some(natural(3))),
            (&untyped, natural(3), &untyped, natural(4), None),
            (
                &of(ValueType::Float),
                natural(3),
                &untyped,
                natural(3),
                Some(natural(3)),
            ),
            (
                &of(ValueType::Float),
                natural(past),
                &of(ValueType::Float),
                natural(past),
                Some(nearest.clone()),
            ),
            (
                &of(ValueType::Float),
                natural(past),
                &untyped,
                nearest.clone(),
                Some(nearest.clone()),
            ),
            // The number stored is not the one read as a `float`.
            (
                &of(ValueType::Float),
                natural(past),
                &untyped,
                natural(past),
                None,
            ),
            (
                &of(ValueType::UnsignedInt),
                float(4.3),
                &untyped,
                float(4.3),
                None,
            ),
        ] {
            let coalesce = Coalesce::new(Term::var("source"), Term::var("fallback"), is.clone());
            let mut row = Match::new();
            row.bind_absent(&Term::var("source"))?;
            row.bind(&Term::var("fallback"), given)?;

            let mut before = row.clone();
            before.bind(read, bound.clone())?;
            let before: Vec<Match> = coalesce
                .clone()
                .evaluate(before.seed())
                .try_collect()
                .await?;
            let mut after: Vec<Match> = coalesce.clone().evaluate(row.seed()).try_collect().await?;
            after.retain_mut(|row| row.bind(read, bound.clone()).is_ok());
            for rows in [before, after] {
                let found = match rows.first() {
                    Some(row) => Some(row.lookup(&untyped)?.content()?),
                    None => None,
                };
                assert_eq!(found, expected, "{coalesce} beside {bound:?}");
            }
        }
        for (given, rows) in [(natural(3), 1), (float(3.0), 1), (float(3.7), 0)] {
            let is = Term::Constant(natural(3));
            let coalesce = Coalesce::new(Term::var("source"), Term::var("fallback"), is);
            let mut row = Match::new();
            row.bind_absent(&Term::var("source"))?;
            row.bind(&Term::var("fallback"), given)?;
            let found: Vec<Match> = coalesce.evaluate(row.seed()).try_collect().await?;
            assert_eq!(found.len(), rows);
        }
        Ok(())
    }

    /// Source is Absent: output binds to fallback's value.
    #[dialog_common::test]
    async fn it_binds_output_from_fallback_when_absent() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(
            Term::var("source"),
            Term::Constant(Value::from("default".to_string())),
            Term::var("out"),
        );

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::var("source"))?;

        let results: Vec<Match> = coalesce.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].lookup(&Term::var("out"))?.content()?,
            Value::from("default".to_string()),
            "output should bind to fallback's value"
        );
        Ok(())
    }

    /// An unbound source is a planner-contract violation: the
    /// constraint orders after the premise that resolves its source
    /// (bound Present, or a left-join's Absent), so an unbound
    /// source surfaces as an error instead of silently taking the
    /// fallback, which would shadow Present values whenever
    /// ordering broke.
    #[dialog_common::test]
    async fn it_errors_when_source_unbound() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(
            Term::var("source"),
            Term::Constant(Value::from("default".to_string())),
            Term::var("out"),
        );

        let candidate = Match::new();

        let results: Result<Vec<Match>, _> =
            coalesce.evaluate(candidate.seed()).try_collect().await;
        assert!(results.is_err(), "unbound source must error");
        Ok(())
    }

    /// Fallback may itself be a variable resolved against the row.
    #[dialog_common::test]
    async fn it_resolves_fallback_when_variable() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(Term::var("source"), Term::var("fallback"), Term::var("out"));

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::var("source"))?;
        candidate.bind(&Term::var("fallback"), Value::from(42u32))?;

        let results: Vec<Match> = coalesce.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0].lookup(&Term::var("out"))?.content()?,
            Value::from(42u32)
        );
        Ok(())
    }

    /// Fallback also unbound: can't produce a value, row is filtered.
    #[dialog_common::test]
    async fn it_filters_when_source_absent_and_fallback_unbound() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(Term::var("source"), Term::var("fallback"), Term::var("out"));

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::var("source"))?;

        let results: Vec<Match> = coalesce.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(
            results.len(),
            0,
            "row should be filtered when no value can be produced"
        );
        Ok(())
    }

    /// Multiple rows in → multiple rows out, each independently decided.
    /// Confirms streaming `.map` behavior, not collect-then-process.
    #[dialog_common::test]
    async fn it_processes_each_row_independently() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(
            Term::var("source"),
            Term::Constant(Value::from("default".to_string())),
            Term::var("out"),
        );

        // Two rows: one with Present source, one with Absent source.
        let mut present_row = Match::new();
        present_row.bind(&Term::var("source"), Value::from("present".to_string()))?;

        let mut absent_row = Match::new();
        absent_row.bind_absent(&Term::var("source"))?;

        // Build a seed selection containing both rows.
        let selection = stream_iter(vec![Ok(present_row), Ok(absent_row)]);

        let results: Vec<Match> = coalesce.evaluate(selection).try_collect().await?;

        assert_eq!(results.len(), 2);
        assert_eq!(
            results[0].lookup(&Term::var("out"))?.content()?,
            Value::from("present".to_string())
        );
        assert_eq!(
            results[1].lookup(&Term::var("out"))?.content()?,
            Value::from("default".to_string())
        );
        Ok(())
    }

    /// A pre-bound `is` reconciles as a filter, not a stream abort.
    /// When `is` is already bound to a *different* Present value, the
    /// chosen coalesce value can't satisfy it, so the row is filtered
    /// exactly one row in, zero rows out, and crucially **no
    /// error**. Binding `is` unconditionally would make `?` propagate
    /// `EvaluationError::Assignment` out of the whole stream.
    #[dialog_common::test]
    async fn it_filters_when_is_prebound_to_different_value() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(
            Term::var("source"),
            Term::Constant(Value::from("default".to_string())),
            Term::var("out"),
        );

        let mut candidate = Match::new();
        candidate.bind(&Term::var("source"), Value::from("Alice".to_string()))?;
        // `out` already carries a different value from an upstream premise.
        candidate.bind(&Term::var("out"), Value::from("Bob".to_string()))?;

        let results: Vec<Match> = coalesce.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(
            results.len(),
            0,
            "a pre-bound `is` that disagrees should filter the row, not abort the query"
        );
        Ok(())
    }

    /// A pre-bound `is` that *agrees* with the chosen value yields the
    /// row unchanged.
    #[dialog_common::test]
    async fn it_yields_when_is_prebound_to_matching_value() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(
            Term::var("source"),
            Term::Constant(Value::from("default".to_string())),
            Term::var("out"),
        );

        let mut candidate = Match::new();
        candidate.bind(&Term::var("source"), Value::from("Alice".to_string()))?;
        candidate.bind(&Term::var("out"), Value::from("Alice".to_string()))?;

        let results: Vec<Match> = coalesce.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(results.len(), 1, "a matching pre-bound `is` should yield");
        assert_eq!(
            results[0].lookup(&Term::var("out"))?.content()?,
            Value::from("Alice".to_string())
        );
        Ok(())
    }

    /// A pre-bound *Absent* `is` filters: coalesce always produces a
    /// Present value, which can never equal Absent.
    #[dialog_common::test]
    async fn it_filters_when_is_prebound_absent() -> Result<(), EvaluationError> {
        let coalesce = Coalesce::new(
            Term::var("source"),
            Term::Constant(Value::from("default".to_string())),
            Term::var("out"),
        );

        let mut candidate = Match::new();
        candidate.bind_absent(&Term::var("source"))?;
        candidate.bind_absent(&Term::var("out"))?;

        let results: Vec<Match> = coalesce.evaluate(candidate.seed()).try_collect().await?;

        assert_eq!(
            results.len(),
            0,
            "a Present coalesce result can't reconcile with an Absent `is`: filter"
        );
        Ok(())
    }

    /// Schema reports all three slots.
    #[dialog_common::test]
    fn schema_describes_three_slots() {
        let coalesce = Coalesce::new(Term::var("source"), Term::var("fallback"), Term::var("out"));
        let schema = coalesce.schema();
        assert!(schema.get("source").is_some());
        assert!(schema.get("fallback").is_some());
        assert!(schema.get("is").is_some());
    }

    /// `validate` succeeds when source is `Optional<String>` and
    /// fallback / is are both `String`.
    #[dialog_common::test]
    fn validate_accepts_matching_types() {
        let source: Term<Any> = Term::<Option<String>>::var("source").into();
        let fallback = Term::<Any>::constant("Anon".to_string());
        let is: Term<Any> = Term::<String>::var("is").into();

        let coalesce = Coalesce::new(source, fallback, is);
        let mut ctx = Context::new();
        coalesce
            .validate(&mut ctx)
            .expect("matching types should validate");
    }

    /// `validate` rejects a source whose kind isn't set-widened.
    #[dialog_common::test]
    fn validate_rejects_non_optional_source() {
        // Source kind is `String`, not `Optional<String>`: bug.
        let source: Term<Any> = Term::<String>::var("source").into();
        let fallback = Term::<Any>::constant("Anon".to_string());
        let is = Term::<Any>::var("is");

        let coalesce = Coalesce::new(source, fallback, is);
        let mut ctx = Context::new();
        match coalesce.validate(&mut ctx) {
            Err(UnifyError::SourceNotOptional) => {}
            other => panic!("expected SourceNotOptional, got {:?}", other),
        }
    }

    /// `validate` rejects mismatched fallback type: source's
    /// underlying is `String`, fallback is `u32`.
    #[dialog_common::test]
    fn validate_rejects_fallback_type_mismatch() {
        let source: Term<Any> = Term::<Option<String>>::var("source").into();
        let fallback = Term::<Any>::constant(42u32);
        let is = Term::<Any>::var("is");

        let coalesce = Coalesce::new(source, fallback, is);
        let mut ctx = Context::new();
        match coalesce.validate(&mut ctx) {
            Err(UnifyError::ConstraintConflict { .. }) => {}
            other => panic!("expected ConstraintConflict, got {:?}", other),
        }
    }
}
