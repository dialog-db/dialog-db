//! Partition constraint: a list or a set parted by a pattern.
//!
//! ```text
//! partition(?effects, ["assert", _]) -> (?asserts, ?others)
//! ```
//!
//! It is the engine's own: an author says a set pattern, and no definition
//! says this.
//!
//! `match` is the members of `of` that fit the pattern `by`, and
//! `rest` the others: two collections from the one, each of the kind
//! `of` is, a list in its order. Nothing says how the members are
//! found, and every member is in exactly one of the two.
//!
//! `by` is a pattern known where the rule is written, never a value
//! read as one when it runs. Its variables are its own: one written
//! once takes any value, one written twice the same value both times,
//! and none of them is a variable of the rule. So the constraint keeps
//! `by` with its variables unnamed, and two rules that differ only in
//! what they call them are one rule.
//!
//! A set pattern parts a set this way by each of its parts in turn
//! ([`SetPattern`](crate::pattern::SetPattern)); this is the same step
//! alone, over a list as well.

use std::fmt;
use std::fmt::Display;

use crate::corpus::{Type as ValueType, Value};
use crate::error::EvaluationError;
use crate::pattern::{self, Pattern};
use crate::selection::Selection;
use crate::try_stream;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{Binding, Cardinality, Environment, Field, Parameters, Requirement, Schema, Term};

/// Cost of parting a collection: one row in, one row out.
const PARTITION_COST: usize = 1;

/// A list or a set parted by a pattern into the members that fit it
/// and the others. See the [module](self).
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(from = "Written")]
pub struct Partition {
    /// The collection parted: a list or a set.
    of: Term<Any>,
    /// The pattern members are told by, its variables unnamed.
    by: Pattern,
    /// The members that fit `by`.
    #[serde(rename = "match")]
    matched: Term<Any>,
    /// The members that do not.
    rest: Term<Any>,
}

/// A partition as it is written: read, its pattern is unnamed again, so
/// that what a peer wrote is the constraint an author would have made.
#[derive(serde::Deserialize)]
struct Written {
    of: Term<Any>,
    by: Pattern,
    #[serde(rename = "match")]
    matched: Term<Any>,
    rest: Term<Any>,
}

impl From<Written> for Partition {
    fn from(written: Written) -> Self {
        Partition::new(written.of, written.by, written.matched, written.rest)
    }
}

impl Partition {
    /// `of` parted by `by` into `matched`, the members that fit, and
    /// `rest`, the others.
    pub fn new(of: Term<Any>, by: impl Into<Pattern>, matched: Term<Any>, rest: Term<Any>) -> Self {
        Self {
            of,
            by: pattern::telling(&by.into()),
            matched,
            rest,
        }
    }

    /// The pattern members are told by, its variables unnamed: one
    /// written once a blank, one written again called by the place it
    /// was first written at.
    pub fn by(&self) -> &Pattern {
        &self.by
    }

    /// The collection parted: a list or a set.
    pub fn of(&self) -> &Term<Any> {
        &self.of
    }

    /// What takes the members that fit the pattern.
    pub fn matched(&self) -> &Term<Any> {
        &self.matched
    }

    /// What takes the members that do not.
    pub fn rest(&self) -> &Term<Any> {
        &self.rest
    }

    /// Schema: `of` is consumed, so the planner orders the constraint
    /// after the premise that binds it; `match` and `rest` are what it
    /// derives. Each holds a list or a set, which are typed alike.
    pub fn schema(&self) -> Schema {
        // A set is typed as a list is, and what parts a tuple gives
        // tuples.
        let any = Kind::from(Primitive::from(ValueType::List).union(ValueType::Tuple.into()));
        let collection = |term: &Term<Any>| Some(term.kind().unwrap_or_else(|| any.clone()));
        let mut schema = Schema::new();
        schema.insert(
            "of".into(),
            Field {
                description: "The list or the set parted.".into(),
                content_type: collection(&self.of),
                requirement: Requirement::required(),
                cardinality: Cardinality::One,
            },
        );
        schema.insert(
            "match".into(),
            Field {
                description: "The members that fit the pattern.".into(),
                content_type: collection(&self.matched),
                requirement: Requirement::Optional,
                cardinality: Cardinality::One,
            },
        );
        schema.insert(
            "rest".into(),
            Field {
                description: "The members that do not fit the pattern.".into(),
                content_type: collection(&self.rest),
                requirement: Requirement::Optional,
                cardinality: Cardinality::One,
            },
        );
        schema
    }

    /// Estimate cost. Constant: one row in, at most one row out.
    pub fn estimate(&self, _env: &Environment) -> Option<usize> {
        Some(PARTITION_COST)
    }

    /// The named parameters of this constraint. The pattern is none of
    /// them: no variable of it is a variable of the rule.
    pub fn parameters(&self) -> Parameters {
        let mut params = Parameters::new();
        params.insert("of".to_string(), self.of.clone());
        params.insert("match".to_string(), self.matched.clone());
        params.insert("rest".to_string(), self.rest.clone());
        params
    }

    /// This constraint over other terms, by the same pattern.
    pub(crate) fn over(&self, of: Term<Any>, matched: Term<Any>, rest: Term<Any>) -> Self {
        Self {
            of,
            by: self.by.clone(),
            matched,
            rest,
        }
    }

    /// Evaluate: each row whose `of` is a list or a set gets `match`
    /// and `rest` bound, and a row that binds either to another value
    /// is dropped. A row whose `of` is no collection is dropped.
    pub fn evaluate<M: Selection>(self, selection: M) -> impl Selection {
        try_stream! {
            for await candidate in selection {
                let mut row = candidate?;
                let source = match row.lookup(&self.of) {
                    Ok(Binding::Present(Value::Composite(source))) => source,
                    Ok(_) => continue,
                    // The schema requires `of`, so the planner runs
                    // this after the premise that binds it.
                    Err(_) => Err(EvaluationError::UnboundVariable {
                        variable_name: self.of.name().unwrap_or("of").to_string(),
                    })?,
                };
                if !(!source.is_map()) {
                    continue;
                }
                let Some((fitting, others)) = pattern::parted(&self.by, &source)? else {
                    continue;
                };
                if Pattern::Term(self.matched.clone()).unify(&fitting, &mut row)?
                    && Pattern::Term(self.rest.clone()).unify(&others, &mut row)?
                {
                    yield row;
                }
            }
        }
    }
}

impl Display for Partition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "partition({}, {}) -> ({}, {})",
            self.of, self.by, self.matched, self.rest
        )
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::constraint::Constraint;
    use crate::corpus::Composite;
    use crate::error::TypeError;
    use crate::premise::reading;
    use crate::selection::Match;
    use crate::the;
    use crate::{ConceptDescriptor, DeductiveRule, Premise, Proposition};
    use futures_util::TryStreamExt;
    use futures_util::stream::iter as stream_iter;

    fn text(text: &str) -> Value {
        Value::String(text.into())
    }

    fn list(items: &[Value]) -> Value {
        Composite::tuple(items.iter().cloned())
            .expect("a list")
            .into()
    }

    fn set(members: &[Value]) -> Value {
        Composite::set(members.iter().cloned())
            .expect("a set")
            .into()
    }

    fn var(name: &str) -> Pattern {
        Pattern::Term(Term::var(name))
    }

    fn effect(kind: &str, of: &str) -> Value {
        list(&[text(kind), text(of)])
    }

    /// `["assert", _]`, its variable called `name`.
    fn asserts(name: &str) -> Pattern {
        Pattern::tuple([Pattern::Term(Term::Constant(text("assert"))), var(name)])
    }

    /// The rows `partition` gives of `row`.
    async fn rows(partition: &Partition, row: Match) -> Result<Vec<Match>, EvaluationError> {
        partition
            .clone()
            .evaluate(stream_iter(vec![Ok(row)]))
            .try_collect()
            .await
    }

    fn bound(entries: &[(&str, Value)]) -> Match {
        let mut row = Match::new();
        for (name, value) in entries {
            row.bind(&Term::<Any>::var(*name), value.clone())
                .expect("binds");
        }
        row
    }

    fn over(by: Pattern) -> Partition {
        Partition::new(
            Term::var("source"),
            by,
            Term::var("member"),
            Term::var("rest"),
        )
    }

    /// His example: a set of `:a`, `(assert :b)` and `:c` parted by
    /// `(assert _)` is the set of the one assert, and the set of the
    /// others.
    #[dialog_common::test]
    async fn it_parts_a_set_into_the_members_that_fit_and_the_others() -> Result<(), EvaluationError>
    {
        let source = set(&[text("a"), effect("assert", "b"), text("c")]);
        let found = rows(&over(asserts("fact")), bound(&[("source", source)])).await?;
        assert_eq!(found.len(), 1);
        assert_eq!(
            found[0].value_of("member"),
            Some(&set(&[effect("assert", "b")]))
        );
        assert_eq!(
            found[0].value_of("rest"),
            Some(&set(&[text("a"), text("c")]))
        );
        Ok(())
    }

    /// A list is parted into two lists, each in the order the list
    /// keeps, and `match` holds every member that fits, a value held
    /// twice both times. A collection none of whose members fits, and
    /// the empty one, give the empty collection of their kind.
    #[dialog_common::test]
    async fn it_parts_a_list_in_its_order_and_keeps_every_member() -> Result<(), EvaluationError> {
        let source = list(&[
            effect("retract", "x"),
            effect("assert", "b"),
            text("loose"),
            effect("assert", "a"),
            effect("assert", "b"),
        ]);
        let found = rows(&over(asserts("fact")), bound(&[("source", source)])).await?;
        assert_eq!(
            found[0].value_of("member"),
            Some(&list(&[
                effect("assert", "b"),
                effect("assert", "a"),
                effect("assert", "b")
            ]))
        );
        assert_eq!(
            found[0].value_of("rest"),
            Some(&list(&[effect("retract", "x"), text("loose")]))
        );
        for (empty, others) in [
            (list(&[]), list(&[text("a")])),
            (set(&[]), set(&[text("a")])),
        ] {
            let found = rows(&over(asserts("fact")), bound(&[("source", others.clone())])).await?;
            assert_eq!(found[0].value_of("member"), Some(&empty));
            assert_eq!(found[0].value_of("rest"), Some(&others));
            let found = rows(&over(asserts("fact")), bound(&[("source", empty.clone())])).await?;
            assert_eq!(found[0].value_of("member"), Some(&empty));
            assert_eq!(found[0].value_of("rest"), Some(&empty));
        }
        Ok(())
    }

    /// A variable of the pattern is the pattern's own: a row that binds
    /// one of its name does not change which members fit, and one
    /// written twice takes the same value both times.
    #[dialog_common::test]
    async fn it_reads_the_variables_of_its_pattern_as_the_patterns_own()
    -> Result<(), EvaluationError> {
        let source = set(&[effect("assert", "b"), effect("assert", "c"), text("a")]);
        let partition = over(asserts("fact"));
        let found = rows(
            &partition,
            bound(&[("source", source.clone()), ("fact", text("b"))]),
        )
        .await?;
        assert_eq!(
            found[0].value_of("member"),
            Some(&set(&[effect("assert", "b"), effect("assert", "c")]))
        );
        // Whatever it is called, it is one constraint.
        assert_eq!(partition, over(asserts("other")));
        assert_eq!(
            partition.by(),
            &Pattern::tuple([
                Pattern::Term(Term::Constant(text("assert"))),
                Pattern::Term(Term::blank())
            ])
        );
        assert!(partition.parameters().get("fact").is_none());

        let twins = over(Pattern::tuple([var("same"), var("same")]));
        let pairs = list(&[
            list(&[text("a"), text("a")]),
            list(&[text("a"), text("b")]),
            list(&[text("c"), text("c")]),
        ]);
        let found = rows(&twins, bound(&[("source", pairs)])).await?;
        assert_eq!(
            found[0].value_of("member"),
            Some(&list(&[
                list(&[text("a"), text("a")]),
                list(&[text("c"), text("c")])
            ]))
        );
        assert_eq!(twins, over(Pattern::tuple([var("x"), var("x")])));
        assert_ne!(twins, over(Pattern::tuple([var("x"), var("y")])));
        Ok(())
    }

    /// A row that binds `match` or `rest` already is kept where it
    /// binds what the partition gives, and dropped otherwise. A value
    /// that is neither a list nor a set is parted into nothing, and an
    /// unbound `of` is the planner's error.
    #[dialog_common::test]
    async fn it_keeps_a_row_only_where_its_bindings_are_what_it_gives()
    -> Result<(), EvaluationError> {
        let source = set(&[text("a"), effect("assert", "b")]);
        let partition = over(asserts("fact"));
        let same = bound(&[
            ("source", source.clone()),
            ("member", set(&[effect("assert", "b")])),
            ("rest", set(&[text("a")])),
        ]);
        assert_eq!(rows(&partition, same).await?.len(), 1);
        let other = bound(&[("source", source.clone()), ("rest", set(&[]))]);
        assert!(rows(&partition, other).await?.is_empty());
        // The members as a list are not the set of them.
        let listed = bound(&[
            ("source", source),
            ("member", list(&[effect("assert", "b")])),
        ]);
        assert!(rows(&partition, listed).await?.is_empty());

        let map: Value = Composite::map([(text("k"), text("v"))])
            .expect("a map")
            .into();
        for no_collection in [text("assert"), map] {
            assert!(
                rows(&partition, bound(&[("source", no_collection)]))
                    .await?
                    .is_empty()
            );
        }
        let unbound = rows(&partition, Match::new()).await;
        assert!(matches!(
            unbound,
            Err(EvaluationError::UnboundVariable { variable_name }) if variable_name == "source"
        ));
        Ok(())
    }

    /// Written, a partition is a constraint named `collection/partition`
    /// with its pattern under `by`, and reads back as it was written.
    /// What a peer wrote with its variables named reads as the
    /// constraint an author makes.
    #[dialog_common::test]
    fn it_is_written_with_its_pattern_under_by() {
        let premise = Proposition::Constraint(Constraint::Partition(over(asserts("fact"))));
        let written = serde_json::to_value(&premise).expect("written");
        assert_eq!(
            written,
            serde_json::json!({
                "assert": "collection/partition",
                "where": {
                    "of": { "?": { "name": "source" } },
                    "by": { "match": { "tuple": [{ "text:": "assert" }, { "?": {} }] } },
                    "match": { "?": { "name": "member" } },
                    "rest": { "?": { "name": "rest" } },
                },
            })
        );
        let read: Proposition = serde_json::from_value(written).expect("reads back");
        assert_eq!(read, premise);

        let named = serde_json::json!({
            "assert": "collection/partition",
            "where": {
                "of": { "?": { "name": "source" } },
                "by": { "match": { "tuple": [{ "text:": "assert" }, { "?": { "name": "f" } }] } },
                "match": { "?": { "name": "member" } },
                "rest": { "?": { "name": "rest" } },
            },
        });
        let read: Proposition = serde_json::from_value(named).expect("reads");
        assert_eq!(read, premise);

        // A partition with no pattern is refused as the constraint it
        // is named, not read as a formula.
        let missing = serde_json::json!({
            "assert": "collection/partition",
            "where": { "of": { "?": { "name": "source" } } },
        });
        let error = serde_json::from_value::<Proposition>(missing)
            .expect_err("refused")
            .to_string();
        assert!(error.contains("`collection/partition`"), "{error}");
    }

    fn concept(field: &str, the: &str, declared: &str) -> ConceptDescriptor {
        serde_json::from_value(serde_json::json!({
            "with": { field: { "the": the, "as": declared, "cardinality": "many" } }
        }))
        .expect("a concept")
    }

    /// `asserts(this, asserts) :- effects(this, effects),
    /// partition(effects, by) -> (asserts, _)`.
    fn rule(by: Pattern, of: &str) -> Result<DeductiveRule, TypeError> {
        DeductiveRule::unstored(
            concept("asserts", "change/asserts", "composite:list"),
            vec![
                reading(
                    the!("change/effects"),
                    Term::var("this"),
                    Term::var("effects"),
                    None,
                ),
                Premise::from(Constraint::Partition(Partition::new(
                    Term::var(of),
                    by,
                    Term::var("asserts"),
                    Term::blank(),
                ))),
            ],
        )
    }

    /// A partition of a blank would part nothing any row holds, and is
    /// refused where the rule is made.
    #[dialog_common::test]
    fn it_refuses_a_partition_of_a_blank() {
        let refused = DeductiveRule::unstored(
            concept("asserts", "change/asserts", "composite:list"),
            vec![
                reading(
                    the!("change/effects"),
                    Term::var("this"),
                    Term::var("asserts"),
                    None,
                ),
                Premise::from(Constraint::Partition(Partition::new(
                    Term::blank(),
                    asserts("fact"),
                    Term::blank(),
                    Term::blank(),
                ))),
            ],
        );
        assert!(
            matches!(&refused, Err(TypeError::BlankInput { .. })),
            "{refused:?}"
        );
    }

    /// No definition says a partition, so a rule that holds one is refused
    /// where it is made to be stored.
    #[dialog_common::test]
    fn it_is_said_by_no_definition() {
        let engine = rule(asserts("fact"), "effects").expect("compiles");
        let refused = engine.defined();
        assert!(
            matches!(&refused, Err(TypeError::NoDefinition { .. })),
            "{refused:?}"
        );
    }

    /// A rule that holds a partition is written out and read back, and is
    /// one rule whatever the variables of its pattern are called: two
    /// rules that part by different patterns are two. A rule that parts
    /// a variable nothing binds is refused where it is made.
    #[dialog_common::test]
    fn it_is_one_rule_whatever_the_variables_of_its_pattern_are_called() {
        let first = rule(asserts("fact"), "effects").expect("compiles");
        let stored = first.encode();
        let decoded = DeductiveRule::read_unstored(&stored).expect("the body reads back");
        assert_eq!(decoded.this(), first.this());
        assert_eq!(decoded.encode(), stored);

        let renamed = rule(asserts("other"), "effects").expect("compiles");
        assert_eq!(renamed.this(), first.this());
        assert_eq!(renamed.encode(), stored);
        // Named as a variable of the rule is, it is still the
        // pattern's own.
        let shadowing = rule(asserts("effects"), "effects").expect("compiles");
        assert_eq!(shadowing.this(), first.this());

        let other = rule(
            Pattern::tuple([Pattern::Term(Term::Constant(text("retract"))), var("fact")]),
            "effects",
        )
        .expect("compiles");
        assert_ne!(other.this(), first.this());

        let unbound = rule(asserts("fact"), "nothing");
        assert!(
            matches!(&unbound, Err(TypeError::RequiredBindings { required })
                if format!("{required:?}").contains("nothing")),
            "{unbound:?}"
        );
    }
}
