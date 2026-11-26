//! The stored spelling of a premise that reads an attribute directly.
//!
//! A concept premise reads a concept's fields by name. An attribute
//! premise reads one relation's claims: its relation may be a variable
//! (a read of every relation of an entity), and it can bind a claim's
//! cause and the layer it came from, neither of which a concept field
//! binds. So it has a spelling of its own, told apart from a concept
//! premise by `the` where a concept premise has `with`:
//!
//! ```json
//! { "assert": { "the": <relation term>, "cardinality": "one" | "many",
//!               "pick": { "aggregate": .., "listed": [..] },
//!               "optional": true },
//!   "where": { "of": <term>, "is": <term>, "cause": <term>, "in": <term> } }
//! ```
//!
//! `pick` is present for a read that elects one claim of a cell by a
//! selective aggregator, `optional` for a read that answers a row with no
//! value, `cause` and `in` when they are not the plain blank.

use serde::{Deserialize, Serialize};

use crate::attribute::Relation;
use crate::optional::OptionalAttributeQuery;
use crate::selective::Ranking;
use crate::types::{Any, Typed};
use crate::{AttributeQuery, Cardinality, Entity, Term};
use dialog_corpus::Cause;

/// An attribute premise as it is spelled.
#[derive(Serialize, Deserialize)]
pub(super) struct Spelling {
    assert: Head,
    #[serde(rename = "where")]
    terms: Terms,
}

/// The relation read and how its claims are read.
#[derive(Serialize, Deserialize)]
struct Head {
    the: Term<Relation>,
    cardinality: Arity,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pick: Option<Ranking>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    optional: bool,
}

/// How many claims of a cell a read answers.
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Arity {
    One,
    Many,
}

/// The terms a read binds.
#[derive(Serialize, Deserialize)]
struct Terms {
    of: Term<Entity>,
    is: Term<Any>,
    #[serde(default = "Term::blank", skip_serializing_if = "plain_blank")]
    cause: Term<Cause>,
    #[serde(
        rename = "in",
        default = "Term::blank",
        skip_serializing_if = "plain_blank"
    )]
    layer: Term<Entity>,
}

/// Whether `term` is the blank a read without that term carries, which
/// the spelling leaves out. A blank carrying a type is spelled.
fn plain_blank<T: Typed>(term: &Term<T>) -> bool
where
    Term<T>: PartialEq,
{
    *term == Term::blank()
}

impl Spelling {
    /// The spelling of `query`, read optionally when `optional`.
    pub(super) fn of(query: &AttributeQuery, optional: bool) -> Self {
        let (cardinality, pick) = match query {
            AttributeQuery::All(_) => (Arity::Many, None),
            AttributeQuery::Only(only) => (Arity::One, only.ranking().cloned()),
        };
        Spelling {
            assert: Head {
                the: query.the().clone(),
                cardinality,
                pick,
                optional,
            },
            terms: Terms {
                of: query.of().clone(),
                is: query.is().clone(),
                cause: query.cause().clone(),
                layer: query.layer().clone(),
            },
        }
    }

    /// The attribute read spelled, and whether it is optional.
    pub(super) fn read(self) -> Read {
        let Spelling { assert, terms } = self;
        let cardinality = match assert.cardinality {
            Arity::One => Cardinality::One,
            Arity::Many => Cardinality::Many,
        };
        if assert.optional {
            let query = OptionalAttributeQuery::new(
                assert.the,
                terms.of,
                terms.is,
                terms.cause,
                Some(cardinality),
            )
            .with_layer(terms.layer);
            Read::Optional(match assert.pick {
                Some(ranking) => query.ranked(ranking),
                None => query,
            })
        } else {
            let query = AttributeQuery::new(
                assert.the,
                terms.of,
                terms.is,
                terms.cause,
                Some(cardinality),
            )
            .with_layer(terms.layer);
            Read::Scan(match assert.pick {
                Some(ranking) => query.ranked(ranking),
                None => query,
            })
        }
    }
}

/// An attribute read, as a spelling reads back.
pub(super) enum Read {
    /// A read of every claim, or of the one a cell elects.
    Scan(AttributeQuery),
    /// A read that answers a row with no value.
    Optional(OptionalAttributeQuery),
}

#[cfg(test)]
pub(crate) mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use crate::optional::OptionalAttributeQuery;
    use crate::proposition::Proposition;
    use crate::selective::{Ranking, Selective};
    use crate::types::Any;
    use crate::{AttributeQuery, Cardinality, Entity, Term, Value, the};
    use dialog_corpus::Cause;

    /// Every combination of what an attribute read can bind and how it
    /// reads, small enough to name each case: the relation constant or
    /// a variable, the entity a variable or constant, the value a
    /// variable, blank or constant, the cause blank or a variable, the
    /// layer blank, a variable or constant, one or many claims, a pick
    /// for a read of one, and optional or not.
    pub(crate) fn every_read() -> Vec<(String, Proposition)> {
        let alice: Entity = "id:alice".parse().expect("an entity");
        let layer: Entity = "id:layer".parse().expect("an entity");
        let relations = [
            ("the=const", Term::from(the!("person/name"))),
            ("the=var", Term::var("the")),
        ];
        let entities = [
            ("of=var", Term::<Entity>::var("this")),
            ("of=const", Term::<Entity>::from(alice.clone())),
        ];
        let values = [
            ("is=var", Term::<Any>::var("name")),
            ("is=blank", Term::<Any>::blank()),
            ("is=const", Term::<Any>::constant("Alice".to_string())),
        ];
        let causes = [
            ("cause=blank", Term::<Cause>::blank()),
            ("cause=var", Term::<Cause>::var("cause")),
        ];
        let layers = [
            ("in=blank", Term::<Entity>::blank()),
            ("in=var", Term::<Entity>::var("layer")),
            ("in=const", Term::<Entity>::from(layer.clone())),
        ];
        let reads = [
            ("many", Some(Cardinality::Many), None),
            ("one", Some(Cardinality::One), None),
            (
                "one+max",
                Some(Cardinality::One),
                Some(Ranking::new(Selective::Max, Vec::new())),
            ),
            (
                "one+top",
                Some(Cardinality::One),
                Some(Ranking::new(
                    Selective::Top,
                    vec![Value::String("low".into()), Value::String("high".into())],
                )),
            ),
        ];
        let mut every = Vec::new();
        for (the_name, the) in &relations {
            for (of_name, of) in &entities {
                for (is_name, is) in &values {
                    for (cause_name, cause) in &causes {
                        for (in_name, layer) in &layers {
                            for (read_name, cardinality, ranking) in &reads {
                                for optional in [false, true] {
                                    let name = format!(
                                        "{the_name} {of_name} {is_name} {cause_name} {in_name} {read_name} optional={optional}"
                                    );
                                    let proposition = if optional {
                                        let query = OptionalAttributeQuery::new(
                                            the.clone(),
                                            of.clone(),
                                            is.clone(),
                                            cause.clone(),
                                            *cardinality,
                                        )
                                        .with_layer(layer.clone());
                                        let query = match ranking {
                                            Some(ranking) => query.ranked(ranking.clone()),
                                            None => query,
                                        };
                                        Proposition::OptionalAttribute(Box::new(query))
                                    } else {
                                        let query = AttributeQuery::new(
                                            the.clone(),
                                            of.clone(),
                                            is.clone(),
                                            cause.clone(),
                                            *cardinality,
                                        )
                                        .with_layer(layer.clone());
                                        let query = match ranking {
                                            Some(ranking) => query.ranked(ranking.clone()),
                                            None => query,
                                        };
                                        Proposition::Attribute(Box::new(query))
                                    };
                                    every.push((name, proposition));
                                }
                            }
                        }
                    }
                }
            }
        }
        every
    }

    /// Every attribute read spells as stored bytes and reads back as the
    /// read it was: what it reads back spells again to the same bytes,
    /// so nothing the spelling holds is lost or changed. (Two reads of
    /// one spelling differ only in the private variable each query names
    /// its rows by, which nothing stores.)
    #[dialog_common::test]
    fn it_reads_back_every_attribute_read_from_its_stored_spelling() {
        for (name, proposition) in every_read() {
            let bytes = serde_ipld_dagcbor::to_vec(&proposition)
                .unwrap_or_else(|error| panic!("{name}: spells: {error}"));
            let read: Proposition = serde_ipld_dagcbor::from_slice(&bytes)
                .unwrap_or_else(|error| panic!("{name}: reads back: {error}"));
            assert_eq!(
                serde_ipld_dagcbor::to_vec(&read).expect("spells again"),
                bytes,
                "{name}: spells again to the same bytes"
            );
        }
    }

    /// The same holds through the notation's JSON.
    #[dialog_common::test]
    fn it_reads_back_every_attribute_read_from_its_json_spelling() {
        for (name, proposition) in every_read() {
            let json = serde_json::to_value(&proposition)
                .unwrap_or_else(|error| panic!("{name}: spells: {error}"));
            let read: Proposition = serde_json::from_value(json.clone())
                .unwrap_or_else(|error| panic!("{name}: reads back: {error}"));
            assert_eq!(
                serde_json::to_value(&read).expect("spells again"),
                json,
                "{name}: spells again to the same JSON"
            );
        }
    }
}
