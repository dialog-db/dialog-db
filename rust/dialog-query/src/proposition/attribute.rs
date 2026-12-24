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
//!   "where": { "of": <term>, "is": <term>, "cause": <term>, "in": <term>,
//!              "deduced": <term>, "by": <term> } }
//! ```
//!
//! `pick` is present for a read that elects one claim of a cell by a
//! selective aggregator, `optional` for a read that answers a row with no
//! value, `cause`, `in`, `deduced` and `by` when they are not the plain
//! blank. `deduced` says whether a fact was deduced: `true` reads deduced
//! facts only, `false` written facts only, a variable both, binding which
//! each row is; left out, both. `by` asks which rule a fact came through:
//! a variable is bound to the entity of the rule that deduced each fact,
//! an entity reads the facts that rule deduced, and either reads deduced
//! facts alone; left out, the read does not ask.

use serde::{Deserialize, Serialize, de};

use crate::attribute::Relation;
use crate::optional::OptionalAttributeQuery;
use crate::selective::Ranking;
use crate::types::{Any, Typed};
use crate::{AttributeQuery, Cardinality, Entity, Term};

/// An attribute premise as it is spelled.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Spelling {
    assert: Head,
    #[serde(rename = "where")]
    terms: Terms,
}

/// The relation read and how its claims are read.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
#[serde(deny_unknown_fields)]
struct Terms {
    of: Term<Entity>,
    is: Term<Any>,
    #[serde(default = "Term::blank", skip_serializing_if = "plain_blank")]
    cause: Term<Vec<u8>>,
    #[serde(
        rename = "in",
        default = "Term::blank",
        skip_serializing_if = "plain_blank"
    )]
    layer: Term<Entity>,
    #[serde(
        default = "Term::blank",
        skip_serializing_if = "plain_blank",
        deserialize_with = "boolean"
    )]
    deduced: Term<bool>,
    #[serde(
        default = "Term::blank",
        skip_serializing_if = "plain_blank",
        deserialize_with = "rule"
    )]
    by: Term<Entity>,
}

/// A `by` term as stored: a variable, or a constant that is an entity.
/// Any other constant is refused, as an unknown key is: no rule is
/// named by it.
fn rule<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Term<Entity>, D::Error> {
    let term = Term::<Entity>::deserialize(deserializer)?;
    match &term {
        Term::Constant(value) if !matches!(value, crate::Value::Entity(_)) => {
            Err(de::Error::custom(format!(
                "`by` is a rule's entity or a variable, not {value:?}"
            )))
        }
        _ => Ok(term),
    }
}

/// A `deduced` term as stored: a variable, or a constant that is a
/// boolean. Any other constant is refused, as an unknown key is: read
/// as it is, it would answer as neither.
fn boolean<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Term<bool>, D::Error> {
    let term = Term::<bool>::deserialize(deserializer)?;
    match &term {
        Term::Constant(value) if !matches!(value, crate::Value::Boolean(_)) => {
            Err(de::Error::custom(format!(
                "`deduced` is true, false or a variable, not {value:?}"
            )))
        }
        _ => Ok(term),
    }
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
                deduced: query.deduced().clone(),
                by: query.by().clone(),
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
            .with_layer(terms.layer)
            .with_deduced(terms.deduced)
            .with_by(terms.by);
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
            .with_layer(terms.layer)
            .with_deduced(terms.deduced)
            .with_by(terms.by);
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
            ("cause=blank", Term::<Vec<u8>>::blank()),
            ("cause=var", Term::<Vec<u8>>::var("cause")),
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

    /// A spelling of an attribute read holding a key this release does
    /// not know is refused, not read with the key dropped: a later
    /// release that gives a read a new key gives it a new meaning, and a
    /// read that ignored it would answer as another read under the same
    /// body. Refused in the head, in the terms and beside them, and a
    /// stored body holding one is undecodable.
    #[dialog_common::test]
    fn it_refuses_an_attribute_read_with_a_key_it_does_not_know() {
        use crate::DeductiveRule;
        use crate::rule::body;
        let read = || {
            serde_json::json!({
                "assert": { "the": "person/name", "cardinality": "many" },
                "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "name" } } }
            })
        };
        assert!(serde_json::from_value::<Proposition>(read()).is_ok());
        let mut head = read();
        head["assert"]["extra"] = serde_json::json!(true);
        let mut terms = read();
        terms["where"]["extra"] = serde_json::json!({ "?": { "name": "x" } });
        let mut beside = read();
        beside["extra"] = serde_json::json!(true);
        for (place, spelled) in [("head", head), ("terms", terms), ("beside", beside)] {
            let refused = serde_json::from_value::<Proposition>(spelled.clone())
                .err()
                .unwrap_or_else(|| panic!("{place}: an unknown key is refused"));
            assert!(
                refused.to_string().contains("unknown field `extra`"),
                "{place}: refused for the key: {refused}"
            );
            let rule = serde_json::json!({
                "deduce": { "with": { "name": { "the": "person.display/name", "as": "text:" } } },
                "when": [spelled]
            });
            let body = body::encode_as(body::TERMS_FORMAT, &rule).expect("a body");
            assert!(
                matches!(
                    DeductiveRule::read(&body),
                    Err(body::BodyError::Undecodable(reason))
                        if reason.contains("unknown field `extra`")
                ),
                "{place}: a stored body holding it is undecodable"
            );
        }
    }

    /// `deduced` is spelled beside `cause` and `in`, left out when blank,
    /// and read back as it was: a constant either way, or a variable. A
    /// read that leaves it out spells as it did before the key existed,
    /// so a body stored before reads as it did and keeps its bytes.
    #[dialog_common::test]
    fn it_spells_whether_a_read_asks_for_deduced_facts() {
        let read = |deduced: Option<serde_json::Value>| {
            let mut read = serde_json::json!({
                "assert": { "the": "person/name", "cardinality": "many" },
                "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "name" } } }
            });
            if let Some(deduced) = deduced {
                read["where"]["deduced"] = deduced;
            }
            read
        };
        let plain = serde_json::from_value::<Proposition>(read(None)).expect("a read");
        let Proposition::Attribute(query) = &plain else {
            panic!("an attribute read");
        };
        assert_eq!(query.deduced(), &Term::<bool>::blank());
        assert!(
            serde_json::to_value(&plain).expect("spells")["where"]
                .get("deduced")
                .is_none(),
            "a read that does not ask spells no `deduced`"
        );
        for (spelled, expected) in [
            (serde_json::json!(true), Term::<bool>::from(true)),
            (serde_json::json!(false), Term::<bool>::from(false)),
            (
                serde_json::json!({ "?": { "name": "made" } }),
                Term::<bool>::var("made"),
            ),
        ] {
            let json = read(Some(spelled.clone()));
            let proposition = serde_json::from_value::<Proposition>(json.clone())
                .unwrap_or_else(|error| panic!("{spelled}: reads: {error}"));
            let Proposition::Attribute(query) = &proposition else {
                panic!("{spelled}: an attribute read");
            };
            assert_eq!(query.deduced(), &expected, "{spelled}");
            let spelled_again = serde_json::to_value(&proposition).expect("spells");
            let Proposition::Attribute(again) =
                serde_json::from_value::<Proposition>(spelled_again).expect("reads again")
            else {
                panic!("{spelled}: an attribute read again");
            };
            assert_eq!(
                again.deduced(),
                &expected,
                "{spelled}: spells as it was read"
            );
            let bytes = serde_ipld_dagcbor::to_vec(&proposition).expect("spells");
            let again: Proposition = serde_ipld_dagcbor::from_slice(&bytes).expect("reads back");
            assert_eq!(
                serde_ipld_dagcbor::to_vec(&again).expect("spells again"),
                bytes,
                "{spelled}: the stored bytes read back"
            );
        }
        let wrong = read(Some(serde_json::json!("yes")));
        assert!(
            serde_json::from_value::<Proposition>(wrong).is_err(),
            "a `deduced` that is no boolean is refused"
        );
    }

    /// `by` is spelled beside `deduced`, left out when blank, and read
    /// back as it was: a rule's entity, or a variable. A read that leaves
    /// it out spells as it did before the key existed, so a body stored
    /// before reads as it did and keeps its bytes.
    #[dialog_common::test]
    fn it_spells_the_rule_a_read_asks_for() {
        let read = |by: Option<serde_json::Value>| {
            let mut read = serde_json::json!({
                "assert": { "the": "person/name", "cardinality": "many" },
                "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "name" } } }
            });
            if let Some(by) = by {
                read["where"]["by"] = by;
            }
            read
        };
        let plain = serde_json::from_value::<Proposition>(read(None)).expect("a read");
        let Proposition::Attribute(query) = &plain else {
            panic!("an attribute read");
        };
        assert_eq!(query.by(), &Term::<Entity>::blank());
        assert!(
            serde_json::to_value(&plain).expect("spells")["where"]
                .get("by")
                .is_none(),
            "a read that does not ask spells no `by`"
        );
        let rule: Entity = "rule:2dK3MnXUamtyEgco8PMqsPVBkqX9rEGdQqgGpvkPzzna"
            .parse()
            .expect("an entity");
        for (spelled, expected) in [
            (
                serde_json::json!({ "entity:": rule.to_string() }),
                Term::<Entity>::from(rule.clone()),
            ),
            (
                serde_json::json!({ "?": { "name": "through" } }),
                Term::<Entity>::var("through"),
            ),
        ] {
            let json = read(Some(spelled.clone()));
            let proposition = serde_json::from_value::<Proposition>(json.clone())
                .unwrap_or_else(|error| panic!("{spelled}: reads: {error}"));
            let Proposition::Attribute(query) = &proposition else {
                panic!("{spelled}: an attribute read");
            };
            assert_eq!(query.by(), &expected, "{spelled}");
            let spelled_again = serde_json::to_value(&proposition).expect("spells");
            let Proposition::Attribute(again) =
                serde_json::from_value::<Proposition>(spelled_again).expect("reads again")
            else {
                panic!("{spelled}: an attribute read again");
            };
            assert_eq!(again.by(), &expected, "{spelled}: spells as it was read");
            let bytes = serde_ipld_dagcbor::to_vec(&proposition).expect("spells");
            let again: Proposition = serde_ipld_dagcbor::from_slice(&bytes).expect("reads back");
            assert_eq!(
                serde_ipld_dagcbor::to_vec(&again).expect("spells again"),
                bytes,
                "{spelled}: the stored bytes read back"
            );
        }
        let wrong = read(Some(serde_json::json!("some rule")));
        assert!(
            serde_json::from_value::<Proposition>(wrong).is_err(),
            "a `by` that is no entity is refused"
        );
    }

    /// A blank carrying a type is spelled with it and read back with it,
    /// not as the plain blank, in each position whose term can carry
    /// one: the value, the entity and the layer. A cause's term has a
    /// fixed type, so a blank of it is the plain blank.
    #[dialog_common::test]
    fn it_keeps_a_typed_blank_through_its_spelling() {
        use crate::corpus::Type as ValueType;
        use crate::type_system::Type;
        let value = Term::<Any>::blank().with_kind(Type::from(ValueType::String));
        let entity = Term::<Entity>::blank().with_kind(Type::from(ValueType::Entity).optional());
        let layer = Term::<Entity>::blank().with_kind(Type::from(ValueType::Entity).optional());
        assert_ne!(
            value,
            Term::<Any>::blank(),
            "a typed value blank is not the plain one"
        );
        assert_ne!(
            entity,
            Term::<Entity>::blank(),
            "nor is a typed entity blank"
        );
        let query = AttributeQuery::new(
            Term::from(the!("person/name")),
            entity.clone(),
            value.clone(),
            Term::blank(),
            Some(Cardinality::Many),
        )
        .with_layer(layer.clone());
        let proposition = Proposition::Attribute(Box::new(query));
        for (encoding, read) in [
            (
                "dag-cbor",
                serde_ipld_dagcbor::from_slice::<Proposition>(
                    &serde_ipld_dagcbor::to_vec(&proposition).expect("spells"),
                )
                .expect("reads back"),
            ),
            (
                "json",
                serde_json::from_value::<Proposition>(
                    serde_json::to_value(&proposition).expect("spells"),
                )
                .expect("reads back"),
            ),
        ] {
            let Proposition::Attribute(read) = read else {
                panic!("{encoding}: an attribute read");
            };
            assert_eq!(
                read.is(),
                &value,
                "{encoding}: the value's blank keeps its type"
            );
            assert_eq!(
                read.of(),
                &entity,
                "{encoding}: the entity's blank keeps its type"
            );
            assert_eq!(
                read.layer(),
                &layer,
                "{encoding}: the layer's blank keeps its type"
            );
        }
        assert_eq!(
            Term::<Vec<u8>>::blank().with_kind(Type::from(ValueType::Entity)),
            Term::<Vec<u8>>::blank(),
            "a cause's blank carries no type of its own"
        );
    }
}
