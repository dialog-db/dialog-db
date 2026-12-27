//! A bound its author writes in a type ("an integer at least 5") holds
//! back every value outside it (dialog-db/dialog-db#1255). It is checked of
//! the value that is read: elected first, and taken as the type reads it,
//! so a newest 3 is not replaced by an older 7, and 5.5 read as an integer
//! is 5. A bound the planner works out from a comparison stays its own.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::error::TypeError;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::write::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, DeductiveRule, Parameters, Relation, Term,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

/// What each thing holds in `demo.t/value`, oldest first: one value to an
/// entity, so the last written is the one a read elects.
fn held() -> Vec<(&'static str, Vec<Value>)> {
    vec![
        ("t:zero", vec![Value::UnsignedInt(0)]),
        ("t:five", vec![Value::UnsignedInt(5)]),
        ("t:seven", vec![Value::SignedInt(7)]),
        ("t:fell", vec![Value::UnsignedInt(7), Value::UnsignedInt(3)]),
        ("t:rose", vec![Value::UnsignedInt(3), Value::UnsignedInt(7)]),
        ("t:below", vec![Value::Float(4.5)]),
        ("t:above", vec![Value::Float(5.5)]),
        ("t:text", vec![Value::String("7".into())]),
    ]
}

/// A rule concluding `demo.t/kept` of what it reads of `demo.t/value`.
fn keeping(
    declared: Option<&str>,
    typed: Option<Json>,
    more: Json,
) -> Result<DeductiveRule, TypeError> {
    let mut read = json!({ "the": "demo.t/value" });
    if let Some(declared) = declared {
        read["as"] = json!(declared);
    }
    let mut value = json!({ "name": "value" });
    if let Some(typed) = typed {
        value["type"] = typed;
    }
    let mut rule = json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [{
            "assert": { "with": { "value": read } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": value } }
        }]
    });
    for premise in more["when"].as_array().into_iter().flatten() {
        rule["when"]
            .as_array_mut()
            .expect("a list")
            .push(premise.clone());
    }
    if let Some(unless) = more.get("unless") {
        rule["unless"] = unless.clone();
    }
    serde_json::from_value::<DeductiveRuleDescriptor>(rule)
        .expect("the rule reads")
        .compile()
}

/// A rule whose head writes `demo.t/kept`, its value typed `typed` there and
/// nowhere else.
fn heading(typed: Json) -> Result<DeductiveRule, TypeError> {
    serde_json::from_value::<DeduceDescriptor>(json!({
        "deduce": [{
            "attribute": { "the": "demo.t/kept" },
            "of": { "?": { "name": "this" } },
            "is": { "?": { "name": "value", "type": typed } }
        }],
        "when": [{
            "assert": { "with": { "value": { "the": "demo.t/value" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } }
            }
        }]
    }))
    .expect("the rule reads")
    .compile()
}

/// A rule concluding of each thing its `demo.t/name`, where its
/// `demo.t/value`, read as `value` into nothing the rule uses again, may be
/// missing with `optional`.
fn naming(value: Json, optional: bool) -> Result<DeductiveRule, TypeError> {
    let mut held = json!({ "the": "demo.t/value" });
    if optional {
        held["optional"] = json!(true);
    }
    serde_json::from_value::<DeductiveRuleDescriptor>(json!({
        "deduce": { "with": { "value": { "the": "demo.t/kept" } } },
        "when": [{
            "assert": { "with": { "name": { "the": "demo.t/name" }, "held": held } },
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "value" } },
                "held": value
            }
        }]
    }))
    .expect("the rule reads")
    .compile()
}

/// The `type` premise: `value` is of `is`.
fn of_type(is: Json) -> Json {
    json!({ "assert": "type", "where": { "of": { "?": { "name": "value" } }, "is": is } })
}

fn asking() -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "value": { "the": "demo.t/kept" } } }),
        )?,
        terms,
    })
}

type Rows = BTreeMap<String, String>;

fn rows(answers: &[ConceptConclusion]) -> Rows {
    answers
        .iter()
        .map(|row| {
            let value = row
                .source()
                .value_of("value")
                .expect("each row has a value");
            (row.entity().to_string(), format!("{value:?}"))
        })
        .collect()
}

fn expected(rows: &[(&str, Value)]) -> Rows {
    rows.iter()
        .map(|(this, value)| (String::from(*this), format!("{value:?}")))
        .collect()
}

/// What `rule` keeps of [`held`], asked afresh and of a subscription open
/// since before the first value, which are to agree after every commit. The
/// rule arrives as a peer's does.
async fn kept<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: &DeductiveRule,
) -> Result<Rows> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut changes = Changes::new();
    rule.assert(&mut changes);
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;

    let mut subscription = branch.subscribe(asking()?);
    let mut live = Rows::new();
    let held = held();
    let mut fresh = Rows::new();
    for round in 0..2 {
        let mut transaction = branch.transaction();
        for (this, values) in &held {
            let Some(value) = values.get(round) else {
                continue;
            };
            transaction = transaction.assert(AttributeStatement {
                the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
                of: this.parse::<Entity>()?,
                is: value.clone(),
                cardinality: Some(Cardinality::One),
            });
        }
        transaction.commit().publish().perform(session).await?;
        if let Some(change) = subscription.poll(session).await? {
            for this in rows(&change.retracted).keys() {
                live.remove(this);
            }
            live.extend(rows(&change.asserted));
        }
        fresh = rows(
            &branch
                .query()
                .select(asking()?)
                .perform(session)
                .try_vec()
                .await?,
        );
        assert_eq!(live, fresh, "round {round}: live, and asked afresh");
    }
    Ok(fresh)
}

/// The one table: where a bound is written, and what it keeps.
async fn written_bound_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let least = json!({ "type": { "int": {} }, ">=": 5 });
    let above = json!({ "type": { "int": {} }, ">": 5 });
    let below = json!({ "type": { "int": {} }, "<": 5 });
    let between = json!({ "type": { "int": {} }, ">": 0, "<=": 5 });
    let natural = Value::UnsignedInt;
    let integer = Value::SignedInt;

    let at_least = [
        ("t:five", natural(5)),
        ("t:seven", natural(7)),
        ("t:rose", natural(7)),
        ("t:above", natural(5)),
    ];
    let past = [("t:seven", natural(7)), ("t:rose", natural(7))];
    let less = [
        ("t:zero", integer(0)),
        ("t:fell", integer(3)),
        ("t:below", integer(4)),
    ];
    let within = [
        ("t:five", natural(5)),
        ("t:fell", natural(3)),
        ("t:below", natural(4)),
        ("t:above", natural(5)),
    ];
    for (bound, answer) in [
        (&least, &at_least[..]),
        (&above, &past[..]),
        (&below, &less[..]),
        (&between, &within[..]),
    ] {
        for (place, rule) in [
            (
                "a premise",
                keeping(None, None, json!({ "when": [of_type(bound.clone())] }))?,
            ),
            ("a variable", keeping(None, Some(bound.clone()), json!({}))?),
        ] {
            assert_eq!(
                kept(session, peer, &rule).await?,
                expected(answer),
                "{bound} in {place}"
            );
        }
    }

    // Denied what the bound holds of, the rest is kept as it is stored: a
    // number the type only reads as another is not of it.
    let denied = keeping(None, None, json!({ "unless": [of_type(least)] }))?;
    assert_eq!(
        kept(session, peer, &denied).await?,
        expected(&[
            ("t:zero", natural(0)),
            ("t:fell", natural(3)),
            ("t:below", Value::Float(4.5)),
            ("t:above", Value::Float(5.5)),
            ("t:text", Value::String("7".into())),
        ]),
        "unless at least 5"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_holds_a_written_bound_of_the_value_read_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    written_bound_scenario(&session, &peer).await
}

/// Native only: a filesystem needs a directory; the web run of
/// `it_holds_a_written_bound_of_the_value_read_on_a_volatile_branch` pins
/// the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_holds_a_written_bound_of_the_value_read_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    written_bound_scenario(&session, &peer).await
}

/// Where the value is used nowhere else, as a variable or as a blank, a
/// bound on it still decides which things are kept, and one that may be
/// missing still may.
#[dialog_common::test]
async fn it_holds_a_bound_of_a_value_used_nowhere_else() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let required = json!({ "type": { "int": {} }, ">=": 5 });
    let missing = json!({ "type": { "int": {}, "option": {} }, ">=": 5 });
    for name in [json!({ "name": "held" }), json!({})] {
        for (optional, typed, kept) in [
            (false, &required, vec!["t:seven"]),
            (true, &missing, vec!["t:none", "t:seven"]),
        ] {
            let mut held = name.clone();
            held["type"] = typed.clone();
            let rule = naming(json!({ "?": held }), optional)?;
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            let mut transaction = branch.transaction().assert(&rule);
            for (this, value) in [("t:three", Some(3)), ("t:seven", Some(7)), ("t:none", None)] {
                let fact = |the: &str, is: Value| -> Result<AttributeStatement> {
                    Ok(AttributeStatement {
                        the: Relation::from(the.parse::<CorpusRelation>()?),
                        of: this.parse::<Entity>()?,
                        is,
                        cardinality: Some(Cardinality::One),
                    })
                };
                transaction = transaction.assert(fact("demo.t/name", Value::String(this.into()))?);
                if let Some(value) = value {
                    transaction =
                        transaction.assert(fact("demo.t/value", Value::UnsignedInt(value))?);
                }
            }
            transaction.commit().publish().perform(&session).await?;
            let answers = branch
                .query()
                .select(asking()?)
                .perform(&session)
                .try_vec()
                .await?;
            assert_eq!(
                rows(&answers).into_keys().collect::<Vec<_>>(),
                kept,
                "{name}, optional: {optional}"
            );
        }
    }
    Ok(())
}

/// A bound nothing can check is refused when the rule compiles: a value read
/// under `unless`, and one a head writes as a blank.
#[dialog_common::test]
fn it_refuses_a_bound_nothing_can_check() {
    let least = json!({ "type": { "int": {} }, ">=": 5 });
    for value in [
        json!({ "?": { "name": "value", "type": least } }),
        json!({ "?": { "type": least } }),
    ] {
        let denied = keeping(
            None,
            None,
            json!({ "unless": [{
                "assert": { "with": { "value": { "the": "demo.t/other" } } },
                "where": { "this": { "?": { "name": "this" } }, "value": value }
            }] }),
        );
        assert!(
            matches!(denied, Err(TypeError::UncheckedBound { .. })),
            "{value}: {denied:?}"
        );
    }
}

/// A rule keeps the bound as its author wrote it: its body reads back as the
/// rule it is, and running it as two premises gives it no other identity
/// than its own.
#[dialog_common::test]
fn it_stores_a_bound_as_it_is_written() -> Result<()> {
    let least = json!({ "type": { "int": {} }, ">=": 5 });
    let bounded = keeping(None, Some(least.clone()), json!({}))?;
    for rule in [
        &bounded,
        &heading(least.clone())?,
        &keeping(None, None, json!({ "when": [of_type(least)] }))?,
    ] {
        let read = DeductiveRule::decode(&rule.encode()).expect("the body reads back");
        assert_eq!(read.this(), rule.this());
        assert_eq!(read.encode(), rule.encode());
    }
    let plain = keeping(None, Some(json!({ "type": { "int": {} } })), json!({}))?;
    assert_ne!(bounded.this(), plain.this(), "the bound is of the rule");
    assert_eq!(
        bounded.this().to_string(),
        "IDENTITY",
        "the identity the rule had before its bound was held"
    );
    Ok(())
}
