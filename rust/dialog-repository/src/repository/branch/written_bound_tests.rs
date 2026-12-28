//! A bound its author writes in a type ("an integer at least 5") holds
//! back every value outside it (dialog-db/dialog-db#1255). It is checked of
//! the value that is read: elected first, and taken as the type reads it,
//! so a newest 3 is not replaced by an older 7, and 5.5 read as an integer
//! is 5. A bound the planner works out from a comparison stays its own.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, Result};
use dialog_common::ConditionalSend;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Changes, Entity, Relation as CorpusRelation, Statement as _, Value, ValueDataType as Type,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::error::TypeError;
use dialog_query::query::Output as _;
use dialog_query::rule::write::DeduceDescriptor;
use dialog_query::rule::{DeductiveRuleDescriptor, InduceDescriptor};
use dialog_query::type_system::{Primitive, Type as Kind};
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, Claim, ConceptConclusion, DeductiveRule,
    Parameters, Premise, PremiseQuery, Proposition, Relation, Term,
};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, arrive, connect, test_repo};
use crate::rules::source_attr;
use crate::untyped::Untyped;
use crate::{Download, RepositoryExt as _, SiteAddress};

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
    reading("demo.t/kept", json!({ "name": "value" }))
}

/// A query of `the` asked by itself, its value read into `value`.
fn reading(the: &str, value: Json) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert(
        "value".into(),
        serde_json::from_value(json!({ "?": value }))?,
    );
    Ok(ConceptQuery {
        predicate: serde_json::from_value(json!({ "with": { "value": { "the": the } } }))?,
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
    answered(session, peer, Some(rule), asking()?).await
}

/// What `query` answers over [`held`], with `rule` installed or none.
async fn answered<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: Option<&DeductiveRule>,
    query: ConceptQuery,
) -> Result<Rows> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    if let Some(rule) = rule {
        let mut changes = Changes::new();
        rule.assert(&mut changes);
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;
    }

    let mut subscription = branch.subscribe(query.clone());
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
                .select(query.clone())
                .perform(session)
                .try_vec()
                .await?,
        );
        assert_eq!(live, fresh, "round {round}: live, and asked afresh");
    }
    Ok(fresh)
}

/// Whether a value lies at or above five. One that no number is ordered
/// with is not held back.
fn from_five(claim: &Claim) -> bool {
    match claim.is() {
        Value::UnsignedInt(number) => *number >= 5,
        Value::SignedInt(number) => *number >= 5,
        Value::Float(number) => *number >= 5.0,
        _ => true,
    }
}

fn claimed<'a>(claims: impl IntoIterator<Item = &'a Claim>) -> BTreeSet<String> {
    claims
        .into_iter()
        .map(|claim| format!("{} {:?}", claim.of(), claim.is()))
        .collect()
}

/// Of `claims`, those [`from_five`].
fn within(claims: &[Claim]) -> BTreeSet<String> {
    claimed(claims.iter().filter(|claim| from_five(claim)))
}

/// `future` with its type erased: a test that asks this often is more than
/// the compiler lays out in one.
fn untyped<'a, T>(future: impl Future<Output = T> + ConditionalSend + 'a) -> Untyped<'a, T> {
    Box::pin(future)
}

/// An attribute query asked by itself answers what it answers without the
/// bound its value's type states, less the claims outside the bound: of one
/// value to an entity or every one, of an entity known or free, of each type,
/// asked afresh, live, and of a transaction not committed, a value in
/// `session:` among them.
#[dialog_common::test]
async fn it_holds_the_bound_of_an_attribute_query_asked_by_itself() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let the = Relation::from("demo.t/value".parse::<CorpusRelation>()?);
    // One commit's writes: a value in `session:` falls and one stays high.
    let writes = |round: usize| -> Result<Changes> {
        let fact = |this: &str, is: Value| -> Result<AttributeStatement> {
            Ok(AttributeStatement {
                the: the.clone(),
                of: this.parse::<Entity>()?,
                is,
                cardinality: Some(Cardinality::One),
            })
        };
        let mut changes = Changes::new();
        for (this, values) in held() {
            if let Some(value) = values.get(round) {
                fact(this, value.clone())?.assert(&mut changes);
            }
        }
        for (this, values) in [("t:low", [7u128, 2]), ("t:high", [8, 9])] {
            fact(this, Value::UnsignedInt(values[round]))?
                .at("session:".parse::<Entity>()?)
                .assert(&mut changes);
        }
        Ok(changes)
    };
    let kinds = [
        Kind::from(Type::UnsignedInt),
        Kind::from(Type::SignedInt),
        Kind::from(Type::Float),
        Kind::from(Primitive::from(Type::UnsignedInt).union(Primitive::from(Type::SignedInt))),
        Kind::from(Primitive::NUMERIC),
        Kind::from(Primitive::from(Type::SignedInt).union(Primitive::from(Type::String))),
    ];
    let entities = [None, Some("t:fell"), Some("t:rose"), Some("t:low")];
    let mut held_back = 0;
    for kind in kinds {
        // Written as a type states it: the kind keeps its other members.
        let mut stated = serde_json::to_value(&kind)?;
        stated = match stated.get("type") {
            Some(_) => stated,
            None => json!({ "type": stated }),
        };
        stated[">="] = json!(5);
        let bounded: Kind = serde_json::from_value(stated)?;
        assert_eq!(bounded.primitive_part(), kind.primitive_part());
        for cardinality in [Cardinality::One, Cardinality::Many] {
            for entity in entities {
                let query = |kind: &Kind| -> Result<AttributeQuery> {
                    Ok(AttributeQuery::new(
                        Term::from(the.clone()),
                        match entity {
                            Some(this) => Term::from(this.parse::<Entity>()?),
                            None => Term::var("this"),
                        },
                        Term::<Any>::var("value").with_kind(kind.clone()),
                        Term::blank(),
                        Some(cardinality),
                    ))
                };
                let case = format!("{bounded} {cardinality:?} {entity:?}");
                let repo = test_repo(&session, &peer).await;
                let branch = repo.branch("main").open().perform(&session).await?;
                let mut subscription = branch.subscribe(query(&bounded)?);
                let mut live = BTreeSet::new();
                for round in 0..2 {
                    let open = branch.transaction().assert(writes(round)?);
                    let read = open.query();
                    let every = read.select(query(&kind)?);
                    let every = untyped(every.perform(&session).try_vec()).await?;
                    let read = open.query();
                    let answered = read.select(query(&bounded)?);
                    let answered = untyped(answered.perform(&session).try_vec()).await?;
                    held_back += every.len() - within(&every).len();
                    assert_eq!(
                        claimed(&answered),
                        within(&every),
                        "{case}, round {round}, not committed"
                    );
                    untyped(open.commit().publish().perform(&session)).await?;

                    let read = branch.query();
                    let every = read.select(query(&kind)?);
                    let every = untyped(every.perform(&session).try_vec()).await?;
                    let read = branch.query();
                    let answered = read.select(query(&bounded)?);
                    let answered = untyped(answered.perform(&session).try_vec()).await?;
                    assert_eq!(claimed(&answered), within(&every), "{case}, round {round}");
                    if let Some(change) = untyped(subscription.poll(&session)).await? {
                        for gone in claimed(&change.retracted) {
                            live.remove(&gone);
                        }
                        live.extend(claimed(&change.asserted));
                    }
                    assert_eq!(live, within(&every), "{case}, round {round}, live");
                }
            }
        }
    }
    assert!(held_back > 0, "the bound holds something back");
    Ok(())
}

/// A number with a fraction is read by a type of whole numbers as its floor,
/// and held to the bound as it is read: a stored 5.5 is the 5 that `<= 5`
/// keeps. Asked over each number type and pair of them, of one value to an
/// entity and of every one, it is what the query answers without the bound,
/// less what lies outside.
#[dialog_common::test]
async fn it_holds_a_bound_of_the_floor_of_a_number_with_a_fraction() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let the = Relation::from("demo.t/value".parse::<CorpusRelation>()?);
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let mut facts = Changes::new();
    let stored = [4.9, 5.0, 5.5, 5.7, 6.0, 6.2, -4.5, -5.0, -5.5, -6.5];
    let stored = stored.into_iter().map(Value::Float).chain([
        Value::UnsignedInt(5),
        Value::SignedInt(-5),
        Value::UnsignedInt(u128::MAX),
    ]);
    for (at, is) in stored.enumerate() {
        AttributeStatement {
            the: the.clone(),
            of: format!("t:n{at}").parse::<Entity>()?,
            is,
            cardinality: Some(Cardinality::One),
        }
        .assert(&mut facts);
    }
    let commit = branch.transaction().assert(facts).commit().publish();
    untyped(commit.perform(&session)).await?;
    let number = |claim: &Claim| match claim.is() {
        Value::UnsignedInt(number) => *number as f64,
        Value::SignedInt(number) => *number as f64,
        Value::Float(number) => *number,
        other => panic!("{other:?} is no number of these types"),
    };
    let whole = Primitive::from(Type::UnsignedInt).union(Primitive::from(Type::SignedInt));
    let kinds = [
        Kind::from(Type::UnsignedInt),
        Kind::from(Type::SignedInt),
        Kind::from(whole),
        Kind::from(whole.union(Primitive::from(Type::Float))),
    ];
    for kind in kinds {
        let mut stated = serde_json::to_value(&kind)?;
        if stated.get("type").is_none() {
            stated = json!({ "type": stated });
        }
        for bound in [json!(5), json!(5.5), json!(-5), json!(-4.5)] {
            for sign in ["<", "<=", ">", ">="] {
                let mut stated = stated.clone();
                stated[sign] = bound.clone();
                let bounded: Kind = serde_json::from_value(stated)?;
                let limit = bound.as_f64().expect("a number");
                for cardinality in [Cardinality::One, Cardinality::Many] {
                    let query = |kind: &Kind| {
                        AttributeQuery::new(
                            Term::from(the.clone()),
                            Term::var("this"),
                            Term::<Any>::var("value").with_kind(kind.clone()),
                            Term::blank(),
                            Some(cardinality),
                        )
                    };
                    let read = branch.query();
                    let every = read.select(query(&kind));
                    let every = untyped(every.perform(&session).try_vec()).await?;
                    let read = branch.query();
                    let answered = read.select(query(&bounded));
                    let answered = untyped(answered.perform(&session).try_vec()).await?;
                    let kept = every.iter().filter(|claim| match sign {
                        "<" => number(claim) < limit,
                        "<=" => number(claim) <= limit,
                        ">" => number(claim) > limit,
                        _ => number(claim) >= limit,
                    });
                    assert_eq!(
                        claimed(&answered),
                        claimed(kept),
                        "{kind} {sign} {bound} {cardinality:?}"
                    );
                }
            }
        }
    }
    Ok(())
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

    // Asked by itself, a query answers the rows it answers without the bound
    // that lie within it, spelled as it spells them.
    let asked = |typed: Json| reading("demo.t/value", json!({ "name": "value", "type": typed }));
    let every = answered(
        session,
        peer,
        None,
        asked(json!({ "type": { "int": {} } }))?,
    )
    .await?;
    for (bound, answer) in [(&least, &at_least[..]), (&below, &less[..])] {
        let within = expected(answer);
        let kept: Rows = every
            .iter()
            .filter(|(this, _)| within.contains_key(*this))
            .map(|(this, value)| (this.clone(), value.clone()))
            .collect();
        assert_eq!(kept.len(), within.len(), "each is answered without {bound}");
        assert_eq!(
            answered(session, peer, None, asked(bound.clone())?).await?,
            kept,
            "{bound} in a query asked by itself"
        );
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

/// A bound on a value read under `unless` is of what is denied: a thing whose
/// other value lies outside it is kept. So it is however many things are asked
/// (a few are each looked up, many are joined with one read of the relation),
/// as a blank, as a variable, tied to a constant or not, and live.
#[dialog_common::test]
async fn it_denies_by_a_value_within_the_bound_alone() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let least = json!({ "type": { "int": {} }, ">=": 5 });
    let denying = |value: Json| {
        json!({ "unless": [{
            "assert": { "with": { "value": { "the": "demo.t/other" } } },
            "where": { "this": { "?": { "name": "this" } }, "value": value }
        }] })
    };
    let blank = keeping(None, None, denying(json!({ "?": { "type": least } })))?;
    let named = keeping(
        None,
        None,
        denying(json!({ "?": { "name": "value", "type": least } })),
    )?;
    let mut tied = denying(json!({ "?": { "name": "value", "type": least } }));
    tied["when"] = json!([{
        "assert": "==",
        "where": { "this": { "?": { "name": "value" } }, "is": 3 }
    }]);
    let tied = keeping(None, None, tied)?;
    for count in [4u128, 40] {
        // Each thing's own value and its other: one alike and one not, each
        // on either side of the bound.
        let facts: Vec<(String, u128, Option<u128>)> = (0..count)
            .map(|at| {
                let (value, other) = match at % 4 {
                    0 => (3, Some(3)),
                    1 => (7, Some(7)),
                    2 => (3, Some(7)),
                    _ => (7, None),
                };
                (format!("t:{at}"), value, other)
            })
            .collect();
        let kept = |holds: &dyn Fn(u128, Option<u128>) -> bool| -> Vec<String> {
            let mut kept: Vec<String> = facts
                .iter()
                .filter(|(_, value, other)| holds(*value, *other))
                .map(|(this, ..)| this.clone())
                .collect();
            kept.sort();
            kept
        };
        let within = |other: Option<u128>| other.is_some_and(|other| other >= 5);
        for (place, rule, answer) in [
            ("a blank", &blank, kept(&|_, other| !within(other))),
            (
                "a variable",
                &named,
                kept(&|value, other| !(within(other) && other == Some(value))),
            ),
            ("a tied variable", &tied, kept(&|value, _| value == 3)),
        ] {
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            branch
                .transaction()
                .assert(rule)
                .commit()
                .publish()
                .perform(&session)
                .await?;
            let mut subscription = branch.subscribe(asking()?);
            let mut transaction = branch.transaction();
            for (this, value, other) in &facts {
                for (the, is) in [("demo.t/value", Some(*value)), ("demo.t/other", *other)] {
                    let Some(is) = is else { continue };
                    transaction = transaction.assert(AttributeStatement {
                        the: Relation::from(the.parse::<CorpusRelation>()?),
                        of: this.parse::<Entity>()?,
                        is: Value::UnsignedInt(is),
                        cardinality: Some(Cardinality::One),
                    });
                }
            }
            transaction.commit().publish().perform(&session).await?;
            let live = subscription.poll(&session).await?.context("a change")?;
            let fresh = branch
                .query()
                .select(asking()?)
                .perform(&session)
                .try_vec()
                .await?;
            let names = |answers| rows(answers).into_keys().collect::<Vec<_>>();
            assert_eq!(names(&fresh), answer, "{place}, of {count}");
            assert_eq!(names(&live.asserted), answer, "{place}, of {count}, live");
        }
    }
    Ok(())
}

/// A bound says which of the values a type reads are kept, and never which
/// one is read: of a cell that held one value and then another, of every two
/// types, what a bounded type answers is what the type answers less what lies
/// outside, asked by itself or read by a rule. What denies under `unless` is
/// what a rule reads within it, also where the concept declares no type for
/// its field.
#[dialog_common::test]
async fn it_keeps_by_a_bound_what_its_type_reads() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let values = [
        Value::String("0.5".into()),
        Value::SignedInt(-5),
        Value::UnsignedInt(3),
        Value::UnsignedInt(7),
        Value::Float(5.5),
        Value::Float(-0.5),
        Value::Boolean(true),
        Value::Entity("t:other".parse()?),
    ];
    let number = |value: &Value| match value {
        Value::SignedInt(value) => Some(*value as f64),
        Value::UnsignedInt(value) => Some(*value as f64),
        Value::Float(value) => Some(*value),
        _ => None,
    };
    let mut pairs = Vec::new();
    for first in &values {
        for second in &values {
            pairs.push([first.clone(), second.clone()]);
        }
    }
    // A few things are each looked up, and many are joined with one read.
    let few: Vec<_> = [[4, 0], [0, 1], [3, 2], [2, 4]]
        .into_iter()
        .map(|[first, second]: [usize; 2]| [values[first].clone(), values[second].clone()])
        .collect();
    let mut wrong = Vec::new();
    for cells in [few, pairs] {
        for (types, side, bound) in [
            (vec!["uint"], ">=", 5),
            (vec!["uint"], ">", -6),
            (vec!["int", "uint"], "<", 5),
            (vec!["float"], ">=", 5),
            (vec!["int", "text"], ">=", 5),
            (vec!["int", "text", "uint"], ">", 0),
            (vec!["float", "text"], ">=", 5),
        ] {
            let set: serde_json::Map<String, Json> = types
                .iter()
                .map(|word| (word.to_string(), json!({})))
                .collect();
            let open = json!({ "type": set });
            let mut bounded = open.clone();
            bounded[side] = json!(bound);
            let denying = |value: Json| {
                let premise = json!({ "unless": [{
                    "assert": { "with": { "value": { "the": "demo.t/value" } } },
                    "where": { "this": { "?": { "name": "this" } }, "value": value }
                }] });
                keeping(None, None, premise)
            };
            let concept =
                |typed: &Json| reading("demo.t/value", json!({ "name": "value", "type": typed }));
            let mut found: Vec<Rows> = Vec::new();
            for (rule, query) in [
                (None, concept(&open)?),
                (
                    Some(keeping(
                        None,
                        None,
                        json!({ "when": [of_type(open.clone())] }),
                    )?),
                    asking()?,
                ),
                (None, reading("demo.t/value", json!({ "name": "value" }))?),
                (None, concept(&bounded)?),
                (
                    Some(keeping(None, Some(bounded.clone()), json!({}))?),
                    asking()?,
                ),
                (
                    Some(keeping(
                        None,
                        None,
                        json!({ "when": [of_type(bounded.clone())] }),
                    )?),
                    asking()?,
                ),
                (
                    Some(denying(json!({ "?": { "type": bounded } }))?),
                    asking()?,
                ),
            ] {
                let repo = test_repo(&session, &peer).await;
                let branch = repo.branch("main").open().perform(&session).await?;
                if let Some(rule) = &rule {
                    branch
                        .transaction()
                        .assert(rule)
                        .commit()
                        .publish()
                        .perform(&session)
                        .await?;
                }
                for round in 0..2 {
                    let mut transaction = branch.transaction();
                    for (at, cell) in cells.iter().enumerate() {
                        transaction = transaction.assert(AttributeStatement {
                            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
                            of: format!("t:{at}").parse::<Entity>()?,
                            is: cell[round].clone(),
                            cardinality: Some(Cardinality::One),
                        });
                    }
                    transaction.commit().publish().perform(&session).await?;
                }
                let answers = branch
                    .query()
                    .select(query)
                    .perform(&session)
                    .try_vec()
                    .await?;
                if found.len() < 2 {
                    // What the type reads, less what the bound holds back.
                    let kept = answers.into_iter().filter(|row| {
                        let value = row.source().value_of("value").and_then(number);
                        value.is_none_or(|value| match side {
                            ">=" => value >= f64::from(bound),
                            ">" => value > f64::from(bound),
                            _ => value < f64::from(bound),
                        })
                    });
                    found.push(rows(&kept.collect::<Vec<_>>()));
                } else {
                    found.push(rows(&answers));
                }
            }
            let [open, kept, all, asked, typed, premise, denied] = &found[..] else {
                unreachable!("seven queries");
            };
            let mut others = all.clone();
            others.retain(|this, _| !kept.contains_key(this));
            for (form, answer, expected) in [
                ("asked", asked, open),
                ("typed", typed, kept),
                ("a type premise", premise, kept),
                ("unless", denied, &others),
            ] {
                let names: BTreeSet<_> = answer.keys().chain(expected.keys()).collect();
                for this in names {
                    let (is, should) = (answer.get(this), expected.get(this));
                    if is != should {
                        let at: usize = this[2..].parse()?;
                        wrong.push(format!(
                            "{types:?} {side} {bound}, {form}, of {:?}: {is:?} for {should:?}",
                            cells[at]
                        ));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A type on what is read of a field that declares none is held and elects
/// as the same type in a premise beside the read does: in a rule, of a
/// variable or a blank, asked by itself, and under `unless` (#2271).
#[dialog_common::test]
async fn it_holds_a_type_where_the_field_declares_none() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let values = [
        Value::String("0.5".into()),
        Value::SignedInt(-5),
        Value::UnsignedInt(3),
        Value::Float(5.5),
        Value::Float(2.0),
        Value::Boolean(true),
        Value::Entity("t:other".parse()?),
    ];
    let mut wrong = Vec::new();
    for cardinality in ["one", "many"] {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let concept =
            json!({ "with": { "value": { "the": "demo.t/value", "cardinality": cardinality } } });
        let this = json!({ "?": { "name": "this" } });
        let read =
            |value: Json| json!({ "assert": concept, "where": { "this": this, "value": value } });
        let conclude = |the: String, body: Json| {
            let mut rule = json!({
                "deduce": { "with": { "value": { "the": the, "cardinality": cardinality } } }
            });
            for (part, premises) in body.as_object().expect("a body") {
                rule[part] = premises.clone();
            }
            anyhow::Ok(serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile()?)
        };
        let sets = [
            vec!["uint"],
            vec!["int"],
            vec!["float"],
            vec!["text"],
            vec!["int", "uint"],
            vec!["float", "uint"],
            vec!["int", "text"],
            vec!["text", "uint"],
            vec!["boolean", "entity"],
        ];
        let kinds: Vec<Json> = sets
            .iter()
            .map(|set| {
                let set: serde_json::Map<String, Json> = set
                    .iter()
                    .map(|word| (word.to_string(), json!({})))
                    .collect();
                json!({ "type": set })
            })
            .collect();
        let bare = json!({ "?": { "name": "value" } });
        let mut rules = branch.transaction();
        for (at, kind) in kinds.iter().enumerate() {
            let typed = json!({ "?": { "name": "value", "type": kind } });
            let blank = json!({ "?": { "type": kind } });
            for (form, body) in [
                (
                    "premise",
                    json!({ "when": [read(bare.clone()), of_type(kind.clone())] }),
                ),
                ("typed", json!({ "when": [read(typed.clone())] })),
                (
                    "blank",
                    json!({ "when": [read(bare.clone()), read(blank.clone())] }),
                ),
                (
                    "unless",
                    json!({ "when": [read(bare.clone())], "unless": [read(blank)] }),
                ),
            ] {
                let rule = conclude(format!("demo.t/{form}-{at}"), body)?;
                rules = rules.assert(&rule);
            }
        }
        rules.commit().publish().perform(&session).await?;
        let mut live = Vec::new();
        for at in 0..sets.len() {
            for form in ["typed", "blank", "unless"] {
                let mut query = reading("demo.t/value", json!({ "name": "value" }))?;
                query.predicate = serde_json::from_value(json!({ "with": { "value": {
                    "the": format!("demo.t/{form}-{at}"), "cardinality": cardinality
                } } }))?;
                let answers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
                live.push((form, at, branch.subscribe(query), answers));
            }
        }
        let cells: Vec<[&Value; 2]> = values
            .iter()
            .flat_map(|first| values.iter().map(move |second| [first, second]))
            .collect();
        for round in 0..2 {
            let mut transaction = branch.transaction();
            for (at, cell) in cells.iter().enumerate() {
                transaction = transaction.assert(AttributeStatement {
                    the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
                    of: format!("t:{at}").parse::<Entity>()?,
                    is: cell[round].clone(),
                    cardinality: Some(match cardinality {
                        "one" => Cardinality::One,
                        _ => Cardinality::Many,
                    }),
                });
            }
            transaction.commit().publish().perform(&session).await?;
            for (_, _, subscription, answers) in &mut live {
                let Some(change) = subscription.poll(&session).await? else {
                    continue;
                };
                for row in &change.retracted {
                    let value = row.source().value_of("value").context("a value")?;
                    if let Some(of) = answers.get_mut(&row.entity().to_string()) {
                        of.remove(&format!("{value:?}"));
                    }
                }
                for row in &change.asserted {
                    let value = row.source().value_of("value").context("a value")?;
                    let of = answers.entry(row.entity().to_string()).or_default();
                    of.insert(format!("{value:?}"));
                }
                answers.retain(|_, values| !values.is_empty());
            }
        }
        let asked = async |the: &str, value: &Json| {
            let mut query = reading(the, json!({ "name": "value" }))?;
            query.predicate = serde_json::from_value(
                json!({ "with": { "value": { "the": the, "cardinality": cardinality } } }),
            )?;
            query
                .terms
                .insert("value".into(), serde_json::from_value(value.clone())?);
            let answers = branch
                .query()
                .select(query)
                .perform(&session)
                .try_vec()
                .await?;
            let mut found: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
            for row in &answers {
                let value = row.source().value_of("value").context("a value")?;
                let of = found.entry(row.entity().to_string()).or_default();
                of.insert(format!("{value:?}"));
            }
            anyhow::Ok(found)
        };
        for (form, at, _, answers) in &live {
            let fresh = asked(&format!("demo.t/{form}-{at}"), &bare).await?;
            assert_eq!(
                answers, &fresh,
                "{cardinality} {:?}, {form}, live",
                sets[*at]
            );
        }
        let all = asked("demo.t/value", &bare).await?;
        for (at, (set, kind)) in sets.iter().zip(&kinds).enumerate() {
            let kept = asked(&format!("demo.t/premise-{at}"), &bare).await?;
            let mut holding = all.clone();
            holding.retain(|this, _| kept.contains_key(this));
            let mut lacking = all.clone();
            lacking.retain(|this, _| !kept.contains_key(this));
            let typed = json!({ "?": { "name": "value", "type": kind } });
            for (form, answer, expected) in [
                (
                    "typed",
                    asked(&format!("demo.t/typed-{at}"), &bare).await?,
                    &kept,
                ),
                ("asked", asked("demo.t/value", &typed).await?, &kept),
                (
                    "blank",
                    asked(&format!("demo.t/blank-{at}"), &bare).await?,
                    &holding,
                ),
                (
                    "unless",
                    asked(&format!("demo.t/unless-{at}"), &bare).await?,
                    &lacking,
                ),
            ] {
                let names: BTreeSet<_> = answer.keys().chain(expected.keys()).collect();
                for this in names {
                    let (is, should) = (answer.get(this), expected.get(this));
                    if is != should {
                        let cell: usize = this[2..].parse()?;
                        wrong.push(format!(
                            "{cardinality} {set:?}, {form}, of {:?}: {is:?} for {should:?}",
                            cells[cell]
                        ));
                    }
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A bound in a head that folds is of what is folded, and one of a value a
/// match may lack leaves the head's other writes to a match without it.
#[dialog_common::test]
async fn it_holds_a_bound_in_a_head_that_folds_or_may_lack_it() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let least = json!({ "type": { "int": {} }, ">=": 5 });
    let var = |name: &str| json!({ "?": { "name": name } });
    let bounded = json!({ "?": { "name": "value", "type": least } });
    let counted = json!({
        "deduce": [{
            "attribute": { "the": "demo.t/kept" },
            "of": var("this"),
            "is": bounded,
            "fold": { "apply": "count" }
        }],
        "when": [{
            "assert": { "with": {
                "value": { "the": "demo.t/value", "cardinality": "many" }
            } },
            "where": { "this": var("this"), "value": var("value") }
        }]
    });
    let lacking = json!({
        "deduce": [
            { "attribute": { "the": "demo.t/kept" }, "of": var("this"), "is": var("name") },
            {
                "attribute": { "the": "demo.t/size" },
                "of": var("this"),
                "is": bounded,
                "optional": true
            }
        ],
        "when": [{
            "assert": { "with": {
                "name": { "the": "demo.t/name" },
                "value": { "the": "demo.t/value", "cardinality": "many", "optional": true }
            } },
            "where": { "this": var("this"), "name": var("name"), "value": var("value") }
        }]
    });
    for (document, answer) in [
        (counted, vec![("t:both", Value::UnsignedInt(2))]),
        (
            lacking,
            vec![
                ("t:both", Value::String("n".into())),
                ("t:none", Value::String("n".into())),
            ],
        ),
    ] {
        let rule = serde_json::from_value::<DeduceDescriptor>(document.clone())?.compile()?;
        assert_eq!(
            DeductiveRule::decode(&rule.encode())
                .expect("the body reads back")
                .this(),
            rule.this()
        );
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let mut transaction = branch.transaction().assert(&rule);
        for (this, values) in [
            ("t:both", vec![3, 7, 9]),
            ("t:small", vec![3]),
            ("t:none", vec![]),
        ] {
            let fact = |the: &str, is: Value| -> Result<AttributeStatement> {
                Ok(AttributeStatement {
                    the: Relation::from(the.parse::<CorpusRelation>()?),
                    of: this.parse::<Entity>()?,
                    is,
                    cardinality: Some(Cardinality::Many),
                })
            };
            transaction = transaction.assert(fact("demo.t/name", Value::String("n".into()))?);
            for value in values {
                transaction = transaction.assert(fact("demo.t/value", Value::UnsignedInt(value))?);
            }
        }
        transaction.commit().publish().perform(&session).await?;
        let answers = branch
            .query()
            .select(asking()?)
            .perform(&session)
            .try_vec()
            .await?;
        assert_eq!(rows(&answers), expected(&answer), "{document}");
    }
    Ok(())
}

/// The document of an effect that takes back what each thing's `demo.t/kept`
/// holds, whatever it is, where its value is said `typed`.
fn clearing(typed: Option<Json>) -> Json {
    let mut whatever = json!({ "?": {} });
    if let Some(typed) = typed {
        whatever["?"]["type"] = typed;
    }
    json!({
        "when": [{
            "assert": { "with": { "value": { "the": "demo.t/value" } } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": {} } }
        }],
        "induce": { "retract": [{
            "attribute": { "the": "demo.t/kept" },
            "of": { "?": { "name": "this" } },
            "is": whatever
        }] }
    })
}

/// A bound nothing can check is refused when the rule compiles: that of what
/// a retraction takes back whatever it is.
#[dialog_common::test]
fn it_refuses_a_bound_nothing_can_check() -> Result<()> {
    let least = json!({ "type": { "int": {} }, ">=": 5 });
    let refused = serde_json::from_value::<InduceDescriptor>(clearing(Some(least)))?.compile();
    assert!(
        matches!(refused, Err(TypeError::UncheckedBound { .. })),
        "{refused:?}"
    );
    Ok(())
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
        "rule:4Dvzb7EtMCZyxn8ESEjb3GGN3m1kzTRoM7JwreZtgape",
        "the identity the rule had before its bound was held"
    );
    Ok(())
}

/// A type on what is read of a field that declares none is of the rule as it
/// is written: holding it (#2271) gives the rule no other body or identity.
#[dialog_common::test]
fn it_stores_a_type_on_an_open_field_as_it_is_written() -> Result<()> {
    let rule = keeping(None, Some(json!({ "type": { "uint": {} } })), json!({}))?;
    let read = DeductiveRule::decode(&rule.encode()).expect("the body reads back");
    assert_eq!(read.this(), rule.this());
    assert_eq!(read.encode(), rule.encode());
    assert_eq!(
        rule.this().to_string(),
        "rule:2mRirJ4S6g78uJwt16ka9NH5iJxZeuJxxcsw9TdYvebZ",
        "the identity the rule had before its type was held"
    );
    Ok(())
}

/// A variable that one premise reads as a natural and another as a text can
/// hold nothing: the rule is refused where it is compiled, as where a `type`
/// premise says either.
#[dialog_common::test]
fn it_refuses_two_types_on_open_fields_no_value_is_of() -> Result<()> {
    let natural = json!({ "type": { "uint": {} } });
    let text = json!({ "type": { "text": {} } });
    let again = json!({ "when": [{
        "assert": { "with": { "value": { "the": "demo.t/other" } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "value": { "?": { "name": "value", "type": text } }
        }
    }] });
    let premise = keeping(
        None,
        Some(natural.clone()),
        json!({ "when": [of_type(text)] }),
    );
    let typed = keeping(None, Some(natural), again);
    for (form, rule) in [("a type premise", premise), ("a typed read", typed)] {
        assert!(
            matches!(rule, Err(TypeError::TypeInference { .. })),
            "{form}: {:?}",
            rule.err()
        );
    }
    Ok(())
}

/// `body` with a bound, at least 5, put in each type it holds: what a build
/// before this one stored of a rule this one refuses to compile.
fn bounding(body: &[u8]) -> Result<Vec<u8>> {
    fn put(json: &mut Json) {
        match json {
            Json::Object(entries) => {
                if entries
                    .get("type")
                    .is_some_and(|set| set == &json!({ "int": {} }))
                {
                    entries.insert(">=".into(), json!(5));
                }
                entries.values_mut().for_each(put);
            }
            Json::Array(items) => items.iter_mut().for_each(put),
            _ => {}
        }
    }
    let mut json: Json = serde_ipld_dagcbor::from_slice(body)?;
    put(&mut json);
    Ok(serde_ipld_dagcbor::to_vec(&json)?)
}

/// A rule a peer stored that bounds what it takes back whatever it is, which
/// no check of this release lets through: the branch opens, the rule is
/// reported and takes nothing back, and a rule beside it answers.
async fn refused_body_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let typed = json!({ "type": { "int": {} } });
    let plain = serde_json::from_value::<InduceDescriptor>(clearing(Some(typed)))?.compile()?;
    let body = bounding(&plain.encode())?;
    assert_ne!(body, plain.encode(), "the bound is put in");
    let beside = keeping(
        None,
        None,
        json!({ "when": [of_type(json!({ "type": { "int": {} }, ">=": 5 }))] }),
    )?;

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut changes = Changes::new();
    beside.assert(&mut changes);
    let fact = |the: Relation, of: Entity, is: Value| AttributeStatement {
        the,
        of,
        is,
        cardinality: Some(Cardinality::One),
    };
    let refused: Entity = "rule:refused".parse()?;
    fact(source_attr().into(), refused.clone(), Value::Bytes(body)).assert(&mut changes);
    for (this, value) in [("t:three", 3), ("t:seven", 7)] {
        fact(
            "demo.t/value".parse::<CorpusRelation>()?.into(),
            this.parse()?,
            Value::UnsignedInt(value),
        )
        .assert(&mut changes);
    }
    arrive(&branch, session, changes).await?;

    let reopened = repo.branch("main").open().perform(session).await?;
    let answers = reopened
        .query()
        .select(asking()?)
        .perform(session)
        .try_vec()
        .await?;
    assert_eq!(
        rows(&answers),
        expected(&[("t:seven", Value::UnsignedInt(7))]),
        "the rule beside it answers, and it does not"
    );
    let reports = reopened
        .query()
        .select(reading("dialog.rule/invalid", json!({ "name": "value" }))?)
        .perform(session)
        .try_vec()
        .await?;
    let reports = rows(&reports);
    assert!(
        reports.get("rule:refused").is_some_and(
            |reason| reason.contains("bounds a value where the bound cannot be checked")
        ),
        "{reports:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_peers_bound_nothing_can_check_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refused_body_scenario(&session, &peer).await
}

/// Native only: a filesystem needs a directory; the web run of
/// `it_sets_aside_a_peers_bound_nothing_can_check_on_a_volatile_branch` pins
/// the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_peers_bound_nothing_can_check_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    refused_body_scenario(&session, &peer).await
}

/// What the read of a field that declares no type into a variable `value`,
/// and the premises `more` beside it, answer over a replica that adopted a head of `count` values and holds none of its tree: its rows, the
/// blocks fetched, and the longest run of fetches one after another.
async fn cold(value: Json, more: Vec<Premise>, count: usize) -> Result<(usize, u64, usize)> {
    let (session, peer) = test_session_with_peer().await;
    // One seed for every read, so that each is over a tree of one shape.
    let seed = Seed::new(1255);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-bound"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-bound"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let mut transaction = upstream.transaction();
    for at in 0..count {
        transaction = transaction.assert(AttributeStatement {
            the: Relation::from("demo.t/value".parse::<CorpusRelation>()?),
            of: format!("id:{at}").parse()?,
            is: Value::UnsignedInt(at as u128),
            cardinality: Some(Cardinality::One),
        });
    }
    transaction.commit().publish().perform(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
    let mut premises = vec![Premise::Assert(Proposition::Concept(reading(
        "demo.t/value",
        value,
    )?))];
    premises.extend(more);
    let query = PremiseQuery::new(premises, ["value"])?;
    env.reset();
    let rows = branch.query().select(query).perform(&env).try_vec().await?;
    Ok((
        rows.len(),
        env.count("Hydrate"),
        env.longest_serial_fetch_run(),
    ))
}

/// The premise that `value` is of `is`.
fn is_of(is: Json) -> Result<Vec<Premise>> {
    Ok(vec![
        Term::<Any>::var("value").typed_as(serde_json::from_value(is)?),
    ])
}

/// A type written on what is read of a field that declares none costs a cold
/// read no block and no round trip more than the same type in a premise.
#[dialog_common::test]
async fn it_fetches_for_a_type_on_an_open_field_what_its_premise_fetches() -> Result<()> {
    let natural = json!({ "type": { "uint": {} } });
    let bare = json!({ "name": "value" });
    let (rows, fetched, serial) = cold(bare, is_of(natural.clone())?, 2_000).await?;
    assert_eq!(rows, 2_000);
    assert!(fetched > 1, "the read is cold: {fetched} blocks");
    let typed = json!({ "name": "value", "type": natural });
    let (rows, more, longer) = cold(typed, Vec::new(), 2_000).await?;
    assert_eq!(rows, 2_000);
    assert!(more <= fetched, "{more} blocks, {fetched} by the premise");
    assert!(
        longer <= serial,
        "{longer} in a row, {serial} by the premise"
    );
    Ok(())
}

/// A bound costs a cold read no block and no round trip.
#[dialog_common::test]
async fn it_fetches_for_a_bound_what_its_type_fetches() -> Result<()> {
    let (rows, fetched, serial) = cold(
        json!({ "name": "value" }),
        is_of(json!({ "type": { "int": {} } }))?,
        2_000,
    )
    .await?;
    assert_eq!(rows, 2_000);
    assert!(fetched > 1, "the read is cold: {fetched} blocks");
    let bounded = json!({ "type": { "int": {} }, ">=": 1_990 });
    let (rows, more, longer) = cold(json!({ "name": "value" }), is_of(bounded)?, 2_000).await?;
    assert_eq!(rows, 10);
    assert!(
        more <= fetched,
        "{more} blocks, {fetched} without the bound"
    );
    assert!(longer <= serial, "{longer} in a row, {serial} without it");
    Ok(())
}
