//! Programs of older issues, run on integration. They print.

#![allow(dead_code)]

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::rule::{DeductiveRuleDescriptor, InductiveRuleDescriptor};
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, DeductiveRule, InductiveRule,
    Premise, Proposition, Relation, Term,
};
use serde_json::{Value as Json, json};

use crate::helpers::{arrive, test_repo};
use crate::{Branch, LayerDeclaration, LayerType, Stack};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn typed(name: &str, kind: &str) -> Json {
    json!({ "?": { "name": name, "type": { "type": { kind: {} } } } })
}

fn deduce(rule: Json) -> Result<DeductiveRule> {
    Ok(serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile()?)
}

fn induce(rule: Json) -> Result<InductiveRule> {
    Ok(serde_json::from_value::<InductiveRuleDescriptor>(rule)?.compile()?)
}

fn fact(the: &str, of: &str, is: Value, many: bool) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is,
        cardinality: Some(if many { Cardinality::Many } else { Cardinality::One }),
    })
}

fn said(value: Option<&Value>) -> String {
    match value {
        Some(Value::Entity(entity)) => entity.to_string(),
        Some(value) => format!("{value:?}"),
        None => "-".into(),
    }
}

fn listed(rows: &[PremiseRow], names: &[&str]) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| {
            names
                .iter()
                .map(|name| said(row.get(name)))
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    rows.sort();
    rows
}

/// Every `(e, v)` of `the`.
fn all(the: &str, many: bool) -> Result<PremiseQuery> {
    let query = AttributeQuery::new(
        Term::from(Relation::from(the.parse::<CorpusRelation>()?)),
        Term::<Entity>::var("e"),
        Term::<Any>::var("v"),
        Term::blank(),
        Some(if many { Cardinality::Many } else { Cardinality::One }),
    );
    Ok(PremiseQuery::new(vec![Premise::Assert(Proposition::from(query))], ["e", "v"])?)
}

async fn read<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>, the: &str) -> String {
    let query = match all(the, true) {
        Ok(query) => query,
        Err(error) => return error.to_string(),
    };
    match branch.query().select(query).perform(env).try_vec().await {
        Ok(rows) => format!("{:?}", listed(&rows, &["e", "v"])),
        Err(error) => format!("ERR {error}"),
    }
}

/// `concept` read with its terms, `names` of each row.
async fn conforming<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    concept: Json,
    terms: Json,
    names: &[&str],
) -> String {
    let premise = json!({ "assert": concept, "where": terms });
    let made = serde_json::from_value::<Proposition>(premise)
        .map(Premise::Assert)
        .map_err(|error| error.to_string())
        .and_then(|premise| {
            PremiseQuery::new(vec![premise], names.to_vec()).map_err(|error| error.to_string())
        });
    let query = match made {
        Ok(query) => query,
        Err(error) => return format!("ERR {error}"),
    };
    match branch.query().select(query).perform(env).try_vec().await {
        Ok(rows) => format!("{:?}", listed(&rows, names)),
        Err(error) => format!("ERR {error}"),
    }
}

async fn reports<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) {
    for the in ["dialog.rule/quarantined", "dialog.rule/invalid", "dialog.rule/error"] {
        println!("    {the}: {}", read(branch, env, the).await);
    }
}

#[dialog_common::test]
async fn t1013() -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    let repo = test_repo(env, peer).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let stack = branch.stack().perform(env).await?;
    let mut changes = Changes::new();
    let the: CorpusRelation = "bookmark/name".parse()?;
    for doc in ["doc:1", "doc:9"] {
        changes.associate(the.clone(), doc.parse()?, Value::String("p1".into()), dialog_corpus::Cardinality::One);
    }
    changes.associate_in("session:".parse()?, the.clone(), "doc:1".parse()?, Value::UnsignedInt(7), dialog_corpus::Cardinality::One);
    stack.transaction().assert(changes).commit().publish().perform(env).await?;
    let read = |of: Term<Entity>, is: Term<Any>| {
        Premise::Assert(Proposition::from(AttributeQuery::new(
            Term::from(Relation::from(the.clone())),
            of,
            is,
            Term::blank(),
            Some(Cardinality::One),
        )))
    };
    let constant = read(Term::var("e"), Term::Constant(Value::String("p1".into())));
    let nine = read(Term::from("doc:9".parse::<Entity>()?), Term::var("v"));
    let bound = read(Term::var("e"), Term::var("v"));
    for (name, premises) in [
        ("constant", vec![constant]),
        ("bound", vec![nine.clone(), bound.clone()]),
        ("bound, other order", vec![bound.clone(), nine]),
        ("alone", vec![bound]),
    ] {
        let query = PremiseQuery::new(premises, ["e"])?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        println!("1013 {name}: {:?}", listed(&rows, &["e"]));
    }
    Ok(())
}

#[dialog_common::test]
async fn t1275() -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    for (one, other) in [("session:a", "session:z"), ("memory:a", "memory:b")] {
        let mut differ = Vec::new();
        for at in 0..24 {
            let repo = test_repo(env, peer).await;
            let branch = repo.branch("main").open().perform(env).await?;
            if one.starts_with("memory") {
                for name in [one, other] {
                    branch
                        .transaction()
                        .assert(LayerDeclaration::new(name.parse()?, LayerType::Branch))
                        .commit()
                        .publish()
                        .perform(env)
                        .await?;
                }
            }
            let stack = branch.stack().perform(env).await?;
            let the: CorpusRelation = "doc/tag".parse()?;
            let mut changes = Changes::new();
            for (layer, letter) in [(one, "p"), (other, "q")] {
                changes.associate_in(
                    layer.parse()?,
                    the.clone(),
                    "doc:1".parse()?,
                    Value::String(format!("{letter}{at}")),
                    dialog_corpus::Cardinality::Many,
                );
            }
            stack.transaction().assert(changes).commit().publish().perform(env).await?;
            let mut answers = Vec::new();
            for concept in [
                json!({ "with": { "v": { "the": "doc/tag", "as": "text:" } } }),
                json!({ "with": { "v": { "the": "doc/tag", "as": "text:", "cardinality": "many", "pick": "last" } } }),
            ] {
                let premise = Premise::Assert(serde_json::from_value::<Proposition>(json!({
                    "assert": concept, "where": { "this": var("e"), "v": var("v") }
                }))?);
                let query = PremiseQuery::new(vec![premise], ["e", "v"])?;
                let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
                answers.push(listed(&rows, &["v"]));
            }
            let read = || {
                PremiseQuery::new(
                    vec![Premise::from(AttributeQuery::new(
                        Term::from(Relation::from(the.clone())),
                        Term::var("e"),
                        Term::var("v"),
                        Term::blank(),
                        Some(Cardinality::Many),
                    ))],
                    ["e", "v"],
                )
            };
            let last = dialog_query::Fold::new(
                read()?,
                read()?,
                Reduce::new(
                    vec!["e".into()],
                    vec![ReduceEntry::new("last", Aggregator::Last, Term::var("v"))],
                ),
            );
            let rows = stack.query().select(last).perform(env).try_vec().await?;
            answers.push(rows.iter().map(|row| said(row.get("last"))).collect());
            if at == 0 {
                println!("1275 {answers:?}");
            }
            if answers.iter().any(|answer| *answer != answers[0]) {
                differ.push((at, answers));
            }
        }
        println!("1275 {one} {other}: {} of 24 differ, e.g. {:?}", differ.len(), differ.first());
    }
    Ok(())
}

/// A rule storing the revision `channel:mail` stands at.
#[dialog_common::test]
async fn t1263() -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    let rule = induce(json!({
        "assert!": { "with": { "moved": { "the": "doc/moved", "as": "text:", "in": "memory:other", "cardinality": "many" } } },
        "when": [
            { "assert": { "with": { "tag": { "the": "doc/tag", "as": "text:", "in": "memory:", "cardinality": "many" } } },
              "where": { "this": var("this"), "tag": { "?": {} } } },
            { "assert": { "with": { "at": { "the": "dialog.layer/revision", "as": "text:", "in": "session:" } } },
              "where": { "this": "channel:mail", "at": var("moved") } }
        ]
    }));
    println!("1263 rule: {:?}", rule.as_ref().map(|_| "made").map_err(|e| e.to_string()));
    let rule = rule?;
    let writes = [("m", "channel:mail"), ("n", "channel:mail"), ("one", "memory:")];
    let batch = |at: usize| -> Result<Changes> {
        let (is, layer) = writes[at];
        let mut changes = Changes::new();
        let (the, of, is) = ("doc/tag".parse()?, "doc:1".parse()?, Value::String(is.into()));
        match layer {
            "memory:" => changes.associate(the, of, is, dialog_corpus::Cardinality::Many),
            _ => changes.associate_in(layer.parse()?, the, of, is, dialog_corpus::Cardinality::Many),
        }
        Ok(changes)
    };
    for chained in [false, true] {
        let repo = test_repo(env, peer).await;
        let branch = repo.branch("main").open().perform(env).await?;
        branch
            .transaction()
            .assert(LayerDeclaration::new("memory:other".parse()?, LayerType::Branch))
            .assert(&rule)
            .commit()
            .publish()
            .perform(env)
            .await?;
        let stack: Stack = branch.stack().perform(env).await?;
        let mail = stack.channel(&"channel:mail".parse()?)?;
        match chained {
            false => {
                for at in 0..3 {
                    stack.transaction().assert(batch(at)?).commit().publish().perform(env).await?;
                }
            }
            true => {
                let mut chain = stack.transaction().assert(batch(0)?).commit().perform(env).await?;
                for at in 1..3 {
                    chain = chain.transaction().assert(batch(at)?).commit().perform(env).await?;
                }
                chain.publish().perform(env).await?;
            }
        }
        let query = AttributeQuery::new(
            Term::from(Relation::from("doc/moved".parse::<CorpusRelation>()?)),
            Term::<Entity>::var("e"),
            Term::<Any>::var("v"),
            Term::blank(),
            Some(Cardinality::Many),
        )
        .with_layer(Term::Constant(Value::Entity("memory:other".parse()?)));
        let query = PremiseQuery::new(vec![Premise::Assert(Proposition::from(query))], ["e", "v"])?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        println!(
            "1263 chained {chained}: channel stands at {:?} after {} ticks, stored {:?}",
            mail.revision(),
            mail.sequence(),
            listed(&rows, &["v"])
        );
    }
    Ok(())
}

/// A rule whose two optional reads are of two number types, stored as a
/// peer's.
#[dialog_common::test]
async fn t1136() -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    let body = json!({
        "deduce": { "with": { "t": { "the": "out/t", "as": "text:", "cardinality": "many" } } },
        "when": [
            { "assert": { "with": {
                "t": { "the": "a/t", "as": "text:" },
                "n": { "the": "a/n", "as": "natural:", "optional": true },
                "f": { "the": "a/f", "as": "float:", "optional": true }
              } },
              "where": { "this": var("this"), "t": var("t"), "n": var("y"), "f": var("y") } }
        ]
    });
    let apart = json!({
        "deduce": { "with": { "t": { "the": "out/t", "as": "text:", "cardinality": "many" } } },
        "when": [
            { "assert": { "with": { "t": { "the": "a/t", "as": "text:" }, "n": { "the": "a/n", "as": "natural:", "optional": true } } },
              "where": { "this": var("this"), "t": var("t"), "n": var("y") } },
            { "assert": { "with": { "t": { "the": "a/t", "as": "text:" }, "f": { "the": "a/f", "as": "float:", "optional": true } } },
              "where": { "this": var("this"), "t": var("t"), "f": var("y") } }
        ]
    });
    for (name, body) in [("one concept", body), ("two", apart)] {
        let repo = test_repo(env, peer).await;
        let branch = repo.branch("main").open().perform(env).await?;
        let rule = match deduce(body) {
            Ok(rule) => rule,
            Err(error) => {
                println!("1136 {name}: does not compile: {error}");
                continue;
            }
        };
        let mut changes = Changes::new();
        (&rule).assert(&mut changes);
        for (of, n, f) in [
            ("x:1", Some(4), Some(4.3)),
            ("x:2", Some(4), Some(4.0)),
            ("x:3", Some(4), None),
            ("x:4", None, None),
            ("x:5", Some(3), Some(3.0)),
        ] {
            let many = dialog_corpus::Cardinality::One;
            changes.associate("a/t".parse()?, of.parse()?, Value::String(of.into()), many);
            if let Some(n) = n {
                changes.associate("a/n".parse()?, of.parse()?, Value::UnsignedInt(n), many);
            }
            if let Some(f) = f {
                changes.associate("a/f".parse()?, of.parse()?, Value::Float(f), many);
            }
        }
        arrive(&branch, env, changes).await?;
        branch.refresh(env).await?;
        println!("1136 {name}: answers {}", read(&branch, env, "out/t").await);
        reports(&branch, env).await;
    }
    Ok(())
}

/// The four rules of #1297 over a dictionary `k.d`.
fn rules_1297() -> Result<Vec<(&'static str, DeductiveRule)>> {
    let one = |the: &str, as_: &str| json!({ "with": { "v": { "the": the, "as": as_ } } });
    let many = |the: &str, as_: &str| json!({ "with": { "v": { "the": the, "as": as_, "cardinality": "many" } } });
    let bound = json!({ "this": var("this"), "v": var("v") });
    Ok(vec![
        ("A", deduce(json!({ "deduce": many("x/v", "integer:"),
            "when": [{ "assert": one("x/n", "integer:"), "where": bound }] }))?),
        ("B", deduce(json!({
            "deduce": { "with": { "v": { "the": { "domain": "k.d", "keyed": "dictionary" }, "as": "integer:", "cardinality": "many" } } },
            "when": [{ "assert": many("x/v", "integer:"), "where": bound },
                     { "assert": "==", "where": { "this": var("v/key"), "is": "c" } }] }))?),
        ("C", deduce(json!({ "deduce": many("x/v", "integer:"),
            "when": [{ "assert": { "the": { "symbol:": "k.d/c" }, "cardinality": "many" },
                       "where": { "of": var("this"), "is": typed("v", "integer") } }] }))?),
        ("D", deduce(json!({ "deduce": many("k.d/c", "text:"),
            "when": [{ "assert": one("x/s", "text:"), "where": bound },
                     { "assert": one("q/d", "text:"), "where": { "this": var("this"), "v": { "?": {} } } }] }))?),
    ])
}

#[dialog_common::test]
async fn t1329() -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    let p = |as_: Option<&str>| match as_ {
        Some(as_) => json!({ "the": "d/p", "as": as_, "cardinality": "many" }),
        None => json!({ "the": "d/p", "cardinality": "many" }),
    };
    let attribute = |the: &str, of: &str, is: Json| {
        json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" },
                "where": { "of": var(of), "is": is } })
    };
    let first = [
        json!({ "deduce": { "with": { "v": p(None) } },
                "when": [attribute("b/f", "v", typed("this", "entity"))] }),
        json!({ "deduce": { "with": { "v": p(None) } },
                "when": [attribute("d/p", "v", typed("this", "text"))] }),
    ];
    for order in [[0, 1], [1, 0]] {
        let repo = test_repo(env, peer).await;
        let branch = repo.branch("main").open().perform(env).await?;
        branch
            .transaction()
            .assert(fact("b/f", "t:d", Value::Entity("t:a".parse()?), true)?)
            .commit()
            .publish()
            .perform(env)
            .await?;
        for at in order {
            match deduce(first[at].clone()) {
                Err(error) => println!("1329.1 rule {at} does not compile: {error}"),
                Ok(rule) => {
                    let landed = branch.transaction().assert(&rule).commit().publish().perform(env).await;
                    println!("1329.1 rule {at}: {:?}", landed.map(|_| "landed").map_err(|e| e.to_string()));
                }
            }
        }
        println!("1329.1 {order:?} answers {}", read(&branch, env, "d/p").await);
        reports(&branch, env).await;
    }
    let second = json!({ "deduce": { "with": { "v": p(None) } },
        "when": [attribute("b/g", "this", typed("v", "entity")), attribute("d/p", "v", var("x"))] });
    let repo = test_repo(env, peer).await;
    let branch = repo.branch("main").open().perform(env).await?;
    branch
        .transaction()
        .assert(fact("b/g", "t:b", Value::Entity("t:d".parse()?), true)?)
        .assert(fact("d/p", "t:d", Value::Boolean(true), true)?)
        .commit()
        .publish()
        .perform(env)
        .await?;
    match deduce(second) {
        Err(error) => println!("1329.2 does not compile: {error}"),
        Ok(rule) => {
            let landed = branch.transaction().assert(&rule).commit().publish().perform(env).await;
            println!("1329.2 rule: {:?}", landed.map(|_| "landed").map_err(|e| e.to_string()));
        }
    }
    println!("1329.2 any: {}", read(&branch, env, "d/p").await);
    let terms = || json!({ "this": var("e"), "v": var("v") });
    println!(
        "1329.2 as entity: {}",
        conforming(&branch, env, json!({ "with": { "v": p(Some("entity:")) } }), terms(), &["e", "v"]).await
    );
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(json!({
        "assert": { "with": { "v": p(Some("entity:")) } }, "where": terms()
    }))?);
    let mut live = branch.subscribe(PremiseQuery::new(vec![premise], ["e", "v"])?);
    let polled = live.poll(env).await.map(|_| ()).map_err(|e| e.to_string());
    println!("1329.2 live: {polled:?} {:?}", listed(live.results(), &["e", "v"]));
    Ok(())
}

#[dialog_common::test]
async fn t1297() -> Result<()> {
    let (env, peer) = &test_session_with_peer().await;
    let rules = match rules_1297() {
        Ok(rules) => rules,
        Err(error) => {
            println!("1297 does not compile: {error}");
            return Ok(());
        }
    };
    for take in [3, 4] {
        let repo = test_repo(env, peer).await;
        let branch = repo.branch("main").open().perform(env).await?;
        branch
            .transaction()
            .assert(fact("x/n", "id:alice", Value::SignedInt(1), false)?)
            .commit()
            .publish()
            .perform(env)
            .await?;
        for (name, rule) in rules.iter().take(take) {
            let landed = branch.transaction().assert(rule).commit().publish().perform(env).await;
            println!("1297 {name}: {:?}", landed.map(|_| "landed").map_err(|e| e.to_string()));
        }
        println!("1297 of {take} rules, before");
        reports(&branch, env).await;
        let concept = json!({ "with": { "v": { "the": { "domain": "k.d", "keyed": "dictionary" }, "as": "integer:", "cardinality": "many" } } });
        let terms = json!({ "this": var("e"), "v": { "the": var("k"), "is": var("v") } });
        println!("1297 k.d: {}", conforming(&branch, env, concept, terms, &["e", "k", "v"]).await);
        println!("1297 x/v: {}", read(&branch, env, "x/v").await);
        reports(&branch, env).await;
    }
    Ok(())
}
