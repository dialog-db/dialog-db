//! Reviewer probe (temporary): a multi-field Rust concept premise reading
//! an entry a keyed collection's rule concludes under a negation.
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::json;

use crate::helpers::test_repo;

fn var(name: &str) -> serde_json::Value {
    json!({ "?": { "name": name } })
}

/// C: entry "flag" = "z" of `probe.todo` for ?t with a title ?x, unless
/// probe/hot(?t) = ?x.
fn concluding() -> Result<DeductiveRule> {
    let rule = json!({
        "deduce": [{
            "attribute": { "the": { "domain": "probe.todo", "keyed": "dictionary" }, "cardinality": "many" },
            "of": var("t"),
            "key": { "text:": "flag" },
            "is": { "text:": "z" }
        }],
        "when": [{
            "assert": { "the": { "symbol:": "probe.todo/title" }, "cardinality": "many" },
            "where": { "of": var("t"), "is": var("x") }
        }],
        "unless": [{
            "assert": { "the": { "symbol:": "probe/hot" }, "cardinality": "many" },
            "where": { "of": var("t"), "is": var("x") }
        }]
    });
    Ok(serde_json::from_value::<DeduceDescriptor>(rule)?.compile()?)
}

/// H: probe/hot(this) = title, from a two-field concept premise reading
/// probe.todo/title and probe.todo/flag = "z" (`two`), or two attribute
/// premises (`!two`).
fn hot(two: bool) -> Result<DeductiveRule> {
    let when = if two {
        json!([{
            "assert": { "with": {
                "title": { "the": "probe.todo/title", "as": "text:" },
                "flag": { "the": "probe.todo/flag", "as": "text:" }
            } },
            "where": { "this": var("this"), "title": var("v"), "flag": { "text:": "z" } }
        }])
    } else {
        json!([
            {
                "assert": { "with": { "title": { "the": "probe.todo/title", "as": "text:" } } },
                "where": { "this": var("this"), "title": var("v") }
            },
            {
                "assert": { "with": { "flag": { "the": "probe.todo/flag", "as": "text:" } } },
                "where": { "this": var("this"), "flag": { "text:": "z" } }
            }
        ])
    };
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "v": { "the": "probe/hot", "as": "text:" } } },
        "when": when
    }))?;
    Ok(descriptor.compile()?)
}

fn read_of(fields: serde_json::Value, names: &[&str]) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": fields }))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    for name in names {
        terms.insert(name.to_string(), Term::<Any>::var(*name));
    }
    Ok(ConceptQuery { predicate, terms })
}

fn ends() -> Result<Vec<(&'static str, ConceptQuery)>> {
    Ok(vec![
        ("hot", read_of(json!({ "v": { "the": "probe/hot", "as": "text:" } }), &["v"])?),
        (
            "both",
            read_of(
                json!({
                    "title": { "the": "probe.todo/title", "as": "text:" },
                    "flag": { "the": "probe.todo/flag", "as": "text:" }
                }),
                &["title", "flag"],
            )?,
        ),
        ("flag", read_of(json!({ "flag": { "the": "probe.todo/flag", "as": "text:" } }), &["flag"])?),
        ("entry", {
            let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
                "value": { "the": { "domain": "probe.todo", "keyed": "dictionary" }, "as": "text:" }
            }}))?;
            let mut terms = Parameters::new();
            terms.insert("this".to_string(), Term::<Any>::var("this"));
            terms.insert("value".to_string(), Term::<Any>::var("value"));
            terms.insert("value/key".to_string(), Term::<Any>::Constant(Value::String("flag".into())));
            ConceptQuery { predicate, terms }
        }),
        (
            "quarantined",
            read_of(json!({ "value": { "the": "dialog.rule/quarantined", "as": "entity:" } }), &["value"])?,
        ),
    ])
}

async fn scenario(two: bool) -> Result<Vec<String>> {
    let mut outcomes = Vec::new();
    let ends = ends()?;
    for (first, _) in ends.iter() {
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let doc: Entity = "doc:1".parse()?;
        let mut changes = Changes::new();
        changes.associate(
            "probe.todo/title".parse()?,
            doc.clone(),
            Value::String("b".into()),
            Cardinality::Many,
        );
        branch
            .transaction()
            .assert(concluding()?)
            .assert(changes)
            .commit()
            .publish()
            .perform(&session)
            .await?;
        branch
            .transaction()
            .assert(hot(two)?)
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let mut lines = vec![format!(
            "two={two} first={first} C={:?} H={:?}",
            concluding()?.this(),
            hot(two)?.this()
        )];
        let order = ends
            .iter()
            .filter(|(name, _)| name == first)
            .chain(ends.iter());
        for (name, query) in order {
            let result = branch
                .query()
                .select(query.clone())
                .perform(&session)
                .try_report()
                .await;
            match result {
                Ok((rows, report)) => {
                    let mut rows: Vec<String> = rows
                        .iter()
                        .map(|row| {
                            let this = row.get::<Entity>("this").map(|e| e.to_string()).unwrap_or_default();
                            let v = row.get::<String>("v").or_else(|_| row.get::<String>("value")).or_else(|_| row.get::<String>("flag")).unwrap_or_default();
                            let q = row.get::<Entity>("value").map(|e| e.to_string()).unwrap_or_default();
                            format!("{this} {v} {q}")
                        })
                        .collect();
                    rows.sort();
                    lines.push(format!("  {name}: {} rows {rows:?}\n    report {:?}", rows.len(), report.entries()));
                }
                Err(error) => lines.push(format!("  {name}: ERROR {error:?}")),
            }
        }
        println!("{}", lines.join("\n"));
        outcomes.push(lines.join("\n"));
    }
    Ok(outcomes)
}

#[dialog_common::test]
async fn probe_multi_field_concept_premise() -> Result<()> {
    scenario(true).await?;
    scenario(false).await?;
    Ok(())
}
