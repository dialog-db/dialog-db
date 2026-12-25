//! PROBE, not to land.
use anyhow::Result;
use dialog_corpus::{Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeStatement, Cardinality, Premise, Proposition, Relation};
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;

fn claim(the: &str, is: i128) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: "p:1".parse()?,
        is: Value::SignedInt(is),
        cardinality: Some(Cardinality::Many),
    })
}

#[tokio::test]
async fn zz_whole_probe() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let var = |n: &str| json!({ "?": { "name": n } });
    let best = || json!({ "domain": "app.best", "keyed": "dictionary" });
    let all = json!({
        "a": { "the": "r/a", "cardinality": "one" },
        "b": { "the": "r/b", "cardinality": "one" },
        "best": { "the": best(), "cardinality": "one" }
    });
    let pair = json!({
        "a": { "the": "r/a", "cardinality": "one" },
        "b": { "the": "r/b", "cardinality": "one" }
    });
    let body = |at: &str, key: Json| {
        let mut terms = json!({ "this": var("p"), "a": var("va"), "b": var("vb"), "best": var("vc"), "best/key": key });
        terms[at] = var("t");
        json!({ "assert": { "with": all.clone() }, "where": terms })
    };
    let from_pair = json!({ "assert": { "with": pair.clone() }, "where": { "this": var("p"), "a": var("t"), "b": var("vb") } });
    let relation = |the: &str| json!({ "attribute": { "the": the, "cardinality": "one" }, "of": var("p"), "is": var("t") });
    let entry = |key: &str| json!({ "attribute": { "the": best(), "cardinality": "one" }, "of": var("p"), "key": { "text:": key }, "is": var("t") });
    let cases = [
        ("b <- pair.a", relation("r/b"), from_pair),
        ("b <- whole.a key y", relation("r/b"), body("a", json!({ "text:": "y" }))),
        ("b <- whole.a any key", relation("r/b"), body("a", var("k"))),
        ("x <- whole.best key y", entry("x"), body("best", json!({ "text:": "y" }))),
        ("x <- whole.a any key", entry("x"), body("a", var("k"))),
    ];
    let reads = [
        ("pair", json!({ "assert": { "with": pair.clone() }, "where": { "this": var("p"), "a": var("a"), "b": var("b") } }), vec!["p", "a", "b"]),
        ("whole", json!({ "assert": { "with": all.clone() }, "where": { "this": var("p"), "a": var("a"), "b": var("b"), "best": var("v"), "best/key": var("k") } }), vec!["p", "a", "b", "v", "k"]),
        ("b", json!({ "assert": { "with": { "value": { "the": "r/b", "cardinality": "one" } } }, "where": { "this": var("p"), "value": var("b") } }), vec!["p", "b"]),
        ("best", json!({ "assert": { "the": best(), "cardinality": "one" }, "where": { "of": var("p"), "is": var("v"), "key": var("k") } }), vec!["p", "v", "k"]),
    ];
    for (at, (name, head, premise)) in cases.into_iter().enumerate() {
        for whole_first in [true, false] {
            let branch = repo.branch(format!("b{at}{whole_first}").as_str());
            let branch = branch.open().perform(&session).await?;
            for facts in [vec![("r/b", 21), ("app.best/x", 22)], vec![("app.best/y", 23)], vec![("r/a", 20)]] {
                let mut transaction = branch.transaction();
                for (the, is) in facts {
                    transaction = transaction.assert(claim(the, is)?);
                }
                transaction.commit().publish().perform(&session).await?;
            }
            let descriptor: DeduceDescriptor =
                serde_json::from_value(json!({ "deduce": [head.clone()], "when": [premise.clone()] }))?;
            let rule = descriptor.compile()?;
            branch.transaction().assert(&rule).commit().publish().perform(&session).await?;
            let mut order: Vec<_> = reads.iter().collect();
            if !whole_first {
                order.reverse();
            }
            for (read, premise, names) in order {
                let premise = Premise::Assert(serde_json::from_value::<Proposition>(premise.clone())?);
                let select = PremiseQuery::new(vec![premise], names.clone())?.this("p")?;
                let rows = branch.query().select(select).perform(&session).try_vec().await?;
                let mut rows: Vec<String> = rows
                    .iter()
                    .map(|row| format!("{:?}", names[1..].iter().map(|n| match row.get(*n) {
                        Some(Value::UnsignedInt(n)) => n.to_string(),
                        Some(Value::String(s)) => s.to_string(),
                        other => format!("{other:?}"),
                    }).collect::<Vec<_>>()))
                    .collect();
                rows.sort();
                println!("PROBE {name}, whole first {whole_first}: {read} {}", rows.join(" "));
            }
        }
    }
    Ok(())
}
