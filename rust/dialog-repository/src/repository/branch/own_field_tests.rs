//! One field of a concept that a rule concludes from a read of the same
//! concept (#1635).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Value;
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeStatement, Cardinality, Premise, Relation};
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;

fn text(value: &str) -> Value {
    Value::String(value.into())
}

fn number(value: u128) -> Value {
    Value::UnsignedInt(value)
}

/// A rule may conclude one field of a concept from a read of the same
/// concept (#1635). What the concept answers of the field is what the field's
/// relation answers, a collection's entry among them, whichever is asked
/// first.
#[dialog_common::test]
async fn it_answers_a_field_concluded_from_its_own_concept_as_its_relation_does() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let best = || json!({ "domain": "app.best", "keyed": "dictionary" });
    let one = |the: Json| json!({ "the": the, "cardinality": "one" });
    let pair = json!({ "a": one(json!("r/a")), "b": one(json!("r/b")) });
    let mut all = pair.clone();
    all["best"] = one(best());

    // The body `{a, b, best}`, what is concluded read at `at`.
    let body = |at: &str, key: Json| {
        let mut terms = json!({
            "this": var("p"), "a": var("va"), "b": var("vb"),
            "best": var("vc"), "best/key": key,
        });
        terms[at] = var("t");
        json!({ "assert": { "with": all.clone() }, "where": terms })
    };
    let pairs = json!({
        "assert": { "with": pair },
        "where": { "this": var("p"), "a": var("t"), "b": var("vb") },
    });
    let y = || json!({ "text:": "y" });
    let b = json!({ "attribute": one(json!("r/b")), "of": var("p"), "is": var("t") });
    let x = json!({
        "attribute": one(best()), "of": var("p"), "key": { "text:": "x" }, "is": var("t"),
    });

    let whole = json!({
        "assert": { "with": all.clone() },
        "where": {
            "this": var("p"), "a": var("a"), "b": var("b"),
            "best": var("v"), "best/key": var("k"),
        },
    });
    let relation = |the: &str, name: &str| {
        json!({
            "assert": { "with": { "value": one(json!(the)) } },
            "where": { "this": var("p"), "value": var(name) },
        })
    };
    let entries = json!({
        "assert": one(best()),
        "where": { "of": var("p"), "is": var("v"), "key": var("k") },
    });
    let names = ["p", "a", "b", "v", "k"];
    let whole = vec![whole];
    let joined = vec![relation("r/a", "a"), relation("r/b", "b"), entries];

    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    for (at, (head, premise, wanted)) in [
        (&b, pairs, [20, 20, 22, 23]),
        (&b, body("a", y()), [20, 20, 22, 23]),
        (&b, body("a", var("k")), [20, 20, 22, 23]),
        (&x, body("best", y()), [20, 21, 23, 23]),
        (&x, body("a", var("k")), [20, 21, 20, 23]),
    ]
    .into_iter()
    .enumerate()
    {
        for whole_first in [true, false] {
            let name = format!("own{at}{whole_first}");
            let branch = repo.branch(name.as_str()).open();
            let branch = branch.perform(&session).await?;
            for facts in [
                vec![("r/b", 21), ("app.best/x", 22)],
                vec![("app.best/y", 23)],
                vec![("r/a", 20)],
            ] {
                let mut transaction = branch.transaction();
                for (the, is) in facts {
                    transaction = transaction.assert(AttributeStatement {
                        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
                        of: "p:1".parse()?,
                        is: number(is),
                        cardinality: Some(Cardinality::Many),
                    });
                }
                transaction.commit().publish().perform(&session).await?;
            }
            let rule: DeduceDescriptor =
                serde_json::from_value(json!({ "deduce": [head], "when": [premise] }))?;
            let rule = rule.compile()?;
            let transaction = branch.transaction().assert(&rule);
            transaction.commit().publish().perform(&session).await?;

            let [a, b, x, y] = wanted.map(|value| Some(number(value)));
            let (xs, ys) = (Some(text("x")), Some(text("y")));
            let expected = [
                format!("{:?}", [&a, &b, &x, &xs]),
                format!("{:?}", [&a, &b, &y, &ys]),
            ];
            let mut reads = [("whole", &whole), ("joined", &joined)];
            if !whole_first {
                reads.reverse();
            }
            for (read, premises) in reads {
                let premises = premises
                    .iter()
                    .map(|premise| Ok(Premise::Assert(serde_json::from_value(premise.clone())?)))
                    .collect::<Result<Vec<_>>>()?;
                let select = PremiseQuery::new(premises, names)?.this("p")?;
                let query = branch.query();
                let rows = query.select(select).perform(&session).try_vec().await?;
                let mut rows: Vec<String> = rows
                    .iter()
                    .map(|row| format!("{:?}", ["a", "b", "v", "k"].map(|name| row.get(name))))
                    .collect();
                rows.sort();
                assert_eq!(
                    rows, expected,
                    "rule {at}, {read}, whole first {whole_first}"
                );
            }
        }
    }
    Ok(())
}
