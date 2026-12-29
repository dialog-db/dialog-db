//! What a rule finds that names `4` through a concept, printed for #1802.
#![cfg(all(feature = "helpers", not(target_arch = "wasm32")))]
#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::Value;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::attribute::AttributeStatement;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::deductive::descriptor::DeductiveRuleDescriptor;
use dialog_query::*;
use serde_json::json;

fn fact(the: &str, of: &str, is: Value, cardinality: Cardinality) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: the.parse()?,
        of: of.parse()?,
        is,
        cause: None,
        cardinality: Some(cardinality),
        pick: None,
    })
}

#[tokio::test]
async fn it_prints_what_a_rule_naming_a_number_finds() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let held = [
        Value::UnsignedInt(4),
        Value::Float(4.0),
        Value::Float(4.3),
        Value::Float(4.999),
        Value::UnsignedInt(5),
    ];
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut at = 0;
    for kind in ["integer:", "float:"] {
        for beside in ["n/t", "mark/value", "a/first"] {
            for many in [false, true] {
                for others in [0, 200] {
                    for form in ["written", "written last", "tied", "unless"] {
                        at += 1;
                        let branch = repo
                            .branch(format!("b{at}"))
                            .open()
                            .perform(&session)
                            .await?;
                        let mut edit = branch.transaction();
                        for (n, is) in held.iter().enumerate() {
                            let cardinality = if many {
                                Cardinality::Many
                            } else {
                                Cardinality::One
                            };
                            let of = format!("id:{n}");
                            edit = edit
                                .assert(fact("n/x", &of, is.clone(), cardinality)?)
                                .assert(fact(
                                    beside,
                                    &of,
                                    Value::String(format!("{is:?}")),
                                    Cardinality::One,
                                )?);
                        }
                        for n in 0..others {
                            let of = format!("id:other{n}");
                            edit = edit.assert(fact(
                                beside,
                                &of,
                                Value::String("other".into()),
                                Cardinality::One,
                            )?);
                        }
                        edit.commit().publish().perform(&session).await?;

                        let mut number = json!({ "the": "n/x", "as": kind });
                        if many {
                            number["cardinality"] = json!("many");
                        }
                        let is = if form == "tied" { var("x") } else { json!(4) };
                        let named = json!({
                            "assert": { "with": { "v": number } },
                            "where": { "this": var("this"), "v": is }
                        });
                        let marked = json!({
                            "assert": { "with": { "v": { "the": beside, "as": "text:" } } },
                            "where": { "this": var("this"), "v": var("v") }
                        });
                        let mut body = json!({
                            "deduce": { "with": { "v": { "the": "n/out", "as": "text:" } } },
                            "when": [named, marked]
                        });
                        match form {
                            "written last" => body["when"] = json!([marked, named]),
                            "tied" => body["when"].as_array_mut().expect("a list").push(
                                json!({ "assert": "==", "where": { "this": var("x"), "is": 4 } }),
                            ),
                            "unless" => {
                                body["when"] = json!([marked]);
                                body["unless"] = json!([named]);
                            }
                            _ => {}
                        }
                        let rule =
                            serde_json::from_value::<DeductiveRuleDescriptor>(body)?.compile()?;
                        branch
                            .transaction()
                            .assert(rule)
                            .commit()
                            .publish()
                            .perform(&session)
                            .await?;

                        let mut terms = Parameters::new();
                        for name in ["this", "v"] {
                            terms.insert(name.into(), Term::var(name));
                        }
                        let query = ConceptQuery {
                            terms,
                            predicate: serde_json::from_value(
                                json!({ "with": { "v": { "the": "n/out", "as": "text:" } } }),
                            )?,
                        };
                        let rows = branch
                            .query()
                            .select(query)
                            .perform(&session)
                            .try_vec()
                            .await?;
                        let mut found = Vec::new();
                        for row in &rows {
                            if let Value::String(it) =
                                row.source().lookup(&Term::<Any>::var("v"))?.content()?
                                && it != "other"
                            {
                                found.push(it);
                            }
                        }
                        found.sort();
                        println!(
                            "FOUND {kind} {form}, beside {beside}, many {many}, others {others}: {found:?}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
