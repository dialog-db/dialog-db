//! Rules as 0.5.1 stored them, read here. Prints; asserts nothing.
use anyhow::{Context as _, Result};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::{ConceptConclusion, ConceptQuery, Parameters, Term};
use serde_json::json;

use crate::helpers::{arrive, test_repo};

type Fact = (&'static str, &'static str, &'static str);

#[tokio::test]
async fn zz_stored_by_051() -> Result<()> {
    let (env, profile) = test_session_with_peer().await;
    let text = std::fs::read_to_string(std::env::var("ZZ_RULES")?)?;
    let rows: Vec<Vec<&str>> = text
        .lines()
        .map(|line| line.split('\t').collect())
        .collect();
    let programs: &[(&str, &[Fact])] = &[
        ("theirs", &[("p:1", "a", "open")]),
        ("turned", &[("p:1", "a", "open")]),
        (
            "of the parent",
            &[
                ("p:1", "a", "open"),
                ("p:2", "up", "p:1"),
                ("p:3", "up", "p:2"),
            ],
        ),
        ("both named", &[("p:1", "a", "open"), ("p:2", "b", "yes")]),
        ("handed on", &[("p:1", "a", "open"), ("p:2", "b", "yes")]),
        ("unless", &[("p:1", "a", "open"), ("p:2", "c", "open")]),
        (
            "status",
            &[
                ("p:1", "a", "open"),
                ("p:2", "a", "shut"),
                ("p:3", "up", "p:1"),
            ],
        ),
    ];
    for (name, facts) in programs {
        for last in [true, false] {
            for entries in [true, false] {
                let repo = test_repo(&env, &profile).await;
                let branch = repo.branch("main").open().perform(&env).await?;
                for (of, key, is) in *facts {
                    let mut changes = Changes::new();
                    let (the, is) = match *key {
                        "up" => ("r/up".to_string(), Value::Entity(is.parse()?)),
                        key => (format!("k.s/{key}"), Value::String((*is).into())),
                    };
                    changes.associate(the.parse()?, of.parse()?, is, Cardinality::One);
                    branch
                        .transaction()
                        .assert(changes)
                        .commit()
                        .publish()
                        .perform(&env)
                        .await?;
                    branch.refresh(&env).await?;
                }
                // One rule a commit, as 0.5.1 saved them: each rule's rows
                // stand together in the file.
                let of_program = rows.iter().filter(|row| {
                    row[0] == *name && row[1] == last.to_string() && row[2] == entries.to_string()
                });
                let mut order: Vec<&str> = Vec::new();
                let mut stored: Vec<Changes> = Vec::new();
                for row in of_program {
                    let of = row[4];
                    let at = match order.iter().position(|held| *held == of) {
                        Some(at) => at,
                        None => {
                            order.push(of);
                            stored.push(Changes::new());
                            order.len() - 1
                        }
                    };
                    let is = match row[5] {
                        "bytes" => {
                            let bytes: Vec<u8> = (0..row[6].len())
                                .step_by(2)
                                .map(|i| u8::from_str_radix(&row[6][i..i + 2], 16))
                                .collect::<Result<_, _>>()?;
                            if let Err(error) = dialog_query::DeductiveRule::decode(&bytes) {
                                println!(
                                    "ZZ NEW decode {name} last {last} entries {entries}: {error}"
                                );
                            }
                            Value::Bytes(bytes)
                        }
                        "entity" => Value::Entity(row[6].parse()?),
                        "natural" => Value::UnsignedInt(row[6].parse()?),
                        "text" => Value::String(row[6].into()),
                        other => anyhow::bail!("{other} {row:?}"),
                    };
                    stored[at].associate(row[3].parse()?, of.parse()?, is, Cardinality::Many);
                }
                let count = stored.len();
                for rows in stored {
                    arrive(&branch, &env, rows).await?;
                    branch.refresh(&env).await?;
                }
                for upgraded in [false, true] {
                    let mut note = String::new();
                    if upgraded {
                        let done = branch
                            .upgrade_rules()
                            .perform(&env)
                            .await
                            .context("upgrade")?;
                        note = format!(
                            "moved {} undecodable {} unmapped {:?}",
                            done.reinstalled.len(),
                            done.undecodable.len(),
                            done.unmapped
                        );
                        branch.refresh(&env).await?;
                    }
                    let mut rows = Vec::new();
                    for of in ["p:1", "p:2", "p:3"] {
                        for key in ["a", "b", "c"] {
                            let mut terms = Parameters::new();
                            terms.insert("this".into(), Term::from(of.parse::<Entity>()?).into());
                            terms.insert("f".into(), Term::var("f"));
                            if entries {
                                terms.insert(
                                    "f/key".into(),
                                    Term::Constant(Value::String(key.into())),
                                );
                            }
                            let the = match entries {
                                true => json!({ "domain": "k.s", "keyed": "dictionary" }),
                                false => json!(format!("k.s/{key}")),
                            };
                            let many = if last { "one" } else { "many" };
                            let found = branch
                                .select(ConceptQuery {
                                    predicate: serde_json::from_value(json!({ "with": { "f": {
                                        "the": the, "as": "text:", "cardinality": many
                                    } } }))?,
                                    terms,
                                })
                                .perform(&env)
                                .try_vec()
                                .await;
                            let found: Vec<ConceptConclusion> = match found {
                                Err(error) => {
                                    rows.push(format!("{of} {key} FAILS {error}"));
                                    continue;
                                }
                                Ok(found) => found,
                            };
                            for row in found {
                                rows.push(format!("{of} {key} {}", row.get::<String>("f")?));
                            }
                        }
                    }
                    let mut terms = Parameters::new();
                    terms.insert("this".into(), Term::var("this"));
                    terms.insert("concept".into(), Term::var("concept"));
                    let aside: Vec<ConceptConclusion> = branch
                        .select(ConceptQuery {
                            predicate: serde_json::from_value(json!({ "with": { "concept": {
                                "the": "dialog.rule/quarantined", "as": "entity:", "cardinality": "many"
                            } } }))?,
                            terms,
                        })
                        .perform(&env)
                        .try_vec()
                        .await?;
                    println!(
                        "ZZ NEW {name} last {last} entries {entries}: rules {count} upgraded {upgraded} {note} aside {} {rows:?}",
                        aside.len()
                    );
                }
            }
        }
    }
    Ok(())
}
