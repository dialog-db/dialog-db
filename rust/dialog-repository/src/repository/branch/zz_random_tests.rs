//! Random programs as 0.5.1 stored them, read here. Prints.
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::{ConceptConclusion, ConceptQuery, Parameters, Term};
use serde_json::json;

use crate::helpers::{arrive, test_repo};

const ONE: (&str, &str) = ("cardinality", "one");

#[derive(serde::Serialize, serde::Deserialize)]
struct Program {
    seed: usize,
    star: bool,
    facts: Vec<(String, String, String, String, bool)>,
    rules: Vec<String>,
    /// Of each rule, its rows as the release before stored them.
    stored: Vec<Vec<(String, String, String, String)>>,
}

fn zz_value(kind: &str, is: &str) -> Result<Value> {
    Ok(match kind {
        "bytes" => Value::Bytes(
            (0..is.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&is[i..i + 2], 16))
                .collect::<Result<_, _>>()?,
        ),
        "entity" => Value::Entity(is.parse()?),
        _ => Value::String(is.into()),
    })
}

async fn zz_rows<S: dialog_peer::PeerSpace>(
    branch: &crate::Branch,
    env: &dialog_peer::Peer<S, dialog_peer::Session>,
    star: bool,
) -> Result<Vec<String>> {
    let mut rows = Vec::new();
    for key in ["a", "b", "c"] {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("f".into(), Term::var("f"));
        terms.insert("f/key".into(), Term::Constant(Value::String(key.into())));
        let mut field =
            json!({ "the": { "domain": "app.ks", "keyed": "dictionary" }, "as": "text:" });
        if star {
            field["cardinality"] = json!("many");
        } else {
            field[ONE.0] = json!(ONE.1);
        }
        let found: Result<Vec<ConceptConclusion>, _> = branch
            .select(ConceptQuery {
                predicate: serde_json::from_value(json!({ "with": { "f": field } }))?,
                terms,
            })
            .perform(env)
            .try_vec()
            .await;
        match found {
            Err(error) => rows.push(format!("FAILS {key} {error}")),
            Ok(found) => {
                for row in found {
                    rows.push(format!(
                        "{} {key} {}",
                        row.get::<Entity>("this")?,
                        row.get::<String>("f")?
                    ));
                }
            }
        }
    }
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn zz_random_stored() -> Result<()> {
    let (env, profile) = test_session_with_peer().await;
    let file = std::env::var("ZZ_PROG")?;
    let programs: Vec<Program> =
        serde_json::from_str(&std::fs::read_to_string(format!("{file}.stored"))?)?;
    for program in &programs {
        let repo = test_repo(&env, &profile).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut facts = Changes::new();
        for (of, the, kind, is, many) in &program.facts {
            let many = if *many {
                Cardinality::Many
            } else {
                Cardinality::One
            };
            facts.associate(the.parse()?, of.parse()?, zz_value(kind, is)?, many);
        }
        branch
            .transaction()
            .assert(facts)
            .commit()
            .publish()
            .perform(&env)
            .await?;
        branch.refresh(&env).await?;
        for rows in &program.stored {
            let mut changes = Changes::new();
            for (the, of, kind, is) in rows {
                changes.associate(
                    the.parse()?,
                    of.parse()?,
                    zz_value(kind, is)?,
                    Cardinality::Many,
                );
            }
            arrive(&branch, &env, changes).await?;
            branch.refresh(&env).await?;
        }
        let done = branch.upgrade_rules().perform(&env).await?;
        branch.refresh(&env).await?;
        println!(
            "ZZR\t{}\t{} of {} moved, {} undecodable\t{:?}",
            program.seed,
            done.reinstalled.len(),
            program.stored.len(),
            done.undecodable.len(),
            zz_rows(&branch, &env, program.star).await?
        );
    }
    Ok(())
}
