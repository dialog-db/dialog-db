//! Random programs on 0.5.1: what it takes, stores and answers. Prints.
use anyhow::Result;
use dialog_corpus::{Changes, Entity, Instruction, Pick, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptConclusion, ConceptQuery, Parameters, Statement as _, Term};
use serde_json::json;

use crate::helpers::test_repo;

const ONE: (&str, &str) = ("pick", "last:");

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
        let mut field = json!({ "the": { "domain": "app.ks", "keyed": "dictionary" }, "as": "text:" });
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
                    rows.push(format!("{} {key} {}", row.get::<Entity>("this")?, row.get::<String>("f")?));
                }
            }
        }
    }
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn zz_random_old() -> Result<()> {
    let (env, profile) = test_session_with_peer().await;
    let file = std::env::var("ZZ_PROG")?;
    let mut programs: Vec<Program> = serde_json::from_str(&std::fs::read_to_string(&file)?)?;
    for program in &mut programs {
        let repo = test_repo(&env, &profile).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut facts = Changes::new();
        for (of, the, kind, is, many) in &program.facts {
            let pick = if *many { Pick::All } else { Pick::Last };
            facts.associate(the.parse()?, of.parse()?, zz_value(kind, is)?, pick);
        }
        branch.transaction().integrate(facts).commit().publish().perform(&env).await?;
        branch.refresh(&env).await?;
        let mut said = String::new();
        for rule in &program.rules {
            let rule = serde_json::from_str::<DeductiveRuleDescriptor>(rule)
                .map_err(|error| error.to_string())
                .and_then(|rule| rule.compile().map_err(|error| error.to_string()));
            let rule = match rule {
                Ok(rule) => rule,
                Err(error) => {
                    said.push('c');
                    if program.seed < 40 {
                        println!("ZZC {error}");
                    }
                    continue;
                }
            };
            let done = branch.transaction().assert(&rule).commit().publish().perform(&env).await;
            branch.refresh(&env).await?;
            if done.is_err() {
                said.push('s');
                continue;
            }
            said.push('.');
            let mut rows = Changes::new();
            rule.clone().assert(&mut rows);
            let mut stored = Vec::new();
            for row in rows.into_instructions() {
                let Instruction::Assert(fact, _) = row else { continue };
                let (kind, is) = match &fact.is {
                    Value::Bytes(bytes) => ("bytes", bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()),
                    Value::Entity(of) => ("entity", of.to_string()),
                    Value::String(text) => ("text", text.clone()),
                    other => anyhow::bail!("{other:?}"),
                };
                stored.push((fact.the.to_string(), fact.of.to_string(), kind.to_string(), is));
            }
            program.stored.push(stored);
        }
        println!("ZZR\t{}\t{said}\t{:?}", program.seed, zz_rows(&branch, &env, program.star).await?);
    }
    std::fs::write(format!("{file}.stored"), serde_json::to_string(&programs)?)?;
    Ok(())
}
