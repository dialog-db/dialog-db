//! Plays every case of `CASES` (see cases.py) on a branch of its own, pushes
//! the branch to the filesystem space in `OUT/vault`, and writes what each
//! query answers, after each commit, to `OUT/answers.json`.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::path::PathBuf;

use anyhow::{Context as _, Result, bail};
use dialog_corpus::{Changes, Entity, Pick, Selector, Update as _, Value, ValueView};
use dialog_credentials::{Credential, Ed25519Signer, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::Location;
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::{Any, ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_repository::{LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource;
use dialog_varsig::Principal;
use futures_util::TryStreamExt as _;
use serde_json::{Map, Value as Json, json};

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len()).step_by(2).map(|at| u8::from_str_radix(&text[at..at + 2], 16).unwrap()).collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// `{"text:": "a"}` and its like; a number wider than JSON's is a string.
fn value(json: &Json) -> Result<Value> {
    let (tag, held) = json.as_object().and_then(|map| map.iter().next()).context("a tagged value")?;
    let text = held.as_str().map(str::to_string).unwrap_or_else(|| held.to_string());
    Ok(match tag.as_str() {
        "text:" => Value::String(text),
        "natural:" => Value::UnsignedInt(text.parse()?),
        "integer:" => Value::SignedInt(text.parse()?),
        "float:" => Value::Float(text.parse()?),
        "boolean:" => Value::Boolean(text.parse()?),
        "entity:" => Value::Entity(text.parse()?),
        "symbol:" => Value::Symbol(text.parse()?),
        "bytes:" => Value::Bytes(unhex(&text)),
        "record:" => Value::Record(unhex(&text)),
        other => bail!("no value {other}"),
    })
}

fn tagged(value: &ValueView<'_>) -> Json {
    match value {
        ValueView::String(text) => json!({ "text:": text }),
        ValueView::UnsignedInt(n) => json!({ "natural:": n.to_string() }),
        ValueView::SignedInt(n) => json!({ "integer:": n.to_string() }),
        ValueView::Float(n) => json!({ "float:": format!("{n:?}") }),
        ValueView::Boolean(flag) => json!({ "boolean:": flag }),
        ValueView::Entity(entity) => json!({ "entity:": entity.to_string() }),
        ValueView::Symbol(symbol) => json!({ "symbol:": symbol.to_string() }),
        ValueView::Bytes(bytes) => json!({ "bytes:": hex(bytes) }),
        ValueView::Record(bytes) => json!({ "record:": hex(bytes) }),
    }
}

/// The facts of one step. A relation written twice for one entity in the
/// step, or any in a step that says `keep`, is written under `all`.
fn changes(facts: &Json, keep: bool, at: Option<&Entity>) -> Result<Changes> {
    let mut batch = Changes::new();
    let facts: &[Json] = facts.as_array().map(Vec::as_slice).unwrap_or_default();
    for fact in facts {
        let many = facts.iter().filter(|other| other[0] == fact[0] && other[1] == fact[1]).count() > 1;
        let pick = if keep || many { Pick::All } else { Pick::Last };
        let the = fact[0].as_str().context("a relation")?.parse()?;
        let of = fact[1].as_str().context("an entity")?.parse()?;
        let is = value(&fact[2])?;
        match at {
            Some(layer) => batch.associate_in(layer.clone(), the, of, is, pick),
            None => batch.associate(the, of, is, pick),
        }
    }
    Ok(batch)
}

fn query(concept: &Json) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(concept.clone())?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    for name in concept["with"].as_object().context("fields")?.keys() {
        terms.insert(name.clone(), Term::<Any>::var(name));
    }
    Ok(ConceptQuery { predicate, terms })
}

/// The rows of each query, or the error it ends in, sorted.
macro_rules! answers {
    ($on:expr, $queries:expr, $env:expr) => {{
        let mut all = Vec::new();
        for (index, concept) in $queries.iter().enumerate() {
            let started = std::time::Instant::now();
            let read = $on.select(query(concept)?).perform($env).try_vec().await;
            if started.elapsed().as_secs() > 0 {
                println!("query {index} took {:?}: {concept}", started.elapsed());
            }
            all.push(match read {
                Err(error) => json!({ "error": error.to_string() }),
                Ok(rows) => {
                    let mut rows: Vec<Json> = rows
                        .iter()
                        .map(|row| {
                            let mut map = Map::new();
                            map.insert("this".into(), json!(row.entity().to_string()));
                            for name in concept["with"].as_object().unwrap().keys() {
                                let held = row.view(name).flatten().map(|view| tagged(&view));
                                map.insert(name.clone(), held.unwrap_or(Json::Null));
                            }
                            Json::Object(map)
                        })
                        .collect();
                    rows.sort_by_key(Json::to_string);
                    json!(rows)
                }
            });
        }
        json!(all)
    }};
}

#[tokio::test(flavor = "multi_thread")]
async fn capture() -> Result<()> {
    let Ok(cases) = std::env::var("CASES") else { return Ok(()) };
    let out = PathBuf::from(std::env::var("OUT")?);
    let cases: Map<String, Json> = serde_json::from_slice(&std::fs::read(cases)?)?;
    // The space every branch is pushed to, under a key only this test has.
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let vault = Location::at(out.join("vault").to_string_lossy().to_string());
    owned
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(owned.credential().clone()))
        .perform(&FileSystem::open(&vault).await?)
        .await?;

    let mut captured = Map::new();
    let mut failed = 0;
    for (name, case) in &cases {
        let played: Result<Json> = async {
            // A replica of its own: 0.5 answers from what it remembers of a
            // rule another branch installed under the same entity.
            let (operator, profile) = test_session_with_peer().await;
            let chain = owned.access().claim(&owned).delegate(profile.did()).perform(&operator).await?;
            profile.access().save(chain).perform(&operator).await?;
            let host = Principal::did(&Ed25519Signer::generate().await?);
            contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault.clone()))).name("origin").perform(&operator).await?;
            let mine = profile.space("replica").open().perform(&operator).await?;
            let origin = contact("origin").connect().repository(Principal::did(&signer)).open().perform(&operator).await?;
            let branch = mine.branch(name.as_str()).open().perform(&operator).await?;
            let upstream = origin.branch(name.as_str()).open().perform(&operator).await?;
            branch.set_upstream(upstream).perform(&operator).await?;

            let mut transaction = branch.transaction();
            let mut rules = Vec::new();
            let mut inductive = false;
            for rule in case["rules"].as_array().into_iter().flatten() {
                let stored = rule["body"].as_str().map(unhex);
                let deductive = match &stored {
                    Some(body) => DeductiveRule::decode(body).ok(),
                    None if rule.get("deduce").is_some() => Some(serde_json::from_value(rule.clone()).context("deductive")?),
                    None => None,
                };
                if let Some(rule) = deductive {
                    rule.try_encode().context("0.5 has no stored form for it")?;
                    rules.push(json!({ "entity": rule.this().to_string(), "body": hex(&rule.encode()) }));
                    transaction = transaction.assert(rule);
                } else {
                    let rule: InductiveRule = match &stored {
                        Some(body) => InductiveRule::decode(body).map_err(anyhow::Error::msg)?,
                        None => serde_json::from_value(rule.clone()).context("inductive")?,
                    };
                    rules.push(json!({ "entity": rule.this().to_string(), "body": hex(&rule.encode()) }));
                    inductive = true;
                    transaction = transaction.assert(rule);
                }
            }
            for fact in case["facts"].as_array().into_iter().flatten() {
                inductive |= fact[0] == "dialog.rule/induces";
                if fact[0] == "dialog.rule/source" {
                    rules.push(json!({ "entity": fact[1], "body": fact[2]["bytes:"] }));
                }
            }
            for (layer, kind) in case["layers"].as_object().into_iter().flatten() {
                let kind = if kind == "channel" { LayerType::Channel } else { LayerType::Session };
                transaction = transaction.assert(LayerDeclaration::new(layer.parse()?, kind));
            }
            if case["facts"].is_array() {
                transaction = transaction.integrate(changes(&case["facts"], true, None)?);
            }
            for concept in case["transient"].as_array().into_iter().flatten() {
                let concept: ConceptDescriptor = serde_json::from_value(concept.clone())?;
                let mut marker = Changes::new();
                marker.associate("dialog.concept/transient".parse()?, concept.this(), Value::Boolean(true), Pick::Last);
                transaction = transaction.integrate(marker);
            }
            transaction.commit().publish().perform(&operator).await.context("install")?;
            branch.refresh(&operator).await?;

            let begun = std::time::Instant::now();
            let steps = case["steps"].as_array().context("steps")?;
            let queries = case["ask"].as_array().context("queries")?;
            // What an inductive rule does is seen in the commit after, so
            // the last commit of such a case is left for the reader.
            let pushed = match case["pushed"].as_u64() {
                Some(pushed) => pushed as usize,
                None if inductive => steps.len() - 1,
                None => steps.len(),
            };
            // Nor does a push carry what a layer in memory holds.
            let pushed = steps.iter().position(|step| step["at"].is_string()).map_or(pushed, |at| at.min(pushed));
            let stack = match case["stack"] == json!(true) {
                true => Some(branch.stack().perform(&operator).await?),
                false => None,
            };
            let mut answers = Vec::new();
            for at in 0..=steps.len() {
                if at > 0 {
                    let step = &steps[at - 1];
                    let layer = step["at"].as_str().map(str::parse).transpose()?;
                    let asserted = changes(&step["assert"], step["keep"] == json!(true), layer.as_ref())?;
                    let dispatched = changes(&step["dispatch"], false, None)?;
                    match &stack {
                        Some(stack) => {
                            stack.transaction().integrate(asserted).dispatch(dispatched).commit().publish().perform(&operator).await?;
                        }
                        None => {
                            branch.transaction().integrate(asserted).dispatch(dispatched).commit().publish().perform(&operator).await?;
                        }
                    }
                    branch.refresh(&operator).await?;
                }
                if case["facts"].is_array() {
                    println!("{name}: commit {at} done after {:?}", begun.elapsed());
                }
                answers.push(match &stack {
                    Some(stack) => answers!(stack.query(), queries, &operator),
                    None => answers!(branch, queries, &operator),
                });
                if at == pushed {
                    branch.push().perform(&operator).await.context("push")?;
                }
            }
            let held: Vec<_> = branch
                .claims()
                .select(Selector::new().the_starting_with("dialog.rule/"))
                .to_owned()
                .perform(&operator)
                .await?
                .try_collect()
                .await?;
            Ok(json!({
                "rules": rules, "facts": case["facts"], "steps": steps, "ask": queries, "pushed": pushed,
                "stack": stack.is_some(), "layers": case["layers"], "transient": case["transient"], "device": case["device"],
                "rule-facts": held.len(), "answers": answers,
            }))
        }
        .await;
        match played {
            Ok(played) => {
                captured.insert(name.clone(), played);
            }
            Err(error) => {
                failed += 1;
                println!("FAILED {name}: {error:#}");
            }
        }
    }
    println!("{} captured, {failed} failed", captured.len());
    std::fs::write(out.join("answers.json"), serde_json::to_vec_pretty(&captured)?)?;
    Ok(())
}

