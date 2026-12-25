//! Pulls every branch of the 0.5.0 space in `STORES/vault`, upgrades its rules
//! and compares what each query of `STORES/answers.json` answers, now and
//! after each commit 0.5.0 made past the pushed one.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::path::PathBuf;

use anyhow::{Context as _, Result, bail};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value, ValueView};
use dialog_credentials::{Credential, Ed25519Signer, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::Location;
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::{Any, ConceptDescriptor, ConceptQuery, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_repository::{Download, Repository, RepositoryExt as _, SiteAddress, contact};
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
        #[allow(unreachable_patterns)]
        other => json!({ "other:": format!("{other:?}") }),
    }
}

/// The facts of one step. A relation written twice for one entity in the
/// step, or any in a step that says `keep`, is written under `all`.
fn changes(facts: &Json, keep: bool, at: Option<&Entity>) -> Result<Changes> {
    let mut batch = Changes::new();
    let facts: &[Json] = facts.as_array().map(Vec::as_slice).unwrap_or_default();
    for fact in facts {
        let many = facts.iter().filter(|other| other[0] == fact[0] && other[1] == fact[1]).count() > 1;
        let pick = if keep || many { Cardinality::Many } else { Cardinality::One };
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

/// A concept 0.5.0 was asked for, as it is asked for now: a pick is a
/// cardinality, and the loopback has another name. `false` where the concept
/// ranks its candidates, which no concept says now.
fn translate(json: &mut Json) -> bool {
    match json {
        Json::Object(map) => {
            let mut plain = !map.get("the").is_some_and(Json::is_array) && !map.get("as").is_some_and(Json::is_array);
            if let Some(pick) = map.remove("pick") {
                match pick.as_str() {
                    Some("all:") => { map.insert("cardinality".into(), json!("many")); }
                    Some("last:") => {}
                    _ => plain = false,
                }
            }
            map.values_mut().fold(plain, |plain, held| translate(held) && plain)
        }
        Json::Array(list) => list.iter_mut().fold(true, |plain, held| translate(held) && plain),
        Json::String(text) if text.starts_with("control:") => {
            *text = text.replacen("control:", "channel:", 1);
            true
        }
        _ => true,
    }
}

/// The rows with every integer spelled one way: 0.5.0 told a natural from an
/// integer, and a natural is an integer now.
fn integers(rows: Json) -> Json {
    let text = rows.to_string().replace("\"natural:\"", "\"integer:\"");
    let mut rows: Json = serde_json::from_str(&text).unwrap();
    if let Some(rows) = rows.as_array_mut() {
        rows.sort_by_key(Json::to_string);
    }
    rows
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
async fn replay() -> Result<()> {
    let Ok(stores) = std::env::var("STORES") else { return Ok(()) };
    let stores = PathBuf::from(stores);
    let only = std::env::var("ONLY").unwrap_or_default();
    let cases: Map<String, Json> = serde_json::from_slice(&std::fs::read(stores.join("answers.json"))?)?;
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let vault = Location::at(stores.join("vault").to_string_lossy().to_string());
    // The stores are kept without the key file; it is this constant test key.
    owned
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(owned.credential().clone()))
        .perform(&FileSystem::open(&vault).await?)
        .await?;
    let (mut same, mut total) = (0, 0);
    for (name, case) in cases.iter().filter(|(name, _)| name.contains(&only)) {
        total += 1;
        let begun = std::time::Instant::now();
        let played: Result<Vec<String>> = async {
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
            branch.pull(Download::MinimalRanges).perform(&operator).await.context("pull")?;
            let upgraded = branch.upgrade_rules().perform(&operator).await.context("upgrade")?;
            branch.refresh(&operator).await?;

            let mut notes = Vec::new();
            for (what, count) in [
                ("undecodable", upgraded.undecodable.len()),
                ("unmapped", upgraded.unmapped.len()),
                ("set aside", upgraded.set_aside.len()),
            ] {
                if count > 0 {
                    notes.push(format!("{what}: {count}"));
                }
            }
            if !upgraded.undecodable.is_empty() {
                for rule in case["rules"].as_array().into_iter().flatten() {
                    let body = unhex(rule["body"].as_str().unwrap_or_default());
                    let a = dialog_query::rule::DeductiveRule::decode(&body).err();
                    let b = dialog_query::rule::InductiveRule::decode(&body).err();
                    if let (Some(a), Some(b)) = (a, b) {
                        notes.push(format!("  {a} / {b} / {:?}", dialog_query::migration::rewrite_body(&body)));
                    }
                }
            }
            for (_, why) in &upgraded.unmapped {
                notes.push(format!("  {why:?}"));
            }
            let mut queries = case["ask"].as_array().context("queries")?.clone();
            let plain: Vec<bool> = queries.iter_mut().map(translate).collect();
            let stack = match case["stack"] == json!(true) {
                true => Some(branch.stack().perform(&operator).await.context("stack")?),
                false => None,
            };
            let steps = case["steps"].as_array().context("steps")?;
            let pushed = case["pushed"].as_u64().context("pushed")? as usize;
            for at in pushed..=steps.len() {
                if at > pushed {
                    let mut step = steps[at - 1].clone();
                    translate(&mut step);
                    let layer = step["at"].as_str().map(str::parse).transpose()?;
                    let asserted = changes(&step["assert"], step["keep"] == json!(true), layer.as_ref())?;
                    let dispatched = changes(&step["dispatch"], false, None)?;
                    match &stack {
                        Some(stack) => {
                            stack.transaction().integrate(asserted).dispatch(dispatched).commit().publish().perform(&operator).await.context("commit")?;
                        }
                        None => {
                            branch.transaction().integrate(asserted).dispatch(dispatched).commit().publish().perform(&operator).await.context("commit")?;
                        }
                    }
                    branch.refresh(&operator).await?;
                }
                let now = match &stack {
                    Some(stack) => answers!(stack.query(), &queries, &operator),
                    None => answers!(branch, &queries, &operator),
                };
                for (index, now) in now.as_array().unwrap().iter().enumerate() {
                    let mut was = case["answers"][at][index].clone();
                    translate(&mut was);
                    let (was, now) = (integers(was), integers(now.clone()));
                    if !plain[index] || case["unstable"].as_array().is_some_and(|all| all.contains(&json!(index))) || now == was {
                        continue;
                    }
                    let lost = was.as_array().into_iter().flatten().filter(|row| !now.as_array().is_some_and(|now| now.contains(row)));
                    let new = now.as_array().into_iter().flatten().filter(|row| !was.as_array().is_some_and(|was| was.contains(row)));
                    let show = |rows: Vec<&Json>| format!("{} {}", rows.len(), rows.iter().take(2).map(|row| row.to_string()).collect::<Vec<_>>().join(" "));
                    notes.push(format!("step {at} query {index}: lost {} | new {} {}", show(lost.collect()), show(new.collect()), now["error"].as_str().unwrap_or_default()));
                }
            }
            Ok(notes)
        }
        .await;
        match played {
            Ok(notes) if !notes.iter().any(|note| note.starts_with("step")) => {
                same += 1;
                if !notes.is_empty() {
                    println!("same {name}: {}", notes.join("; "));
                }
            }
            Ok(notes) => println!("DIFFERS {name}\n    {}", notes.join("\n    ")),
            Err(error) => println!("FAILED {name}: {error:#}"),
        }
        if begun.elapsed().as_secs() > 5 {
            println!("{name} took {:?}", begun.elapsed());
        }
    }
    println!("{same} of {total} answer as 0.5.0 did");
    Ok(())
}
