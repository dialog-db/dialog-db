//! Review of #2465: the round trips a cold replica waits for to answer a rule.
//!   trips FILE FIRST COUNT      bodies in hex, one a line
//! For each rule: facts that give it answers, in three shapes (as many entities
//! hold each premise; the first premise by relation holds 40 times more; the last
//! does), pushed to a remote; then a replica that holds nothing pulls and asks for
//! what the rule concludes, of every entity and of one. Trees are made from a seed,
//! so two builds read the same tree.
#![allow(deprecated)]
use std::collections::BTreeMap;
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_query::query::Output as _;
use dialog_query::types::Any;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_repository::helpers::{Counting, Order};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal as _;
use serde_json::Value as Json;

/// A fact a premise reads: relation, kind, the variable or constant of each side.
struct Read { premise: usize, the: String, kind: String, of: Json, is: Json }

fn kind(of: &Json) -> String {
    match of { Json::String(kind) => kind.trim_end_matches(':').to_string(),
        Json::Object(map) if map.len() == 1 => map.keys().next().unwrap().trim_end_matches(':').to_string(),
        Json::Null => "text".into(), other => other.to_string() }
}

fn reads(rule: &Json) -> Result<Vec<Read>, String> {
    let mut all = Vec::new();
    for (premise, it) in rule["when"].as_array().ok_or("no when")?.iter().enumerate() {
        let (assert, with) = (&it["assert"], &it["where"]);
        if it.to_string().replace("\"in\":\"memory:\"", "").contains("\"in\":") { return Err("a layer".into()) }
        if assert.is_string() { continue }
        if let Some(fields) = assert["with"].as_object() {
            for (name, field) in fields {
                let the = field["the"].as_str().ok_or_else(|| format!("the {}", field["the"]))?;
                all.push(Read { premise, the: the.into(), kind: kind(&field["as"]), of: with["this"].clone(), is: with[name].clone() });
            }
        } else if let Some(the) = assert["the"]["symbol:"].as_str() {
            let as_ = with["is"]["?"]["type"]["type"].as_object().and_then(|it| it.keys().next().cloned()).unwrap_or("text".into());
            all.push(Read { premise, the: the.into(), kind: as_, of: with["of"].clone(), is: with["is"].clone() });
        } else { return Err(format!("premise {assert}")) }
    }
    if all.is_empty() { return Err("reads nothing".into()) }
    Ok(all)
}

/// The value of a term in the answer `at`.
fn value(term: &Json, kind: &str, at: usize, blank: usize) -> Result<Value, String> {
    let name = match term { Json::Null => format!("blank{blank}"),
        Json::Object(map) if map.contains_key("?") => term["?"]["name"].as_str().map(String::from).unwrap_or(format!("blank{blank}")),
        Json::String(text) if !text.contains(':') || kind == "text" => return Ok(Value::String(text.clone())),
        Json::String(text) if kind == "entity" => return Ok(Value::Entity(text.parse().map_err(|_| "constant")?)),
        other => return Err(format!("term {other}")) };
    let mixed = (at as u32).wrapping_mul(2_654_435_761);
    Ok(match kind {
        "text" | "any" => Value::String(format!("{name} {at:0>40}")),
        "entity" => Value::Entity(format!("id:{name}{mixed:08x}").parse().map_err(|_| "entity")?),
        "float" => Value::Float((at as f64).into()),
        "uint" | "natural" | "unsigned-integer" => Value::UnsignedInt(at as u128),
        "int" | "integer" | "signed-integer" => Value::SignedInt(at as i128),
        "boolean" => Value::Boolean(true),
        other => return Err(format!("kind {other}")),
    })
}

fn facts(reads: &[Read], heavy: Option<usize>) -> Result<Changes, String> {
    let mut changes = Changes::new();
    let premises: Vec<usize> = { let mut order: Vec<(String, usize)> = reads.iter().map(|it| (it.the.clone(), it.premise)).collect(); order.sort(); let mut seen = Vec::new(); for (_, it) in order { if !seen.contains(&it) { seen.push(it) } } seen };
    for (blank, read) in reads.iter().enumerate() {
        let count = match heavy { None => 800, Some(which) => if premises[if which == 0 { 0 } else { premises.len() - 1 }] == read.premise { 2000 } else { 50 } };
        for at in 0..count {
            let Value::Entity(of) = value(&read.of, "entity", at, blank)? else { return Err("of".into()) };
            let the = read.the.parse().map_err(|_| format!("relation {}", read.the))?;
            changes.associate(the, of, value(&read.is, &read.kind, at, blank)?, Cardinality::Many);
        }
    }
    Ok(changes)
}

async fn count(rule: &DeductiveRule, changes: Changes, of: &Entity) -> Result<Vec<String>> {
    let seed = Seed::new(2465);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile.space(seed.name("trips")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
    let location = Location::new(Directory::Temp, unique_name("trips"));
    let site = FileSystem::open(&location).await?;
    repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&site).await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let host = dialog_credentials::Ed25519Signer::import(&[9u8; 32]).await?.did();
    contact(&host).add_address(address.clone()).name("origin").perform(&operator).await?;
    let remote = contact(&host).connect().repository(repository.did()).open().perform(&operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    upstream.transaction().integrate(changes).commit().publish().perform(&operator).await?;
    upstream.transaction().assert(rule.clone()).commit().publish().perform(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;
    let mut said = Vec::new();
    for (order, asked) in [(Order::Together, None), (Order::LastFirstAlone, None), (Order::Together, Some(of))] {
        let (session, peer) = test_session_with_peer().await;
        peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
        let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
        contact(&host).add_address(address.clone()).name("origin").perform(&session).await?;
        let origin = contact(&host).connect().repository(repository.did()).open().perform(&session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        let env = Counting::new(session);
        branch.pull(Download::MinimalRanges).perform(&env).await?.context("adopts")?;
        env.reset();
        let predicate = rule.conclusion().clone();
        let mut terms = Parameters::new();
        for (name, _) in predicate.with().iter() { terms.insert(name.to_string(), Term::<Any>::var(name)); }
        terms.insert("this".into(), match asked { Some(of) => Term::<Any>::constant(of.clone()), None => Term::<Any>::var("this") });
        let session = branch.query(); let query = session.select(ConceptQuery { predicate, terms });
        let (rows, rounds) = env.rounds(order, async { query.perform(&env).try_vec().await }).await;
        let (blocks, bytes) = env.fetched_blocks();
        said.push(format!("{}\t{}\t{blocks}\t{bytes}", match rows { Ok(rows) => format!("{} rows", rows.len()), Err(error) => format!("ERROR {}", error.to_string().chars().take(80).collect::<String>()) }, rounds.len()));
    }
    Ok(said)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (first, take): (usize, usize) = (args[1].parse()?, args[2].parse()?);
    let step: usize = args.get(3).map_or(Ok(1), |it| it.parse())?;
    let mut skipped = BTreeMap::<String, usize>::new();
    let mut done = 0;
    for (at, line) in std::fs::read_to_string(&args[0])?.lines().enumerate().skip(first).step_by(step) {
        if done == take { break }
        let body: Vec<u8> = (0..line.len() / 2).map(|at| u8::from_str_radix(&line[2 * at..2 * at + 2], 16)).collect::<Result<_, _>>()?;
        let Ok(rule) = DeductiveRule::decode(&body) else { *skipped.entry("effect".into()).or_default() += 1; continue };
        // RENAME=k gives each premise's fields other names, which say nothing of the rule.
        let renamed = std::env::var("RENAME").ok().and_then(|it| it.parse::<u32>().ok());
        // A select's own rule concludes a name the engine keeps: another is given.
        let mut json = serde_json::to_value(rule.descriptor())?;
        let mut rule = rule;
        let deduce = json["deduce"].to_string();
        if let Some(salt) = renamed {
            for part in ["when", "unless"] { if !json[part].is_array() { continue }
                for (at, it) in json[part].as_array_mut().into_iter().flatten().enumerate() {
                    if !it["assert"]["with"].is_object() { continue }
                    let name = |key: &str| if key == "this" { key.to_string() } else { format!("{}{key}", (if salt % 2 == 0 { b'a' + (at % 20) as u8 } else { b'z' - (at % 20) as u8 }) as char).replace('#', "n") };
                    for path in ["/assert/with", "/where"] {
                        if let Some(Json::Object(map)) = it.pointer_mut(path) { *map = std::mem::take(map).into_iter().map(|(key, to)| (name(&key), to)).collect() }
                    }
                }
            }
        }
        if let (from, true) = (deduce.find("dialog.n."), true) && (from.is_some() || renamed.is_some()) {
            if let Some(from) = from {
                let kept = &deduce[from..from + deduce[from..].find('/').unwrap_or(0)];
                json["deduce"] = serde_json::from_str(&deduce.replace(kept, "trip.out"))?;
            }
            match serde_json::from_value::<dialog_query::rule::DeductiveRuleDescriptor>(json.clone()).map_err(|it| it.to_string()).and_then(|it| it.compile().map_err(|it| it.to_string())) {
                Ok(named) => rule = named,
                Err(why) => { *skipped.entry(format!("named: {}", why.chars().take(60).collect::<String>())).or_default() += 1; continue }
            }
        }
        let made = reads(&json).and_then(|reads| Ok([facts(&reads, None)?, facts(&reads, Some(0))?, facts(&reads, Some(1))?]));
        let made = match made { Ok(made) => made, Err(why) => { if std::env::var("SHOW").is_ok() { println!("{at} {why} {json}") } *skipped.entry(why.chars().take(24).collect()).or_default() += 1; continue } };
        done += 1;
        let of: Entity = format!("id:this{:08x}", 7u32.wrapping_mul(2_654_435_761)).parse()?;
        for (name, changes) in ["even", "first", "last"].into_iter().zip(made) {
            match count(&rule, changes, &of).await {
                Ok(said) => for (what, it) in ["all", "all, alone", "one"].into_iter().zip(said) { println!("{at}\t{name}\t{what}\t{it}") },
                Err(error) => println!("{at}\t{name}\tERR {}", format!("{error:#}").chars().take(160).collect::<String>()),
            }
        }
    }
    eprintln!("{done} rules, left out: {skipped:?}");
    Ok(())
}
