use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_corpus::{Changes, Entity, FetchBudget, Speculation, Statement as _, Value, Cardinality};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::rule::{DeductiveRule, DeductiveRuleDescriptor};
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Relation, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};
use std::io::Write as _;

use super::cold_lookup_tests::entity;
use crate::helpers::{Counting, Order, connect};
use crate::{CommitError, Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress, memory_layer};

struct Dice(u64);
impl Dice {
    fn roll(&mut self, of: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        ((z ^ (z >> 31)) % of as u64) as usize
    }
    fn shuffle<T>(&mut self, of: &mut [T]) {
        for at in (1..of.len()).rev() { of.swap(at, self.roll(at + 1)); }
    }
}
fn env(name: &str, or: u64) -> u64 {
    std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or)
}
fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }

const ATTRS: [&str; 4] = ["t/a", "t/b", "t/c", "t/d"];

/// A rule that concludes `r{at}/v`.
fn body(dice: &mut Dice, at: usize, named: bool) -> Json {
    let read = |the: &str, of: &str, is: Json, optional: bool| {
        let mut read = json!({ "assert": { "the": { "symbol:": the }, "cardinality": "one" }, "where": { "of": var(of), "is": is } });
        if optional { read["assert"]["optional"] = json!(true); }
        if named { read["where"]["in"] = json!("memory:"); }
        read
    };
    let mut when = Vec::new();
    let mut unless = Vec::new();
    // Numbers sure to be there, and those that may be missing.
    let mut there: Vec<String> = Vec::new();
    let mut maybe: Vec<String> = Vec::new();
    let reads = 2 + dice.roll(3);
    let mut attrs = ATTRS.to_vec();
    dice.shuffle(&mut attrs);
    for (nth, the) in attrs.iter().take(reads).enumerate() {
        let name = format!("{}{nth}", ["x", "b", "q", "z"][dice.roll(4)]);
        let optional = nth > 0 && dice.roll(4) == 0;
        if !optional && !there.is_empty() && dice.roll(12) == 0 {
            when.push(read(the, "this", var(&there[0]), false));
        } else if !optional && dice.roll(14) == 0 {
            when.push(read(the, "this", json!({ "natural:": dice.roll(9) }), false));
        } else {
            when.push(read(the, "this", var(&name), optional));
            if optional { maybe.push(name) } else { there.push(name) }
        }
    }
    if there.is_empty() {
        when.push(read("t/e", "this", var("e"), false));
        there.push("e".into());
    }
    let mut made = 0;
    for _ in 0..1 + dice.roll(3) {
        let a = there[dice.roll(there.len())].clone();
        let b = match dice.roll(3) { 0 => json!({ "natural:": 1 + dice.roll(6) }), _ => var(&there[dice.roll(there.len())]) };
        let new = format!("{}m{made}", ["a", "s", "y"][dice.roll(3)]);
        let compared = ["<", "<=", ">", ">="][dice.roll(4)];
        let compare = json!({ "assert": compared, "where": { "of": var(&a), "with": b.clone() } });
        match dice.roll(9) {
            0 | 1 | 2 => {
                when.push(json!({ "assert": "math/sum", "where": { "of": var(&a), "with": b, "is": var(&new) } }));
                there.push(new);
                made += 1;
            }
            3 => {
                let from = maybe.first().cloned().unwrap_or(a);
                when.push(json!({ "assert": "coalesce", "where": { "source": var(&from), "fallback": { "natural:": 3 }, "is": var(&new) } }));
                there.push(new);
                made += 1;
            }
            4 | 5 => when.push(compare),
            6 => unless.push(compare),
            7 => unless.push(json!({ "assert": "math/sum", "where": { "of": var(&a), "with": b, "is": { "natural:": dice.roll(12) } } })),
            _ => {
                // A computed or read number keys another read.
                let key = there.last().expect("one").clone();
                when.push(read(["t/a", "t/key"][dice.roll(2)], "other", var(&key), false));
                if dice.roll(2) == 0 {
                    when.push(read("t/b", "other", var(&new), false));
                    there.push(new);
                    made += 1;
                }
            }
        }
    }
    match dice.roll(8) {
        0 => {
            when.push(read("t/to", "this", var("next"), false));
            when.push(read("t/b", "next", var("far"), dice.roll(3) == 0));
        }
        1 => unless.push(read("t/e", "this", json!({ "?": {} }), false)),
        2 => when.push(read(["made/a", "made/few"][dice.roll(2)], "this", var("derived"), dice.roll(3) == 0)),
        _ => {}
    }
    dice.shuffle(&mut when);
    let head = there[dice.roll(there.len())].clone();
    let value = |json: &mut Json| {
        if let Some(when) = json.as_array_mut() { let _ = when; }
    };
    value(&mut json!([]));
    let mut rule = json!({
        "deduce": [{ "attribute": { "the": format!("r{at}/v"), "cardinality": "many" }, "of": var("this"), "is": var(&head) }],
        "when": when });
    if !unless.is_empty() { rule["unless"] = json!(unless); }
    rule
}

fn compiled(rule: &Json) -> Result<DeductiveRule> {
    if rule["deduce"].is_array() {
        let rule: dialog_query::rule::DeduceDescriptor = serde_json::from_value(rule.clone())?;
        return Ok(rule.compile()?);
    }
    let rule: DeductiveRuleDescriptor = serde_json::from_value(rule.clone())?;
    Ok(rule.compile()?)
}

fn asking(at: usize, this: Option<Entity>, is: Option<u128>) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), this.map_or_else(|| Term::var("this"), |this| Term::Constant(Value::Entity(this))));
    terms.insert("x".into(), is.map_or_else(|| Term::var("x"), |is| Term::Constant(Value::UnsignedInt(is))));
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "x": { "the": format!("r{at}/v"), "cardinality": "many" } } }))?;
    Ok(ConceptQuery { predicate, terms })
}

fn fact(the: &str, of: usize, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement { the: the.parse()?, of: entity(of).parse()?, is, cardinality: Some(Cardinality::One) })
}

/// ZZ_FROM..ZZ_TO: databases, ZZ_RULES of each. ZZ_LIVE: change and compare. ZZ_OUT.
#[dialog_common::test]
async fn zz_beside() -> Result<()> {
    let Ok(out) = std::env::var("ZZ_OUT") else { return Ok(()) };
    let mut out = std::fs::File::create(out)?;
    let live = env("ZZ_LIVE", 0) == 1;
    let only = std::env::var("ZZ_ONLY").ok();
    for base in env("ZZ_FROM", 0)..env("ZZ_TO", 1) {
        let mut dice = Dice(base * 7919 + 17);
        let things = if live { [12, 60][dice.roll(2)] } else { [20, 300, 2_000][base as usize % 3] };
        let layered = base / 3 % 2 == 1;
        let named = layered || dice.roll(2) == 0;
        let mut facts = Vec::new();
        let density: Vec<usize> = (0..6).map(|_| [1, 1, 2, 7, 50][dice.roll(5)]).collect();
        let width = [6, 40, 4_000][dice.roll(3)];
        for of in 0..things {
            for (nth, the) in ["t/a", "t/b", "t/c", "t/d", "t/e", "t/key"].into_iter().enumerate() {
                if dice.roll(density[nth]) == 0 {
                    facts.push((the, of, Value::UnsignedInt(dice.roll(width) as u128)));
                }
            }
            facts.push(("t/to", of, Value::Entity(entity(dice.roll(things)).parse()?)));
            facts.push(("z/pad", of, Value::String(format!("{of:0>120}"))));
        }
        let mut rules = Vec::new();
        for the in [("made/a", "t/a"), ("made/few", "t/e")] {
            rules.push(compiled(&json!({
                "deduce": [{ "attribute": { "the": the.0, "cardinality": "many" }, "of": var("this"), "is": var("x") }],
                "when": [{ "assert": { "the": { "symbol:": the.1 }, "cardinality": "one" }, "where": { "of": var("this"), "is": var("x") } }]
            }))?);
        }
        let mut asked = Vec::new();
        for at in 0..env("ZZ_RULES", 30) as usize {
            let mut said = body(&mut dice, at, named);
            if env("ZZ_PLAIN", 0) == 1 {
                // The reads alone, concluding a number one of them binds.
                let when: Vec<Json> = said["when"].as_array().expect("premises").iter().filter(|it| it["assert"].is_object()).cloned().collect();
                let head = when.iter().find(|it| it["where"]["of"] == var("this") && it["where"]["is"]["?"]["name"].is_string() && !it["assert"]["optional"].is_boolean()).map(|it| it["where"]["is"].clone());
                if let Some(head) = head { said["deduce"][0]["is"] = head; }
                said["when"] = json!(when);
                said.as_object_mut().expect("a rule").remove("unless");
            }
            match compiled(&said) {
                Ok(rule) => { rules.push(rule); asked.push((at, said)); }
                Err(error) => writeln!(out, "{}", json!({ "case": format!("{base}/{at}"), "refused": error.to_string(), "rule": said }))?,
            }
        }

        let seed = Seed::new(1396);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile.space(seed.name("zz")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
        let location = Location::new(Directory::Temp, unique_name("zz"));
        let site = FileSystem::open(&location).await?;
        repository.did().credential().key("self").save(Credential::Signer(repository.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;
        let layers: Vec<Entity> = vec![memory_layer(), "memory:one".parse()?, "memory:two".parse()?];
        if layered {
            upstream.transact(|mut transaction| {
                for layer in &layers[1..] {
                    transaction = transaction.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
                }
                async move { Ok::<_, CommitError>(transaction) }
            }).perform(&operator).await?;
            upstream.refresh(&operator).await?;
        }
        let mut all = Changes::new();
        for (the, of, is) in &facts {
            fact(the, *of, is.clone())?.assert(&mut all);
        }
        for rule in &rules { rule.assert(&mut all); }
        upstream.transaction().integrate(all).commit().publish().perform(&operator).await?;
        if layered {
            upstream.refresh(&operator).await?;
            let stack = upstream.stack().perform(&operator).await?;
            let mut transaction = stack.transaction();
            for of in 0..things {
                for the in ["t/a", "t/b", "t/e"] {
                    if dice.roll(3) == 0 {
                        let the: Relation = the.parse()?;
                        let of: Entity = entity(of).parse()?;
                        transaction = transaction.assert(the.of(of).is(dice.roll(width) as u128).at(layers[1 + dice.roll(2)].clone()));
                    }
                }
            }
            transaction.commit().publish().perform(&operator).await?;
            upstream.refresh(&operator).await?;
        }
        if live {
            let mut told = Vec::new();
            for (at, said) in &asked {
                told.push((at, said, upstream.subscribe(asking(*at, None, None)?)));
            }
            for turn in 0..6 {
                let mut changes = Changes::new();
                for _ in 0..1 + dice.roll(4) {
                    let the = ["t/a", "t/b", "t/c", "t/d", "t/e", "t/key"][dice.roll(6)];
                    let of = dice.roll(things);
                    let old: Vec<_> = facts.iter().position(|it| it.0 == the && it.1 == of).into_iter().collect();
                    if let (Some(at), 0) = (old.first(), dice.roll(2)) {
                        let (the, of, is) = facts.remove(*at);
                        fact(the, of, is)?.retract(&mut changes);
                    } else {
                        let is = Value::UnsignedInt(dice.roll(width) as u128);
                        if let Some(at) = old.first() { facts.remove(*at); }
                        facts.push((the, of, is.clone()));
                        fact(the, of, is)?.assert(&mut changes);
                    }
                }
                if turn > 0 { upstream.transaction().integrate(changes).commit().publish().perform(&operator).await?; }
                for (at, said, subscription) in &mut told {
                    subscription.poll(&operator).await?;
                    let show = |rows: &[dialog_query::ConceptConclusion]| {
                        let mut rows: Vec<_> = rows.iter().map(|row| format!("{} {:?}", row.entity(), row.source().value_of("x"))).collect();
                        rows.sort();
                        rows
                    };
                    let held = show(subscription.results());
                    let mut fresh = Vec::new();
                    let mut rows = Box::pin(upstream.select(asking(**at, None, None)?).perform(&operator));
                    while let Some(row) = rows.next().await { fresh.push(row?); }
                    let fresh = show(&fresh);
                    writeln!(out, "{}", json!({ "case": format!("{base}/{at}/turn{turn}"), "wrong": held != fresh, "held": held.len(), "rows": fresh, "rule": said }))?;
                }
            }
            continue;
        }
        upstream.push().perform(&operator).await?.context("push")?;
        for (at, said) in &asked {
            let this: Entity = entity(dice.roll(things)).parse()?;
            let asks = [
                ("all", None, None, usize::MAX),
                ("this", Some(this), None, usize::MAX),
                ("value", None, Some(dice.roll(width.min(12)) as u128), usize::MAX),
                ("first", None, None, 1),
                ("ten", None, None, 10),
            ];
            for (kind, this, is, limit) in asks {
                for ahead in [true, false] {
                    let case = format!("{base}/{at}/{kind}/{ahead}");
                    if only.as_ref().is_some_and(|only| *only != case) { continue; }
                    let keys = Seed::new(1510);
                    let (session, peer) = keys.session_with_peer().await;
                    if !ahead {
                        Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::ZERO);
                    }
                    peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
                    let replica = peer.space(keys.name("replica")).create().with_credential(keys.signer("replica").await?).perform(&session).await?;
                    let origin = connect("origin", address.clone(), repository.did(), &session).await?;
                    let branch = replica.branch("main").open().perform(&session).await?;
                    let tracked = origin.branch("main").open().perform(&session).await?;
                    branch.set_upstream(tracked).perform(&session).await?;
                    let env = Counting::new(session);
                    branch.pull(Download::MinimalRanges).perform(&env).await?.context("head")?;
                    let env = if ahead { env } else { env.on_demand() };
                    let query = asking(*at, this.clone(), is)?;
                    let read = async {
                        let mut found = Vec::new();
                        let mut rows = Box::pin(branch.select(query).perform(&env));
                        while found.len() < limit && let Some(row) = rows.next().await {
                            let row = row?;
                            found.push(format!("{} {:?}", row.entity(), row.source().value_of("x")));
                        }
                        Ok::<_, anyhow::Error>(found)
                    };
                    let (rows, rounds) = env.rounds(Order::Together, read).await;
                    let (mut rows, error) = match rows { Ok(rows) => (rows, None), Err(error) => (vec![], Some(error.to_string())) };
                    rows.sort();
                    writeln!(out, "{}", json!({ "case": case, "things": things, "layered": layered, "rows": rows, "error": error,
                        "trips": rounds.len(), "blocks": rounds.iter().sum::<usize>(), "rounds": rounds, "rule": said }))?;
                }
            }
        }
    }
    Ok(())
}
