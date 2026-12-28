use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::rule::{DeduceDescriptor, DeductiveRule};
use dialog_query::{ConceptConclusion, ConceptDescriptor, ConceptQuery, Parameters, Term};
use serde_json::{Value as Json, json};
use std::collections::BTreeMap;
use std::io::Write as _;
use crate::helpers::test_repo;
use crate::{Download, LayerDeclaration, LayerType, session_layer};

struct Dice(u64);
impl Dice {
    fn roll(&mut self, of: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E3779B97F4A7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D049BB133111EB);
        ((z ^ (z >> 31)) % of as u64) as usize
    }
    fn shuffle<T>(&mut self, of: &mut [T]) { for at in (1..of.len()).rev() { of.swap(at, self.roll(at + 1)); } }
    fn odds(&mut self, one_in: usize) -> bool { self.roll(one_in) == 0 }
}
fn env(name: &str, or: u64) -> u64 { std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or) }
fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
fn ent(name: &str) -> Json { json!({ "entity:": name }) }
fn num(n: usize) -> Json { json!({ "natural:": n }) }

const FEW: [&str; 3] = ["w/lo", "w/hi", "w/tag"];

fn read(the: &str, card: &str, of: Json, is: Json, optional: bool, named: &Option<String>) -> Json {
    let mut read = json!({ "assert": { "the": { "symbol:": the }, "cardinality": card }, "where": { "of": of, "is": is } });
    if optional { read["assert"]["optional"] = json!(true); }
    if let Some(layer) = named { read["where"]["in"] = json!(layer); }
    read
}

/// The rules of `case`, the last asked. Relations `z{case}n/v`.
fn rules(dice: &mut Dice, case: usize) -> Vec<Json> {
    let named = dice.odds(5).then(|| "memory:".to_string());
    let window = if dice.odds(8) { var("w") } else { ent("w:0") };
    let mut out = Vec::new();
    let mut lo = ("w/lo".to_string(), window.clone());
    if dice.odds(4) {
        // The bound is derived itself.
        let the = format!("z{case}lo/v");
        out.push(json!({ "deduce": [{ "attribute": { "the": the, "cardinality": "one" }, "of": var("this"), "is": var("y") }],
            "when": [read("w/lo", "one", var("this"), var("x"), false, &named),
                     { "assert": "math/sum", "where": { "of": var("x"), "with": num(dice.roll(3)), "is": var("y") } }] }));
        lo.0 = the;
    }
    let bodies = 1 + usize::from(dice.odds(3));
    let made = format!("z{case}a/v");
    let card = ["many", "one"][dice.roll(2)];
    let sizes = dice.roll(4);
    for body in 0..bodies {
        let mut when = Vec::new();
        let mut unless = Vec::new();
        if dice.odds(2) && sizes != 3 && lo.0 == "w/lo" {
            when.push(json!({ "assert": { "with": { "lo": { "the": "w/lo", "as": "natural:" }, "hi": { "the": "w/hi", "as": "natural:" } } },
                "where": { "this": window.clone(), "lo": var("lo"), "hi": var("hi") } }));
        } else {
            when.push(read(&lo.0, "one", lo.1.clone(), var("lo"), false, &named));
            when.push(read("w/hi", ["one", "many"][usize::from(dice.odds(6))], window.clone(), var("hi"), dice.odds(8), &named));
        }
        if when.iter().any(|it| it["assert"]["optional"] == json!(true)) {
            when.push(json!({ "assert": "coalesce", "where": { "source": var("hi"), "fallback": num(20), "is": var("top") } }));
        } else {
            when.push(json!({ "assert": "==", "where": { "this": var("top"), "is": var("hi") } }));
        }
        when.push(read("m/at", "one", var("it"), var("at"), false, &named));
        when.push(json!({ "assert": ">=", "where": { "of": var("at"), "with": var("lo") } }));
        when.push(json!({ "assert": "<", "where": { "of": var("at"), "with": var("top") } }));
        let mut value = "at";
        if dice.odds(2) { when.push(read("m/n", ["one", "many"][dice.roll(2)], var("it"), var("n"), false, &named)); value = "n"; }
        if dice.odds(4) { unless.push(read("m/skip", "one", var("it"), json!({ "?": {} }), false, &named)); }
        if dice.odds(5) { unless.push(read("w/tag", "many", window.clone(), var("at"), false, &named)); }
        if dice.odds(5) { when.push(read("w/tag", "many", window.clone(), var("tag"), false, &named)); if dice.odds(2) { value = "tag"; } }
        if dice.odds(5) { when.push(read("m/to", "one", var("it"), var("next"), false, &named));
            when.push(read("m/n", "one", var("next"), var("far"), false, &named)); if dice.odds(2) { value = "far"; } }
        if body > 0 && dice.odds(2) {
            // One that no window touches.
            when = vec![read("m/n", "one", var("it"), var("n"), false, &named), read("m/skip", "one", var("it"), var("k"), false, &named)];
            unless.clear(); value = "n";
        }
        // The head: each message, one page, or the window itself.
        let head = match sizes {
            0 => { when.push(json!({ "assert": "==", "where": { "this": var("this"), "is": ent("page:1") } })); "this" }
            1 if when.iter().any(|it| it["where"]["of"] == var("next")) => "next",
            _ => "it",
        };
        dice.shuffle(&mut when);
        let mut rule = json!({ "deduce": [{ "attribute": { "the": made.clone(), "cardinality": card }, "of": var(head), "is": var(value) }], "when": when });
        if !unless.is_empty() { rule["unless"] = json!(unless); }
        out.push(rule);
    }
    if dice.odds(3) {
        // A rule on top, which picks one or all of them.
        let mut when = vec![read(&made, ["one", "many"][dice.roll(2)], var("a"), var("v"), dice.odds(8), &None)];
        when.push(read("m/n", "one", var("a"), var("n"), false, &None));
        let mut rule = json!({});
        match dice.roll(3) {
            0 => when.push(read("m/to", "one", var("b"), var("a"), false, &None)),
            1 => { rule["unless"] = json!([read("m/skip", "one", var("a"), json!({ "?": {} }), false, &None)]);
                   when.push(json!({ "assert": "==", "where": { "this": var("b"), "is": var("a") } })); }
            _ => when.push(json!({ "assert": "==", "where": { "this": var("b"), "is": var("a") } })),
        }
        dice.shuffle(&mut when);
        rule["deduce"] = json!([{ "attribute": { "the": format!("z{case}b/v"), "cardinality": "many" }, "of": var("b"), "is": var("n") }]);
        rule["when"] = json!(when);
        out.push(rule);
    }
    out
}

fn compiled(rule: &Json) -> Result<DeductiveRule> {
    let rule: DeduceDescriptor = serde_json::from_value(rule.clone())?;
    Ok(rule.compile()?)
}

fn asking(rule: &Json, this: Option<Entity>) -> Result<ConceptQuery> {
    let field = &rule["deduce"][0]["attribute"];
    let mut terms = Parameters::new();
    terms.insert("this".into(), this.map_or_else(|| Term::var("this"), |this| Term::Constant(Value::Entity(this))));
    terms.insert("x".into(), Term::var("x"));
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "x": field } }))?;
    Ok(ConceptQuery { predicate, terms })
}

fn show(rows: &[ConceptConclusion]) -> Vec<String> {
    let mut rows: Vec<_> = rows.iter().map(|row| format!("{} {:?}", row.entity(), row.source().value_of("x"))).collect();
    rows.sort();
    rows
}

fn statement(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    let many = the == "w/tag";
    Ok(AttributeStatement { the: the.parse()?, of: of.parse()?, is, cardinality: Some(if many { Cardinality::Many } else { Cardinality::One }) })
}

type Held = BTreeMap<(String, String, usize), Value>;

/// Random changes to one side.
fn change(dice: &mut Dice, things: usize, layers: &[Option<Entity>], held: &mut Held, kind: usize) -> Result<Changes> {
    let mut changes = Changes::new();
    let mut put = |dice: &mut Dice, the: &str, of: &str, is: Option<Value>| -> Result<()> {
        let at = dice.roll(layers.len());
        let key = (the.to_string(), of.to_string(), at);
        match is {
            Some(is) => {
                held.insert(key, is.clone());
                let fact = statement(the, of, is)?;
                match &layers[at] { Some(layer) => fact.at(layer.clone()).assert(&mut changes), None => fact.assert(&mut changes) }
            }
            None => if let Some(is) = held.remove(&key) {
                let fact = statement(the, of, is)?;
                match &layers[at] { Some(layer) => fact.at(layer.clone()).retract(&mut changes), None => fact.retract(&mut changes) }
            }
        }
        Ok(())
    };
    let natural = |n: usize| Some(Value::UnsignedInt(n as u128));
    if kind != 1 {
        let lo = dice.roll(things);
        match dice.roll(8) {
            0 => { let the = FEW[dice.roll(3)]; put(dice, the, "w:0", None)? },
            1 => { let is = natural(dice.roll(6)); put(dice, "w/tag", "w:0", is)? },
            2 => put(dice, "w/lo", "w:0", natural(lo))?,
            3 => { put(dice, "w/lo", "w:1", natural(lo))?; put(dice, "w/hi", "w:1", natural(lo + 4))?; }
            _ => { put(dice, "w/lo", "w:0", natural(lo))?; let hi = natural(lo + 2 + dice.roll(8)); put(dice, "w/hi", "w:0", hi)?; }
        }
    }
    if kind != 0 {
        for _ in 0..1 + dice.roll(4) {
            let of = format!("m:{}", dice.roll(things));
            let the = ["m/at", "m/n", "m/n", "m/skip", "m/to"][dice.roll(5)];
            let is = if dice.odds(3) { None }
                else if the == "m/to" { Some(Value::Entity(format!("m:{}", dice.roll(things)).parse()?)) }
                else { natural(dice.roll(if the == "m/at" { things } else { 6 })) };
            put(dice, the, &of, is)?;
        }
    }
    Ok(changes)
}

#[dialog_common::test]
async fn zz_window() -> Result<()> {
    let Ok(out) = std::env::var("ZZ_OUT") else { return Ok(()) };
    let mut out = std::fs::File::create(out)?;
    for base in env("ZZ_FROM", 0)..env("ZZ_TO", 1) {
        let mut dice = Dice(base * 7919 + 29);
        let things = [12, 40, 150][dice.roll(3)];
        let layers: Vec<Option<Entity>> = if dice.odds(2) { vec![None] } else { vec![None, Some("memory:notes".parse()?), Some(session_layer())] };
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let other = repo.branch("other").open().perform(&operator).await?;
        let mut all = Changes::new();
        let mut held = Held::new();
        for (the, is) in [("w/lo", 2), ("w/hi", 8), ("w/tag", 1), ("w/tag", 3)] {
            statement(the, "w:0", Value::UnsignedInt(is))?.assert(&mut all);
            held.insert((the.into(), "w:0".into(), 0), Value::UnsignedInt(is));
        }
        for of in 0..things {
            let this = format!("m:{of}");
            for (the, is, odds) in [("m/at", Value::UnsignedInt(of as u128), 0), ("m/n", Value::UnsignedInt(dice.roll(6) as u128), 5),
                ("m/skip", Value::UnsignedInt(1), 1), ("m/to", Value::Entity(format!("m:{}", dice.roll(things)).parse()?), 3)] {
                if match odds { 0 => true, 1 => dice.odds(4), n => !dice.odds(n) } {
                    statement(the, &this, is.clone())?.assert(&mut all);
                    held.insert((the.into(), this.clone(), 0), is);
                }
            }
        }
        let mut asked = Vec::new();
        for case in 0..env("ZZ_RULES", 12) as usize {
            let said = rules(&mut dice, case);
            match said.iter().map(compiled).collect::<Result<Vec<_>>>() {
                Ok(rules) => { for rule in &rules { rule.assert(&mut all); } asked.push((case, said)); }
                Err(error) => writeln!(out, "{}", json!({ "case": format!("{base}/{case}"), "refused": error.to_string(), "rule": said }))?,
            }
        }
        for layer in layers.iter().flatten().filter(|layer| **layer != session_layer()) {
            LayerDeclaration::new(layer.clone(), LayerType::Branch).assert(&mut all);
        }
        branch.transaction().integrate(all).commit().publish().perform(&operator).await?;
        other.set_upstream(&branch).perform(&operator).await?;
        other.pull(Download::MinimalRanges).perform(&operator).await?;
        branch.set_upstream(&other).perform(&operator).await?;
        branch.refresh(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let mut told = Vec::new();
        for (case, said) in &asked {
            let this = if dice.odds(4) { Some(["page:1", "m:3", "m:5"][dice.roll(3)].parse()?) } else { None };
            let query = asking(said.last().expect("a rule"), this)?;
            told.push((case, said, query.clone(), stack.subscription(query).counting()));
        }
        let mut theirs = held.clone();
        for turn in 0..env("ZZ_TURNS", 24) {
            let kind = [0, 0, 0, 1, 2, 2][dice.roll(6)];
            let mut what = format!("{kind}");
            if turn > 0 {
                if dice.odds(4) {
                    what += " pulled";
                    let changes = change(&mut dice, things, &[None], &mut theirs, kind)?;
                    other.transaction().integrate(changes).commit().publish().perform(&operator).await?;
                    if dice.odds(2) {
                        let changes = change(&mut dice, things, &layers, &mut held, 1)?;
                        stack.assert(changes).perform(&operator).await?;
                    }
                    branch.pull(Download::MinimalRanges).perform(&operator).await?;
                } else {
                    let changes = change(&mut dice, things, &layers, &mut held, kind)?;
                    stack.assert(changes).perform(&operator).await?;
                }
                branch.refresh(&operator).await?;
            }
            for (case, said, query, kept) in &mut told {
                if turn > 0 && dice.odds(6) { continue; }
                let before = kept.rows_read().unwrap_or(0);
                let polled = kept.poll(&operator).await.map(|_| ()).map_err(|error| error.to_string());
                let read = kept.rows_read().unwrap_or(0) - before;
                let mut fresh = stack.subscription(query.clone()).counting();
                let asked = fresh.poll(&operator).await.map(|_| ()).map_err(|error| error.to_string());
                let (a, b) = (show(kept.results()), show(fresh.results()));
                let wrong = a != b || polled != asked;
                let mut line = json!({ "case": format!("{base}/{case}/{turn}"), "what": what, "layers": layers.len(), "wrong": wrong, "rows": b.len(),
                    "read": read, "fresh": fresh.rows_read(), "maintained": kept.maintenances(), "recomputed": kept.recomputes(), "error": asked.err() });
                if wrong { line["held"] = json!(a); line["now"] = json!(b); line["rule"] = json!(said); line["polled"] = json!(polled.err()); }
                writeln!(out, "{line}")?;
            }
        }
    }
    Ok(())
}

/// Trips of each poll on a replica that fetches what it reads.
#[dialog_common::test]
async fn zz_trips() -> Result<()> {
    use crate::helpers::{Counting, Order, connect};
    use crate::{RepositoryExt as _, SiteAddress};
    use anyhow::Context as _;
    use dialog_capability::Provider;
    use dialog_corpus::{FetchBudget, Speculation};
    use dialog_effects::credential::prelude::*;
    use dialog_effects::storage::{Directory, Location};
    use dialog_peer::helpers::{Seed, unique_name};
    use dialog_remote_fs::FsAddress;
    use dialog_storage::provider::FileSystem;
    use dialog_storage::resource::Resource as _;
    let Ok(out) = std::env::var("ZZ_TRIPS") else { return Ok(()) };
    let mut out = std::fs::File::create(out)?;
    for base in env("ZZ_FROM", 0)..env("ZZ_TO", 1) {
        for ahead in [true, false] {
        let mut dice = Dice(base * 104_729 + 7);
        let things = [600, 2_500][base as usize % 2];
        let seed = Seed::new(2224);
        let _entropy = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile.space(seed.name("zz")).create().with_credential(seed.signer("space").await?).perform(&operator).await?;
        let location = Location::new(Directory::Temp, unique_name("zz"));
        let site = FileSystem::open(&location).await?;
        repository.did().credential().key("self").save(dialog_credentials::Credential::Signer(repository.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        upstream.set_upstream(served).perform(&operator).await?;
        let mut all = Changes::new();
        for (the, is) in [("w/lo", 2), ("w/hi", 8), ("w/tag", 1), ("w/tag", 3)] {
            statement(the, "w:0", Value::UnsignedInt(is))?.assert(&mut all);
        }
        for of in 0..things {
            let this = format!("m:{of}");
            statement("m/at", &this, Value::UnsignedInt(of as u128))?.assert(&mut all);
            statement("m/n", &this, Value::UnsignedInt(dice.roll(6) as u128))?.assert(&mut all);
            statement("m/to", &this, Value::Entity(format!("m:{}", dice.roll(things)).parse()?))?.assert(&mut all);
            statement("m/pad", &this, Value::String(format!("{of:.<200}")))?.assert(&mut all);
            if dice.odds(4) { statement("m/skip", &this, Value::UnsignedInt(1))?.assert(&mut all); }
        }
        let mut asked = Vec::new();
        for case in 0..env("ZZ_RULES", 4) as usize {
            let said = rules(&mut dice, case);
            if let Ok(rules) = said.iter().map(compiled).collect::<Result<Vec<_>>>() {
                for rule in &rules { rule.assert(&mut all); }
                asked.push((case, said));
            }
        }
        upstream.transaction().integrate(all).commit().publish().perform(&operator).await?;
        upstream.push().perform(&operator).await?.context("push")?;
        let mut told = Vec::new();
        for (case, said) in asked {
            let keys = Seed::new(1510 + case as u64);
            let (session, peer) = keys.session_with_peer().await;
            if !ahead { Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::ZERO); }
            peer.access().save(repository.access().claim(&repository).delegate(peer.did()).perform(&operator).await?).perform(&session).await?;
            let replica = peer.space(keys.name("replica")).create().with_credential(keys.signer("replica").await?).perform(&session).await?;
            let origin = connect("origin", address.clone(), repository.did(), &session).await?;
            let branch = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            branch.set_upstream(tracked).perform(&session).await?;
            let env = Counting::new(session);
            branch.pull(Download::MinimalRanges).perform(&env).await?.context("head")?;
            let env = if ahead { env } else { env.on_demand() };
            let query = asking(said.last().expect("a rule"), None)?;
            let kept = branch.subscribe(query);
            told.push((case, said, branch, env, kept));
        }
        let places: Vec<usize> = (0..2 + dice.roll(3)).map(|_| dice.roll(things - 20)).collect();
        let walk = ["swing", "on", "jump", "still"][dice.roll(4)];
        let mut lo = places[0];
        for turn in 0..env("ZZ_TURNS", 16) as usize {
            if turn > 0 {
                let mut changes = Changes::new();
                lo = match walk { "swing" => places[turn % places.len()], "on" => (lo + 3) % (things - 20), "jump" => dice.roll(things - 20), _ => lo };
                if walk != "still" {
                    statement("w/lo", "w:0", Value::UnsignedInt(lo as u128))?.assert(&mut changes);
                    statement("w/hi", "w:0", Value::UnsignedInt(lo as u128 + 6))?.assert(&mut changes);
                }
                let edits = match base / 2 % 3 { 0 => 0, 1 => 5, _ => things / 4 };
                for nth in 0..edits.max(usize::from(walk == "still")) {
                    let of = if nth == 0 { lo + dice.roll(6) } else { dice.roll(things) };
                    statement("m/n", &format!("m:{of}"), Value::UnsignedInt(dice.roll(6) as u128))?.assert(&mut changes);
                }
                upstream.transaction().integrate(changes).commit().publish().perform(&operator).await?;
                upstream.push().perform(&operator).await?;
            }
            for (case, said, branch, env, kept) in &mut told {
                let (pulled, pull) = env.rounds(Order::Together, async { branch.pull(Download::MinimalRanges).perform(&*env).await?; branch.refresh(&*env).await?; anyhow::Ok(()) }).await;
                pulled?;
                let (polled, rounds) = env.rounds(Order::Together, kept.poll(&*env)).await;
                polled?;
                writeln!(out, "{}", json!({ "case": format!("{base}/{ahead}/{case}"), "turn": turn, "walk": walk, "edits": base / 2 % 3, "things": things,
                    "rows": show(kept.results()), "trips": rounds.len(), "blocks": rounds.iter().sum::<usize>(), "pull": pull.len(), "rule": if turn == 0 { json!(said) } else { Json::Null } }))?;
            }
        }
        }
    }
    Ok(())
}
