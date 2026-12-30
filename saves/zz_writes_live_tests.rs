//! Random saves and live queries on a cold replica of a stack. Beside
//! `zz_cold_stack_tests.rs` in `rust/dialog-soak/src/`, as
//! `zz_writes_live_tests.rs`, with a `mod` line of its own in `lib.rs`:
//!
//! ```sh
//! ZZ_FIRST=0 ZZ_COUNT=30 ZZ_ITEMS=3000 RUST_MIN_STACK=67108864 \
//!   cargo test -p dialog-soak --lib zz_writes_live -- --nocapture > OUT
//! ```
//!
//! `w`: a save on a replica that has only pulled, and the save after it.
//! `l`: the first poll of a live query, then twice a change of a peer, the
//! pull that brings it, and the poll after. A seed has 0, 1 or 40 rules, by
//! its remainder by 3. The first number is a digest of what was stored, or of
//! the rows; then round trips, requests, bytes. `ZZ_ONE=w3` runs one case.
#![allow(deprecated)]

use std::hash::{DefaultHasher, Hash as _, Hasher as _};
use std::time::Duration;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::{DeductiveRuleDescriptor, InduceDescriptor};
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Premise, Proposition, Relation,
};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType, Stack};
use serde_json::{Value as Json, json};

use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};
use crate::zz_cold_stack_tests::{Dice, body, node, rules, var};

#[derive(Clone, Debug)]
struct Stored {
    the: &'static str,
    of: String,
    is: Value,
    one: bool,
    layer: Option<&'static str>,
}

impl Stored {
    fn fact(&self) -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: Relation::from(self.the.parse::<CorpusRelation>()?),
            of: self.of.parse()?,
            is: self.is.clone(),
            cardinality: Some(if self.one { Cardinality::One } else { Cardinality::Many }),
        })
    }
}

#[derive(Clone, Debug)]
struct Save(&'static str, Vec<(bool, Stored)>);

impl Save {
    fn says(&self) -> String {
        let of = |(assert, it): &(bool, Stored)| {
            let is: String = format!("{:?}", it.is).replace("00000000", "").chars().take(60).collect();
            format!("{}{} {} {is} {}", if *assert { "+" } else { "-" }, it.the, it.of.trim_start_matches("node:0").trim_start_matches('0'), it.layer.unwrap_or(""))
        };
        format!("{}: {}", self.0, self.1.iter().map(of).collect::<Vec<_>>().join("; "))
    }

    async fn perform<Env>(&self, stack: &Stack, env: &Env) -> Result<()>
    where
        Env: dialog_repository::StackEnv + Clone + dialog_common::ConditionalSend,
    {
        let mut to = stack.transaction();
        for (assert, it) in &self.1 {
            let fact = it.fact()?;
            to = match (assert, it.layer) {
                (true, None) => to.assert(fact),
                (true, Some(layer)) => to.assert(fact.at(layer.parse::<Entity>()?)),
                (false, None) => to.retract(fact),
                (false, Some(layer)) => to.retract(fact.at(layer.parse::<Entity>()?)),
            };
        }
        to.commit().publish().perform(env).await?;
        Ok(())
    }
}

fn any_layer(dice: &mut Dice) -> Option<&'static str> {
    match dice.up_to(10) {
        0..5 => None,
        5..8 => Some("memory:far"),
        _ => Some("memory:near"),
    }
}

/// A new value for one relation of `of`.
fn anew(dice: &mut Dice, items: usize, which: usize, of: String, layer: Option<&'static str>) -> Stored {
    let (the, is, one) = match which {
        0 => ("g/text", Value::String(format!("new{:0>190}", dice.up_to(1 << 30))), false),
        1 => ("g/kind", Value::String(format!("kind{}", dice.up_to(5))), false),
        2 => ("g/note", Value::String(format!("note{:0>90}", dice.up_to(1 << 30))), true),
        3 => ("g/link0", Value::Entity(node(dice.up_to(items)).parse().unwrap()), false),
        4 => ("g/link1", Value::Entity(node(dice.up_to(items)).parse().unwrap()), false),
        _ => ("g/pal", Value::Entity(node(dice.up_to(items)).parse().unwrap()), false),
    };
    Stored { the, of, is, one, layer }
}

fn save(dice: &mut Dice, items: usize, stored: &[Stored], focus: Option<&str>) -> Save {
    let apart = dice.odds(15);
    let layer = any_layer(dice);
    let mut at = |dice: &mut Dice| if apart { any_layer(dice) } else { layer };
    let thing = |dice: &mut Dice| match focus {
        Some(of) if dice.odds(60) => of.to_string(),
        _ => node(dice.up_to(items)),
    };
    let known = |dice: &mut Dice| match focus.filter(|_| dice.odds(60)) {
        Some(of) => {
            let of: Vec<_> = stored.iter().filter(|it| it.of == of).collect();
            of[dice.up_to(of.len())].clone()
        }
        None => stored[dice.up_to(stored.len())].clone(),
    };
    match dice.up_to(7) {
        0 | 1 => {
            let (which, of) = (dice.up_to(6), thing(dice));
            let layer = at(dice);
            Save("one fact", vec![(true, anew(dice, items, which, of, layer))])
        }
        2 => {
            let of = thing(dice);
            let fields = [0, 1, 2, 3].map(|which| { let layer = at(dice); (true, anew(dice, items, which, of.clone(), layer)) });
            Save("form", fields.into())
        }
        3 => {
            let of = node(items + dice.up_to(items));
            let fields = [0, 1, 2, 3].map(|which| { let layer = at(dice); (true, anew(dice, items, which, of.clone(), layer)) });
            Save("form of a new thing", fields.into())
        }
        4 => Save("several", (0..10).map(|_| {
            let (which, of) = (dice.up_to(6), thing(dice));
            let layer = at(dice);
            (true, anew(dice, items, which, of, layer))
        }).collect()),
        5 => Save("retract", (0..1 + dice.up_to(3)).map(|_| (false, known(dice))).collect()),
        _ => {
            let mut all: Vec<_> = (0..1 + dice.up_to(4)).map(|_| (true, known(dice))).collect();
            if dice.odds(50) {
                let (which, of) = (dice.up_to(6), thing(dice));
                let layer = at(dice);
                all.push((true, anew(dice, items, which, of, layer)));
            }
            Save("again", all)
        }
    }
}

fn effect(dice: &mut Dice, items: usize, derived: usize) -> Option<InductiveRule> {
    for _ in 0..80 {
        let derived = if dice.odds(40) { derived } else { 0 };
        let (when, names) = body(dice, items, var("this"), derived);
        let when = Json::from(when).to_string();
        let value = names.iter().find(|name| {
            name.as_str() != "this" && name.as_str() != "at" && when.contains(&format!("\"of\":{}", var(name)))
        }).cloned();
        let Some(value) = value else { continue };
        let when = when.replace(&format!("\"name\":\"{value}\""), "\"name\":\"to\"");
        let retracts = dice.odds(25);
        let mut attribute = json!({ "the": if retracts { "g/pal" } else { "g/seen" }, "as": "entity:", "cardinality": "many" });
        if let (true, Some(layer)) = (dice.odds(40), any_layer(dice)) {
            attribute["in"] = json!(layer);
        }
        let head = json!([{ "attribute": attribute.clone(), "of": var("this"), "is": var("to") }]);
        let mut induce = json!({ "assert": head });
        if retracts {
            induce = json!({ "retract": head });
        }
        // An effect has to end what it acts on.
        let mut ends = json!({
            "assert": { "the": { "symbol:": attribute["the"] }, "cardinality": "many" },
            "where": { "of": var("this"), "is": var("to") }
        });
        if let Some(layer) = attribute.get("in") {
            ends["where"]["in"] = json!({ "entity:": layer });
        }
        let mut when: Vec<Json> = serde_json::from_str(&when).unwrap();
        let mut unless = Vec::new();
        if retracts { when.push(ends) } else { unless.push(ends) }
        let read = serde_json::from_value::<InduceDescriptor>(json!({
            "when": when, "unless": unless, "induce": induce
        }));
        if let Some(rule) = read.ok().and_then(|it| it.compile().ok()) {
            return Some(rule);
        }
    }
    None
}

/// The rules held: none, one, or 40 of which most concern something else.
fn held(dice: &mut Dice, items: usize, count: usize) -> Result<(Vec<DeductiveRule>, Vec<InductiveRule>)> {
    // Some conclude a relation that is stored as well.
    let mut deduce = rules(dice, items).iter().map(|it| {
        let text = serde_json::to_string(&it.descriptor())?;
        let text = if dice.odds(30) { text.replace("g/derived4", "g/pal") } else { text };
        Ok(serde_json::from_str::<DeductiveRuleDescriptor>(&text)?.compile()?)
    }).collect::<Result<Vec<_>>>()?;
    let mut effects = Vec::new();
    match count {
        0 => deduce.clear(),
        1 if dice.odds(50) => { deduce.truncate(1) }
        1 => { deduce.clear(); effects.extend(effect(dice, items, 0)); }
        _ => {
            for _ in 0..4 { effects.extend(effect(dice, items, 5)) }
            for at in 0..count.saturating_sub(deduce.len() + effects.len()) {
                deduce.push(serde_json::from_value::<DeductiveRuleDescriptor>(json!({
                    "deduce": { "with": { "to": { "the": format!("other/a{at}"), "as": "entity:", "cardinality": "many" } } },
                    "when": [{ "assert": { "the": { "symbol:": format!("other/b{at}") }, "cardinality": "many" },
                               "where": { "of": var("this"), "is": var("to") } }]
                }))?.compile()?);
            }
        }
    }
    Ok((deduce, effects))
}

async fn seeded(dice: &mut Dice, items: usize, count: usize) -> Result<(Site, Vec<Stored>)> {
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-writes-live"),
        seed: DEFAULT_SEED,
    };
    let site = Site::seed(&scenario).await?;
    site.branch
        .transact(async |mut to| {
            for name in ["memory:far", "memory:near"] {
                to = to.assert(LayerDeclaration::new(name.parse::<Entity>().unwrap(), LayerType::Branch));
            }
            Ok::<_, CommitError>(to)
        })
        .perform(&site.operator)
        .await?;
    let apart = [2, 20, 60][dice.up_to(3)];
    let mut stored = Vec::new();
    for at in 0..items {
        for which in 0..6 {
            if which == 5 && at % 4 != 0 { continue }
            let layer = match dice.odds(apart) {
                true => Some(if dice.odds(30) { "memory:near" } else { "memory:far" }),
                false => None,
            };
            stored.push(anew(dice, items, which, node(at), layer));
        }
    }
    let stack = site.branch.stack().perform(&site.operator).await?;
    Save("seed", stored.iter().map(|it| (true, it.clone())).collect()).perform(&stack, &site.operator).await?;
    let (deduce, effects) = held(dice, items, count)?;
    // `ZZ_KEEP=d0,e2`: of the rules only these.
    let kept = std::env::var("ZZ_KEEP").ok();
    let keeps = |name: String| kept.as_ref().is_none_or(|it| it.split(',').any(|it| it == name));
    let deduce: Vec<_> = deduce.into_iter().enumerate().filter(|(at, _)| keeps(format!("d{at}"))).map(|(_, it)| it).collect();
    let effects: Vec<_> = effects.into_iter().enumerate().filter(|(at, _)| keeps(format!("e{at}"))).map(|(_, it)| it).collect();
    if std::env::var("ZZ_SHOW").is_ok() {
        for rule in &deduce { println!("RULE {}", serde_json::to_string(&rule.descriptor())?) }
        for rule in &effects { println!("EFFECT {}", serde_json::to_string(&rule.descriptor())?) }
    }
    if count > 0 {
        site.branch
            .transact(async |mut to| {
                for rule in &deduce { to = to.assert(rule) }
                for rule in &effects { to = to.assert(rule) }
                Ok::<_, CommitError>(to)
            })
            .perform(&site.operator)
            .await?;
    }
    site.branch.push().perform(&site.operator).await?.context("pushed")?;
    Ok((site, stored))
}

fn digest(mut rows: Vec<String>) -> u64 {
    rows.sort();
    let mut to = DefaultHasher::new();
    rows.hash(&mut to);
    to.finish() % 1_000_000
}

fn premises(all: Vec<Json>) -> Result<Vec<Premise>> {
    all.into_iter().map(|it| Ok(Premise::Assert(serde_json::from_value::<Proposition>(it)?))).collect()
}

/// A digest of everything stored that a save or an effect can have touched.
async fn everything<Env>(stack: &Stack, env: &Env) -> Result<u64>
where
    Env: dialog_repository::StackEnv + Clone + dialog_common::ConditionalSend,
{
    let mut all = Vec::new();
    for the in ["g/text", "g/kind", "g/note", "g/link0", "g/link1", "g/pal", "g/seen"] {
        let read = premises(vec![json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": var("x"), "is": var("v"), "in": var("at") }
        })])?;
        let query = PremiseQuery::new(read, ["x", "v", "at"])?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        all.extend(rows.iter().map(|row| format!("{the} {row:?}")));
    }
    Ok(digest(all))
}

struct Cost(u64, u64, u64);

async fn cost<T>(work: impl Future<Output = Result<T>>) -> Result<(T, Cost)> {
    let mut phases = Vec::new();
    let done = measured("phase", &mut phases, work).await?;
    let phase = phases.pop().context("measured")?;
    Ok((done, Cost(phase.round_trips.unwrap_or(0), phase.traffic.requests, phase.traffic.bytes)))
}

fn say(case: &str, what: &str, ahead: bool, count: usize, answer: u64, cost: &Cost, says: &str) {
    println!("ZZ {case} {what} ahead {ahead} rules {count} | ({answer}, {}, {}, {}) | {says}", cost.0, cost.1, cost.2);
}

async fn one(seed: u64, items: usize, unshaped: bool) -> Result<()> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let mut dice = Dice(seed.wrapping_mul(0x1234_5678_9abc_def1));
    let count = [0, 1, 40][(seed % 3) as usize];
    let (mut site, stored) = seeded(&mut dice, items, count).await?;
    site.unshaped = unshaped;
    let only = std::env::var("ZZ_ONE").ok();
    let wanted = |name: &str| only.as_deref().is_none_or(|it| it == name);

    for at in 0..8 {
        let saves = [save(&mut dice, items, &stored, None), save(&mut dice, items, &stored, None)];
        if !wanted(&format!("w{at}")) { continue }
        simulation::lockstep(true);
        let (client, operator) = site.mount(&format!("w{at}")).await?;
        client.pull(Download::MinimalRanges).perform(&operator).await?;
        let stack = client.stack().perform(&operator).await?;
        let mut costs = Vec::new();
        for save in &saves {
            costs.push(cost(save.perform(&stack, &operator)).await);
        }
        let after = everything(&stack, &operator).await?;
        simulation::lockstep(false);
        for (nth, done) in costs.iter().enumerate() {
            let case = format!("seed {seed} w{at}.{nth}");
            match done {
                Ok((_, cost)) => say(&case, "save", !unshaped, count, after, cost, &saves[nth].says()),
                Err(error) => println!("ERROR {case} {error:#}"),
            }
        }
    }

    let writer = site.branch.stack().perform(&site.operator).await?;
    for at in 0..6 {
        let focus = dice.odds(50).then(|| node(dice.up_to(items)));
        let mut found = None;
        while found.is_none() {
            let first = focus.as_ref().map_or(var("x"), |it| json!({ "entity:": it }));
            let kind = at % 3;
            let (when, names) = match kind {
                1 => {
                    let mut premise = json!({
                        "assert": { "with": {
                            "text": { "the": "g/text", "as": "text:", "cardinality": "many" },
                            "note": { "the": "g/note", "as": "text:" },
                            "kind": { "the": "g/kind", "as": "text:", "cardinality": "many" }
                        } },
                        "where": { "this": first, "text": var("t"), "note": var("n"), "kind": var("k") }
                    });
                    if dice.odds(30) { premise["where"]["kind"] = json!("kind1") }
                    (vec![premise], vec!["t".into(), "n".into()])
                }
                _ => body(&mut dice, items, first, if kind == 0 { 0 } else { 5 }),
            };
            let text = Json::from(when.clone()).to_string();
            if names.is_empty() || (kind == 2 && !text.contains("g/derived")) { continue }
            let what = ["stored", "concept", "derived"][kind];
            if let Ok(query) = premises(when).and_then(|it| Ok(PremiseQuery::new(it, names)?)) {
                found = Some((what, query, text));
            }
        }
        let (what, query, text) = found.context("a query")?;
        let changes = [0, 1].map(|_| save(&mut dice, items, &stored, focus.as_deref()));
        let run = wanted(&format!("l{at}"));
        simulation::lockstep(true);
        let case = format!("seed {seed} l{at}");
        let (client, operator) = site.mount(&format!("l{at}")).await?;
        let mut live = None;
        if run {
            client.pull(Download::MinimalRanges).perform(&operator).await?;
            let stack = client.stack().perform(&operator).await?;
            let mut reader = stack.subscribe(query);
            let polled = cost(async { Ok(stack.settle(&operator).await?) }).await;
            match polled {
                Ok((_, cost)) => {
                    reader.poll();
                    let rows = reader.results().iter().map(|it| format!("{it:?}")).collect();
                    say(&format!("{case}.0"), &format!("{what}-first"), !unshaped, count, digest(rows), &cost, &text);
                    live = Some((stack, reader));
                }
                Err(error) => println!("ERROR {case} {error:#}"),
            }
            // What a settle looks into once it has returned.
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        for (nth, change) in changes.iter().enumerate() {
            simulation::lockstep(false);
            change.perform(&writer, &site.operator).await?;
            site.branch.push().perform(&site.operator).await?;
            simulation::lockstep(true);
            let Some((stack, reader)) = &mut live else { continue };
            let says = format!("{} AFTER {text}", change.says());
            let ((), pull) = cost(async { client.pull(Download::MinimalRanges).perform(&operator).await?; Ok(()) }).await?;
            say(&format!("{case}.{}", nth * 2 + 1), &format!("{what}-pull"), !unshaped, count, 0, &pull, &says);
            stack.schedule_poll();
            match cost(async { Ok(stack.settle(&operator).await?) }).await {
                Ok((_, cost)) => {
                    reader.poll();
                    let rows = reader.results().iter().map(|it| format!("{it:?}")).collect();
                    say(&format!("{case}.{}", nth * 2 + 2), &format!("{what}-poll"), !unshaped, count, digest(rows), &cost, &says);
                }
                Err(error) => println!("ERROR {case} {error:#}"),
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        simulation::lockstep(false);
    }
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok(())
}

#[test]
fn zz_writes_live() -> Result<()> {
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    let first = get("ZZ_FIRST", 0);
    for seed in first..first + get("ZZ_COUNT", 1) {
        for unshaped in [false, true] {
            if unshaped != (get("ZZ_ZERO", 0) == 1) { continue }
            let done = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()?
                .block_on(one(seed, get("ZZ_ITEMS", 3000) as usize, unshaped));
            if let Err(error) = done {
                println!("ZZ FAILED seed {seed} {error:#}");
            }
        }
    }
    Ok(())
}
