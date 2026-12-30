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

// Two devices. `t`: both pull, each saves up to three times, one pushes, the
// other pulls (a merge), pushes, and the first pulls. `Same` holds values that
// are spelled the same and differ in type. `g/pick` holds one value and two rules
// conclude it from facts of one save.

const ANY: &str = "g/any";
const PICK: &str = "g/pick";

/// Values of the same bytes and other types.
fn spelled(word: usize, kind: usize) -> Value {
    let text = node(word);
    match kind {
        0 => Value::String(text),
        1 => Value::Entity(text.parse().unwrap()),
        _ => Value::Bytes(text.into_bytes()),
    }
}

/// Up to six writes, half of them to a few things both devices write to.
fn mixed(dice: &mut Dice, items: usize, stored: &[Stored], hot: &[usize]) -> Save {
    let mut all = Vec::new();
    let many = if dice.odds(10) { 60 } else { 1 + dice.up_to(5) };
    for _ in 0..many {
        let thing = if dice.odds(60) { hot[dice.up_to(hot.len())] } else { dice.up_to(items) };
        let layer = if dice.odds(70) { None } else { any_layer(dice) };
        match dice.up_to(10) {
            0..5 => all.push((dice.odds(35), Stored { the: ANY, of: node(thing), is: spelled(thing % 7, dice.up_to(3)), one: false, layer })),
            5 => all.push((true, Stored { the: PICK, of: node(thing), is: spelled(dice.up_to(9), 1), one: true, layer: None })),
            6 => all.push((false, stored[dice.up_to(stored.len())].clone())),
            _ => { let which = dice.up_to(6); all.push((true, anew(dice, items, which, node(thing), layer))) }
        }
    }
    Save("mixed", all)
}

async fn of_relation<Env>(stack: &Stack, env: &Env, the: &str, cardinality: &str) -> Result<Vec<String>>
where
    Env: dialog_repository::StackEnv + Clone + dialog_common::ConditionalSend,
{
    let mut read = json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": var("x"), "is": var("v") }
    });
    if cardinality == "many" { read["where"]["in"] = var("at") }
    let names: &[&str] = if cardinality == "many" { &["x", "v", "at"] } else { &["x", "v"] };
    let query = PremiseQuery::new(premises(vec![read])?, names.iter().copied())?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}")).collect();
    rows.sort();
    Ok(rows)
}

fn note(of: &str, rows: &[String]) {
    if std::env::var("ZZ_ROWS").is_ok() {
        for row in rows { println!("ROW {of} {row}") }
    }
}

async fn two(seed: u64, items: usize, unshaped: bool) -> Result<()> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let mut dice = Dice(seed.wrapping_mul(0x1234_5678_9abc_def1));
    let count = [0, 1, 40][(seed % 3) as usize];
    let (mut site, stored) = seeded(&mut dice, items, count).await?;
    site.unshaped = unshaped;
    let picks = |from: &str| -> Result<DeductiveRule> {
        Ok(serde_json::from_value::<DeductiveRuleDescriptor>(json!({
            "deduce": { "with": { "to": { "the": PICK, "as": "entity:" } } },
            "when": [{ "assert": { "the": { "symbol:": from }, "cardinality": "many" },
                       "where": { "of": var("this"), "is": var("to"), "in": { "entity:": "memory:" } } }]
        }))?.compile()?)
    };
    let hot: Vec<usize> = (0..6).map(|_| dice.up_to(items)).collect();
    let writer = site.branch.stack().perform(&site.operator).await?;
    let mut first = Vec::new();
    for &thing in &hot {
        for kind in 0..3 {
            let layer = if dice.odds(70) { None } else { any_layer(&mut dice) };
            first.push((true, Stored { the: ANY, of: node(thing), is: spelled(thing % 7, kind), one: false, layer }));
        }
    }
    for at in 0..items / 10 {
        first.push((true, Stored { the: ANY, of: node(at * 10), is: spelled(at % 7, at % 3), one: false, layer: None }));
        if at % 3 == 0 { first.push((true, Stored { the: PICK, of: node(at * 10), is: spelled(at % 9, 1), one: true, layer: None })) }
    }
    Save("same", first).perform(&writer, &site.operator).await?;
    let order = if dice.odds(50) { ["g/link0", "g/link1"] } else { ["g/link1", "g/link0"] };
    let ruled = count > 0;
    if ruled {
        for from in order {
            let rule = picks(from)?;
            site.branch.transact(async |to| Ok::<_, CommitError>(to.assert(&rule))).perform(&site.operator).await?;
        }
    }
    site.branch.push().perform(&site.operator).await?.context("pushed")?;
    let only = std::env::var("ZZ_ONE").ok();

    for at in 0..4 {
        let plan: Vec<[Vec<Save>; 2]> = (0..2).map(|_| {
            let mut some = || (0..1 + dice.up_to(3)).map(|_| mixed(&mut dice, items, &stored, &hot)).collect::<Vec<_>>();
            [some(), some()]
        }).collect();
        let warm = dice.odds(40);
        if only.as_deref().is_some_and(|it| it != format!("t{at}")) { continue }
        let case = format!("seed {seed} t{at}");
        simulation::lockstep(true);
        let name = format!("t{at}");
        let (one, one_env) = site.mount(&format!("{name}a")).await?;
        let (other, other_env) = site.mount(&format!("{name}b")).await?;
        for (branch, env) in [(&one, &one_env), (&other, &other_env)] {
            branch.pull(Download::MinimalRanges).perform(env).await?;
        }
        let here = one.stack().perform(&one_env).await?;
        let there = other.stack().perform(&other_env).await?;
        let query = |the: &str, cardinality: &str| -> Result<PremiseQuery> {
            Ok(PremiseQuery::new(premises(vec![json!({
                "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
                "where": { "of": { "entity:": node(hot[0]) }, "is": var("v") }
            })])?, ["v"])?)
        };
        let (rows, read) = cost(of_relation(&there, &other_env, PICK, "one")).await?;
        note(&format!("{case} pick-cold"), &rows);
        if std::env::var("ZZ_ROWS").is_ok() {
            println!("ORDER {case} {order:?}");
            for the in order { note(&format!("{case} {the}-cold"), &of_relation(&there, &other_env, the, "many").await?) }
        }
        say(&format!("{case}.0"), "pick-cold", !unshaped, count, digest(rows), &read, "");
        if warm {
            everything(&here, &one_env).await?;
            everything(&there, &other_env).await?;
        }
        let mut live = there.subscribe(query(ANY, "many")?);
        let ((), polled) = cost(async { Ok(there.settle(&other_env).await.map(|_| ())?) }).await?;
        live.poll();
        say(&format!("{case}.1"), "any-first", !unshaped, count, digest(live.results().iter().map(|it| format!("{it:?}")).collect()), &polled, "");
        let mut nth = 2;
        for [ours, theirs] in &plan {
            let says = format!("warm {warm} A {} B {}", ours.iter().map(Save::says).collect::<Vec<_>>().join(" / "), theirs.iter().map(Save::says).collect::<Vec<_>>().join(" / "));
            for (saves, stack, env, side) in [(ours, &here, &one_env, "a"), (theirs, &there, &other_env, "b")] {
                for save in saves {
                    match cost(save.perform(stack, env)).await {
                        Ok(((), cost)) => say(&format!("{case}.{nth}"), &format!("save-{side}"), !unshaped, count, 0, &cost, &save.says()),
                        Err(error) => println!("ERROR {case}.{nth} save-{side} {:.200}", format!("{error:#}")),
                    }
                    nth += 1;
                }
            }
            let mut sync = Vec::new();
            sync.push(("push-a", cost(async { one.push().perform(&one_env).await?; Ok(()) }).await));
            sync.push(("merge-b", cost(async { other.pull(Download::MinimalRanges).perform(&other_env).await?; Ok(()) }).await));
            there.schedule_poll();
            sync.push(("poll-b", cost(async { Ok(there.settle(&other_env).await.map(|_| ())?) }).await));
            live.poll();
            let live = digest(live.results().iter().map(|it| format!("{it:?}")).collect());
            sync.push(("push-b", cost(async { other.push().perform(&other_env).await?; Ok(()) }).await));
            sync.push(("pull-a", cost(async { one.pull(Download::MinimalRanges).perform(&one_env).await?; Ok(()) }).await));
            for (what, done) in sync {
                match done {
                    Ok(((), cost)) => say(&format!("{case}.{nth}"), what, !unshaped, count, if what == "poll-b" { live } else { 0 }, &cost, &says),
                    Err(error) => println!("ERROR {case}.{nth} {what} {:.200}", format!("{error:#}")),
                }
                nth += 1;
            }
            let mut found = Vec::new();
            for (stack, env, side) in [(&here, &one_env, "a"), (&there, &other_env, "b")] {
                let all = everything(stack, env).await?;
                let any = of_relation(stack, env, ANY, "many").await?;
                let pick = of_relation(stack, env, PICK, "one").await?;
                note(&format!("{case}.{nth} any-{side}"), &any);
                note(&format!("{case}.{nth} pick-{side}"), &pick);
                let none = Cost(0, 0, 0);
                let found_here = [("all", all), ("any", digest(any)), ("pick", digest(pick))];
                for (what, answer) in found_here {
                    say(&format!("{case}.{nth}"), &format!("{what}-{side}"), !unshaped, count, answer, &none, &says);
                }
                found.push(found_here);
            }
            let heads = [&one, &other].map(|it| it.revision().map(|it| it.tree));
            if found[0] != found[1] || heads[0] != heads[1] {
                println!("APART {case}.{nth} rules {count} answers {} trees {} | {:?} {:?} | {says}", found[0] != found[1], heads[0] != heads[1], found[0], found[1]);
            }
            nth += 1;
        }
        simulation::lockstep(false);
        // The next pair begins at what the site has by now.
    }
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok(())
}

#[test]
fn zz_two_devices() -> Result<()> {
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    let first = get("ZZ_FIRST", 0);
    for seed in first..first + get("ZZ_COUNT", 1) {
        let done = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(two(seed, get("ZZ_ITEMS", 3000) as usize, get("ZZ_ZERO", 0) == 1));
        if let Err(error) = done {
            println!("ZZ FAILED seed {seed} {error:#}");
        }
    }
    Ok(())
}

// The cells of #1834 alone: a few cells, values of the same bytes, two devices,
// each a few saves, a merge and a pull, four times. What stands is held against a
// model: a retraction takes out the one value it names, as its device saw it.

fn alike(kind: usize) -> Value {
    match kind {
        0..3 => spelled(1, kind),
        3 => Value::SignedInt(-1),
        _ => Value::UnsignedInt(u128::MAX),
    }
}

async fn alike_case(seed: u64) -> Result<(u64, u64)> {
    use std::collections::{BTreeMap, BTreeSet};
    let _entropy = entropy::seed(DEFAULT_SEED);
    let mut dice = Dice(seed.wrapping_mul(0x1234_5678_9abc_def1));
    let scenario = Scenario {
        kind: Kind::Join, entities: 1, commits: 1, members: 1, network: None, network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-writes-live"), seed: DEFAULT_SEED,
    };
    let site = Site::seed(&scenario).await?;
    // Each write of a value is a tag; a value stands while a tag of it does.
    type Held = BTreeMap<(usize, usize), BTreeSet<u64>>;
    let mut tag = 0;
    let mut held: [(Held, BTreeSet<u64>); 2] = Default::default();
    let fact = |cell: usize, kind: usize| Stored { the: ANY, of: node(cell), is: alike(kind), one: false, layer: None };
    let mut first = Vec::new();
    for cell in 0..2 {
        for kind in 0..5 {
            if dice.odds(60) {
                tag += 1;
                for side in &mut held { side.0.entry((cell, kind)).or_default().insert(tag); }
                first.push((true, fact(cell, kind)));
            }
        }
    }
    first.push((true, Stored { the: "g/note", of: node(0), is: Value::String("n".into()), one: true, layer: None }));
    let writer = site.branch.stack().perform(&site.operator).await?;
    Save("first", first).perform(&writer, &site.operator).await?;
    site.branch.push().perform(&site.operator).await?;
    let (one, one_env) = site.mount("a").await?;
    let (other, other_env) = site.mount("b").await?;
    one.pull(Download::MinimalRanges).perform(&one_env).await?;
    other.pull(Download::MinimalRanges).perform(&other_env).await?;
    let here = one.stack().perform(&one_env).await?;
    let there = other.stack().perform(&other_env).await?;
    let (mut wrong, mut asked) = (0, 0);
    let mut told = String::new();
    for round in 0..4 {
        for (side, stack, env) in [(0, &here, &one_env), (1, &there, &other_env)] {
            // Enough other commits that a merge repairs by coverage records.
            let others = [0, 4, 12][dice.up_to(3)];
            for _ in 0..others {
                let fact = Stored { the: "g/note", of: node(2 + dice.up_to(500)), is: Value::String(dice.up_to(9999).to_string()), one: true, layer: None };
                Save("other", vec![(true, fact)]).perform(stack, env).await?;
            }
            told += &format!("| {} {others} others ", ["A", "B"][side]);
            for _ in 0..dice.up_to(3) {
                let mut all: BTreeMap<(usize, usize), bool> = BTreeMap::new();
                for _ in 0..1 + dice.up_to(3) { all.insert((dice.up_to(2), dice.up_to(5)), dice.odds(50)); }
                let mut save = Vec::new();
                for (&(cell, kind), &assert) in &all {
                    let (tags, gone) = &mut held[side];
                    let at = tags.entry((cell, kind)).or_default();
                    // Writing what stands is no news.
                    if assert == !at.is_empty() { continue }
                    if assert { tag += 1; at.insert(tag); } else { gone.append(at); }
                    save.push((assert, fact(cell, kind)));
                }
                if save.is_empty() { continue }
                let save = Save("alike", save);
                told += &format!("| {} {} ", ["A", "B"][side], save.says());
                save.perform(stack, env).await?;
            }
        }
        one.push().perform(&one_env).await?;
        other.pull(Download::MinimalRanges).perform(&other_env).await?;
        other.push().perform(&other_env).await?;
        one.pull(Download::MinimalRanges).perform(&one_env).await?;
        told += "| SYNC ";
        let [(a, gone_a), (b, gone_b)] = &mut held;
        gone_a.extend(gone_b.iter().copied());
        gone_b.clone_from(gone_a);
        for (key, tags) in b.iter() { a.entry(*key).or_default().extend(tags.iter().copied()) }
        for tags in a.values_mut() { tags.retain(|it| !gone_a.contains(it)) }
        b.clone_from(a);
        let mut wanted: Vec<String> = a.iter().filter(|(_, tags)| !tags.is_empty()).map(|(&(cell, kind), _)| format!("{cell} {:?}", alike(kind))).collect();
        wanted.sort();
        for (side, stack, env) in [("a", &here, &one_env), ("b", &there, &other_env)] {
            let mut found = Vec::new();
            for cell in 0..2 {
                let query = PremiseQuery::new(premises(vec![json!({
                    "assert": { "the": { "symbol:": ANY }, "cardinality": "many" },
                    "where": { "of": { "entity:": node(cell) }, "is": var("v") }
                })])?, ["v"])?;
                let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
                found.push((cell, rows.iter().map(|row| format!("{row:?}")).collect::<Vec<_>>()));
            }
            asked += 1;
            let many: usize = found.iter().map(|it| it.1.len()).sum();
            let all = found.iter().all(|(cell, rows)| {
                let of: Vec<_> = wanted.iter().filter_map(|it| it.strip_prefix(&format!("{cell} "))).collect();
                of.len() == rows.len() && of.iter().all(|it| rows.iter().any(|row| row.contains(it)))
            });
            if !all {
                wrong += 1;
                println!("WRONG seed {seed} round {round} side {side} found {many} {found:?} wanted {wanted:?} {told}");
            }
        }
        if one.revision().map(|it| it.tree) != other.revision().map(|it| it.tree) { println!("TREES seed {seed} round {round} {told}") }
        if wrong > 0 { break }
    }
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok((asked, wrong))
}

#[test]
fn zz_alike() -> Result<()> {
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    let first = get("ZZ_FIRST", 0);
    let (mut asked, mut wrong, mut failed) = (0, 0, 0);
    for seed in first..first + get("ZZ_COUNT", 1) {
        match tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build()?.block_on(alike_case(seed)) {
            Ok(it) => { asked += it.0; wrong += u64::from(it.1 > 0) }
            Err(error) => { failed += 1; println!("FAILED seed {seed} {error:#}") }
        }
    }
    println!("ALIKE runs {} reads {asked} runs wrong {wrong} failed {failed}", get("ZZ_COUNT", 1));
    Ok(())
}

// Loops. Rules that loop through the entries of the keyed collection `k.x`,
// some through an absence, and recursions over links and one kind (#2630).
// `l`: a query asked cold and again, then kept while a peer and this replica
// write, and held against the same query asked anew.

fn when_is(the: &str, of: Json, is: Json) -> Json {
    json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" }, "where": { "of": of, "is": is } })
}

fn entry_is(key: Json, of: Json, is: Json) -> Json {
    json!({ "assert": { "the": { "domain": "k.x", "keyed": "dictionary" }, "cardinality": "many" },
            "where": { "of": of, "is": is, "key": key } })
}

fn concludes(the: Json, key: Option<Json>, when: Vec<Json>, unless: Vec<Json>) -> Result<DeductiveRule> {
    let mut head = json!({ "attribute": { "the": the, "cardinality": "many" }, "of": var("x"), "is": var("v") });
    if let Some(key) = key { head["key"] = key }
    let mut rule = json!({ "deduce": [head], "when": when });
    if !unless.is_empty() { rule["unless"] = json!(unless) }
    let read: dialog_query::rule::DeduceDescriptor = serde_json::from_value(rule.clone()).with_context(|| rule.to_string())?;
    read.compile().with_context(|| rule.to_string())
}

fn loops_of(dice: &mut Dice) -> Result<Vec<(String, DeductiveRule)>> {
    let keyed = json!({ "domain": "k.x", "keyed": "dictionary" });
    let mut all = Vec::new();
    for _ in 0..3 + dice.up_to(4) {
        let [head, read] = [0, 1].map(|_| ["a", "b", "c", "d"][dice.up_to(4)]);
        let key = |it: &str| json!({ "text:": it });
        let (x, u, v) = (var("x"), var("u"), var("v"));
        let tagged = json!("g/tagged");
        let (says, rule) = match dice.up_to(8) {
            0 => (format!("{head}(x,v) <- link1(x,v)"), concludes(keyed.clone(), Some(key(head)), vec![when_is("g/link1", x, v)], vec![])),
            1 => (format!("{head}(x,v) <- {read}(x,v)"), concludes(keyed.clone(), Some(key(head)), vec![entry_is(key(read), x, v)], vec![])),
            2 | 3 => (format!("{head}(x,v) <- link0(x,u) {read}(u,v)"), concludes(keyed.clone(), Some(key(head)), vec![when_is("g/link0", x, u.clone()), entry_is(key(read), u, v)], vec![])),
            4 => ("?k(x,v) <- link0(x,u) ?k(u,v)".into(), concludes(keyed.clone(), Some(var("k")), vec![when_is("g/link0", x, u.clone()), entry_is(var("k"), u, v)], vec![])),
            5 => (format!("tagged(x,v) <- {read}(x,v)"), concludes(tagged, None, vec![entry_is(key(read), x, v)], vec![])),
            6 => (format!("{head}(x,v) <- {read}(x,v) unless tagged(x,v)"), concludes(keyed.clone(), Some(key(head)), vec![entry_is(key(read), x.clone(), v.clone())], vec![when_is("g/tagged", x, v)])),
            _ => (format!("{head}(x,v) <- link1(x,v) unless tagged(x,v)"), concludes(keyed.clone(), Some(key(head)), vec![when_is("g/link1", x.clone(), v.clone())], vec![when_is("g/tagged", x, v)])),
        };
        all.push((says, rule?));
    }
    if dice.odds(60) {
        all.push(("through(x,v) <- link1(x,v)".into(), concludes(json!("g/through"), None, vec![when_is("g/link1", var("x"), var("v"))], vec![])?));
        all.push(("through(x,v) <- link1(x,u) kind1(x) through(u,v)".into(), concludes(json!("g/through"), None, vec![
            when_is("g/link1", var("x"), var("u")), when_is("g/kind", var("x"), json!({ "text:": "kind1" })), when_is("g/through", var("u"), var("v")),
        ], vec![])?));
    }
    Ok(all)
}

async fn asked<Env>(stack: &Stack, env: &Env, query: &PremiseQuery) -> Result<Vec<String>>
where
    Env: dialog_repository::StackEnv + Clone + dialog_common::ConditionalSend,
{
    let rows: Vec<PremiseRow> = stack.query().select(query.clone()).perform(env).try_vec().await?;
    let mut rows: Vec<String> = rows.iter().map(|row| format!("{row:?}").split("key: ").next().unwrap_or_default().to_string()).collect();
    rows.sort();
    Ok(rows)
}

async fn loops(seed: u64, items: usize, unshaped: bool) -> Result<()> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let mut dice = Dice(seed.wrapping_mul(0x1234_5678_9abc_def1));
    let scenario = Scenario {
        kind: Kind::Join, entities: 1, commits: 1, members: 1, network: None, network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-writes-live"), seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
    site.unshaped = unshaped;
    let link = |dice: &mut Dice, the: &'static str, of: usize| Stored { the, of: node(of), is: spelled(dice.up_to(items), 1), one: false, layer: None };
    let mut first = Vec::new();
    for at in 0..items {
        first.push((true, link(&mut dice, "g/link0", at)));
        if dice.odds(50) { first.push((true, link(&mut dice, "g/link1", at))) }
        first.push((true, Stored { the: "g/kind", of: node(at), is: Value::String(format!("kind{}", dice.up_to(5))), one: false, layer: None }));
        for the in ["k.x/a", "k.x/b", "k.x/c"] {
            if dice.odds(8) { first.push((true, link(&mut dice, the, at))) }
        }
    }
    let stored = first.iter().map(|it| it.1.clone()).collect::<Vec<_>>();
    let writer = site.branch.stack().perform(&site.operator).await?;
    Save("first", first).perform(&writer, &site.operator).await?;
    let rules = loops_of(&mut dice)?;
    let mut says = String::new();
    for (say, rule) in &rules {
        says += &format!("[{say}] ");
        if let Err(error) = site.branch.transact(async |to| Ok::<_, CommitError>(to.assert(rule))).perform(&site.operator).await {
            println!("REFUSED seed {seed} {say} {error:#}");
        }
    }
    site.branch.push().perform(&site.operator).await?.context("pushed")?;
    let only = std::env::var("ZZ_ONE").ok();
    for at in 0..6 {
        let of = if dice.odds(60) { json!({ "entity:": node(dice.up_to(items)) }) } else { var("x") };
        let key = ["a", "b", "c", "d"][dice.up_to(4)];
        let (what, read) = match at {
            0 | 1 => ("entry", entry_is(json!({ "text:": key }), of.clone(), var("v"))),
            2 => ("keyed", entry_is(var("k"), of.clone(), var("v"))),
            3 => ("tagged", when_is("g/tagged", of.clone(), var("v"))),
            4 => ("through", when_is("g/through", of.clone(), var("v"))),
            _ => ("aside", when_is("dialog.rule/quarantined", var("x"), var("v"))),
        };
        let mut names = vec!["v"];
        if at == 2 { names.push("k") }
        if of == var("x") || at == 5 { names.push("x") }
        let query = PremiseQuery::new(premises(vec![read.clone()])?, names)?;
        let changes: Vec<Save> = (0..3).map(|_| Save("change", (0..1 + dice.up_to(3)).map(|_| {
            if dice.odds(35) { return (false, stored[dice.up_to(stored.len())].clone()) }
            let the = ["g/link0", "g/link1", "k.x/a", "k.x/b", "k.x/c"][dice.up_to(5)];
            let of = match of.get("entity:") { Some(it) if dice.odds(50) => it.as_str().unwrap().to_string(), _ => node(dice.up_to(items)) };
            (true, Stored { of, ..link(&mut dice, the, 0) })
        }).collect())).collect();
        if only.as_deref().is_some_and(|it| it != format!("l{at}")) { continue }
        let case = format!("seed {seed} l{at}");
        let count = rules.len();
        let about = |more: &str| format!("{read} {more} RULES {says}");
        simulation::lockstep(true);
        let (client, operator) = site.mount(&format!("l{at}")).await?;
        client.pull(Download::MinimalRanges).perform(&operator).await?;
        let stack = client.stack().perform(&operator).await?;
        for nth in 0..2 {
            match cost(asked(&stack, &operator, &query)).await {
                Ok((rows, cost)) => say(&format!("{case}.{nth}"), &format!("{what}-{}", ["cold", "again"][nth]), !unshaped, count, digest(rows), &cost, &about("")),
                Err(error) => println!("ERROR {case}.{nth} {error:#}"),
            }
        }
        if at == 5 { simulation::lockstep(false); continue }
        let (other, env) = site.mount(&format!("l{at}live")).await?;
        other.pull(Download::MinimalRanges).perform(&env).await?;
        let there = other.stack().perform(&env).await?;
        let mut live = there.subscribe(query.clone());
        for nth in 0..=changes.len() {
            let mut told = String::new();
            if let Some(change) = nth.checked_sub(1).map(|it| &changes[it]) {
                told = change.says();
                if nth == 2 {
                    match cost(change.perform(&there, &env)).await {
                        Ok(((), cost)) => say(&format!("{case}.{}", 10 + nth), "loop-save", !unshaped, count, 0, &cost, &about(&told)),
                        Err(error) => println!("ERROR {case} save {error:#}"),
                    }
                } else {
                    simulation::lockstep(false);
                    change.perform(&writer, &site.operator).await?;
                    site.branch.push().perform(&site.operator).await?;
                    simulation::lockstep(true);
                    let ((), pull) = cost(async { other.pull(Download::MinimalRanges).perform(&env).await?; Ok(()) }).await?;
                    say(&format!("{case}.{}", 10 + nth), "loop-pull", !unshaped, count, 0, &pull, &about(&told));
                }
                there.schedule_poll();
            }
            let polled = cost(async { Ok(there.settle(&env).await.map(|_| ())?) }).await;
            live.poll();
            let mut rows: Vec<String> = live.results().iter().map(|row| format!("{row:?}").split("key: ").next().unwrap_or_default().to_string()).collect();
            rows.sort();
            match polled {
                Ok(((), cost)) => say(&format!("{case}.{}", 20 + nth), &format!("{what}-{}", if nth == 0 { "first" } else { "poll" }), !unshaped, count, digest(rows.clone()), &cost, &about(&told)),
                Err(error) => println!("ERROR {case} poll {error:#}"),
            }
            tokio::time::sleep(Duration::from_secs(60)).await;
            let anew = asked(&there, &env, &query).await?;
            if anew != rows { println!("STALE {case} poll {nth} live {} anew {} | {}", rows.len(), anew.len(), about(&told)) }
        }
        simulation::lockstep(false);
    }
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok(())
}

#[test]
fn zz_loops() -> Result<()> {
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    let first = get("ZZ_FIRST", 0);
    for seed in first..first + get("ZZ_COUNT", 1) {
        let done = tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build()?
            .block_on(loops(seed, get("ZZ_ITEMS", 300) as usize, get("ZZ_ZERO", 0) == 1));
        if let Err(error) = done { println!("ZZ FAILED seed {seed} {error:#}") }
    }
    Ok(())
}

// Which value stands (#2636 with #2424). Rules of the keyed collection `k.x`,
// some with a variable for the key, in circles and out, and beside each the same
// rule over relations of their own, `s.x/a` to `s.x/d`. Two devices install them,
// each its own, and write and retract. After each sync the entry and the relation
// must hold the same, read as one value and as many, on both devices and on a
// replica that has only pulled.

const KEYS: [&str; 4] = ["a", "b", "c", "d"];

#[derive(Clone, Debug)]
enum At { Key(usize), Any }

/// A rule told once, for both families.
#[derive(Clone, Debug)]
struct Told {
    head: At,
    /// The link that leads to another thing, where one does.
    through: Option<usize>,
    /// An entry read, or a link.
    from: std::result::Result<At, usize>,
    /// Of a key read from a fact.
    keyed_by_fact: bool,
    unless: Option<usize>,
    /// Concludes the tag an `unless` asks for.
    tags: bool,
}

impl Told {
    fn rules(&self, one: bool) -> Result<Vec<DeductiveRule>> {
        let tag = |family: &str| format!("g/tag-{family}");
        let build = |key: Option<usize>, plain: bool| -> Result<DeductiveRule> {
            let read = |at: &At, of: Json, is: Json| match (at, plain) {
                (At::Key(it), false) => entry_is(json!({ "text:": KEYS[*it] }), of, is),
                (At::Any, false) => entry_is(var("k"), of, is),
                (At::Key(it), true) => when_is(&format!("s.x/{}", KEYS[*it]), of, is),
                (At::Any, true) => when_is(&format!("s.x/{}", KEYS[key.unwrap()]), of, is),
            };
            let of = if self.through.is_some() { var("u") } else { var("x") };
            let mut when = Vec::new();
            if let Some(link) = self.through { when.push(when_is(&format!("g/link{link}"), var("x"), var("u"))) }
            if self.keyed_by_fact {
                let is = if plain { json!({ "text:": KEYS[key.unwrap()] }) } else { var("k") };
                when.push(when_is("g/key", var("x"), is));
            }
            let mut last = match &self.from {
                Ok(at) => read(at, of, var("v")),
                Err(link) => when_is(&format!("g/link{link}"), of, var("v")),
            };
            if one { last["assert"]["cardinality"] = json!("one") }
            when.push(last);
            let family = if plain { "s" } else { "k" };
            let unless = self.unless.map(|_| when_is(&tag(family), var("x"), var("v"))).into_iter().collect();
            if self.tags { return concludes(json!(tag(family)), None, when, unless) }
            match (plain, &self.head) {
                (false, At::Key(it)) => concludes(json!({ "domain": "k.x", "keyed": "dictionary" }), Some(json!({ "text:": KEYS[*it] })), when, unless),
                (false, At::Any) => concludes(json!({ "domain": "k.x", "keyed": "dictionary" }), Some(var("k")), when, unless),
                (true, At::Key(it)) => concludes(json!(format!("s.x/{}", KEYS[*it])), None, when, unless),
                (true, At::Any) => concludes(json!(format!("s.x/{}", KEYS[key.unwrap()])), None, when, unless),
            }
        };
        let mut all = vec![build(None, false)?];
        match self.head {
            At::Any => for key in 0..KEYS.len() { all.push(build(Some(key), true)?) },
            At::Key(_) => all.push(build(None, true)?),
        }
        Ok(all)
    }
}

fn told(dice: &mut Dice, absent: bool) -> Told {
    let some = |dice: &mut Dice| At::Key(dice.up_to(4));
    let mut it = Told { head: some(dice), through: None, from: Err(dice.up_to(3)), keyed_by_fact: false, unless: None, tags: false };
    match dice.up_to(8) {
        0 | 1 => {}
        2 => { it.head = At::Any; it.keyed_by_fact = true }
        3 | 4 => { it.head = At::Any; it.through = Some(dice.up_to(3)); it.from = Ok(At::Any) }
        5 => it.from = Ok(some(dice)),
        6 => { it.from = Ok(some(dice)); it.through = Some(dice.up_to(3)) }
        _ => { it.head = At::Any; it.from = Ok(some(dice)); it.keyed_by_fact = true }
    }
    if absent {
        if dice.odds(35) { it.unless = Some(0) }
        else if dice.odds(25) && matches!(it.head, At::Key(_)) { it.tags = true }
    }
    it
}

/// What stands of every thing: of each family, by key, as one value and as many.
async fn stands<Env>(stack: &Stack, env: &Env) -> Result<[Vec<String>; 4]>
where
    Env: dialog_repository::StackEnv + Clone + dialog_common::ConditionalSend,
{
    let mut all: [Vec<String>; 4] = Default::default();
    let row = |key: &str, row: &PremiseRow| {
        let text = format!("{row:?}");
        let of = |name: &str| text.split(&format!("\"{name}\": ")).nth(1).map(|it| it.split(['}', ',']).next().unwrap_or_default().to_string()).unwrap_or_default();
        let key = if key.is_empty() { of("k").trim_start_matches("String(\"").trim_end_matches("\")").to_string() } else { key.to_string() };
        format!("{key} {} {}", of("x"), of("v"))
    };
    for (at, cardinality) in ["one", "many"].into_iter().enumerate() {
        let read = json!({ "assert": { "the": { "domain": "k.x", "keyed": "dictionary" }, "cardinality": cardinality },
            "where": { "of": var("x"), "is": var("v"), "key": var("k") } });
        let query = PremiseQuery::new(premises(vec![read])?, ["x", "v", "k"])?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        all[at * 2] = rows.iter().map(|it| row("", it)).collect();
        for key in KEYS {
            let read = json!({ "assert": { "the": { "symbol:": format!("s.x/{key}") }, "cardinality": cardinality },
                "where": { "of": var("x"), "is": var("v") } });
            let query = PremiseQuery::new(premises(vec![read])?, ["x", "v"])?;
            let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
            all[at * 2 + 1].extend(rows.iter().map(|it| row(key, it)));
        }
    }
    all.iter_mut().for_each(|it| { it.sort(); it.dedup() });
    Ok(all)
}

async fn circles(seed: u64) -> Result<[u64; 5]> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let mut dice = Dice(seed.wrapping_mul(0x1234_5678_9abc_def1));
    let absent = seed % 3 == 2;
    let scenario = Scenario {
        kind: Kind::Join, entities: 1, commits: 1, members: 1, network: None, network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-writes-live"), seed: DEFAULT_SEED,
    };
    let site = Site::seed(&scenario).await?;
    let things = 12;
    let link = |dice: &mut Dice| Stored {
        the: ["g/link0", "g/link1", "g/link2"][dice.up_to(3)], of: node(dice.up_to(things)), is: spelled(dice.up_to(things), 1), one: false, layer: None,
    };
    let key = |dice: &mut Dice| Stored { the: "g/key", of: node(dice.up_to(things)), is: Value::String(KEYS[dice.up_to(4)].into()), one: false, layer: None };
    // An entry stored, in both families.
    let entry = |dice: &mut Dice| {
        let (at, of, is) = (dice.up_to(4), node(dice.up_to(things)), spelled(dice.up_to(things), 1));
        [["k.x/a", "k.x/b", "k.x/c", "k.x/d"][at], ["s.x/a", "s.x/b", "s.x/c", "s.x/d"][at]]
            .map(|the| Stored { the, of: of.clone(), is: is.clone(), one: false, layer: None })
    };
    let mut held: Vec<Vec<Stored>> = Vec::new();
    let mut fresh = |dice: &mut Dice, held: &mut Vec<Vec<Stored>>| {
        let it = match dice.up_to(10) { 0..6 => vec![link(dice)], 6 | 7 => vec![key(dice)], _ => entry(dice).into() };
        held.push(it.clone());
        it
    };
    let mut first = Vec::new();
    for _ in 0..30 { first.extend(fresh(&mut dice, &mut held).into_iter().map(|it| (true, it))) }
    let writer = site.branch.stack().perform(&site.operator).await?;
    Save("first", first).perform(&writer, &site.operator).await?;
    site.branch.push().perform(&site.operator).await?;
    let (one, one_env) = site.mount("a").await?;
    let (other, other_env) = site.mount("b").await?;
    one.pull(Download::MinimalRanges).perform(&one_env).await?;
    other.pull(Download::MinimalRanges).perform(&other_env).await?;
    let here = one.stack().perform(&one_env).await?;
    let there = other.stack().perform(&other_env).await?;
    let mut installed: Vec<Vec<DeductiveRule>> = Vec::new();
    let mut known = std::collections::BTreeSet::new();
    let mut says = String::new();
    // Reads, apart by replica, by family as one value, as many, refused.
    let mut found = [0; 5];
    for round in 0..3 {
        for (side, branch, stack, env) in [("A", &one, &here, &one_env), ("B", &other, &there, &other_env)] {
            for _ in 0..1 + dice.up_to(4) {
                match dice.up_to(10) {
                    0..6 => {
                        let it = told(&mut dice, absent);
                        let elects = dice.odds(std::env::var("ZZ_ELECT").ok().and_then(|it| it.parse().ok()).unwrap_or(0));
                        let rules = it.rules(elects)?;
                        // A rule told before, of which this one is a part, would
                        // be one rule over the relations and two over the entries.
                        if rules.iter().any(|it| !known.insert(it.this().to_string())) { continue }
                        match branch.transact(async |mut to| { for rule in &rules { to = to.assert(rule) } Ok::<_, CommitError>(to) }).perform(env).await {
                            Ok(_) => { says += &format!("{side}+{it:?}{} ", if elects { " one" } else { "" }); installed.push(rules) }
                            Err(_) => found[4] += 1,
                        }
                    }
                    6 if !installed.is_empty() => {
                        let at = dice.up_to(installed.len());
                        let rules = installed[at].clone();
                        says += &format!("{side}-rule {at} ");
                        branch.transact(async |mut to| { for rule in &rules { to = to.retract(rule.clone()) } Ok::<_, CommitError>(to) }).perform(env).await?;
                    }
                    7 => {
                        let gone = held[dice.up_to(held.len())].clone();
                        let save = Save("retract", gone.into_iter().map(|it| (false, it)).collect());
                        says += &format!("{side} {} ", save.says());
                        save.perform(stack, env).await?;
                    }
                    _ => {
                        let new = fresh(&mut dice, &mut held);
                        let save = Save("fact", new.into_iter().map(|it| (true, it)).collect());
                        says += &format!("{side} {} ", save.says());
                        save.perform(stack, env).await?;
                    }
                }
            }
        }
        one.push().perform(&one_env).await?;
        other.pull(Download::MinimalRanges).perform(&other_env).await?;
        other.push().perform(&other_env).await?;
        one.pull(Download::MinimalRanges).perform(&one_env).await?;
        says += "SYNC ";
        let (cold, cold_env) = site.mount(&format!("cold{round}")).await?;
        cold.pull(Download::MinimalRanges).perform(&cold_env).await?;
        let afar = cold.stack().perform(&cold_env).await?;
        let all = [stands(&here, &one_env).await?, stands(&there, &other_env).await?, stands(&afar, &cold_env).await?];
        found[0] += 1;
        let differ = |a: &[String], b: &[String]| -> Vec<String> {
            a.iter().filter(|it| !b.contains(it)).map(|it| format!("<{it}")).chain(b.iter().filter(|it| !a.contains(it)).map(|it| format!(">{it}"))).take(4).collect()
        };
        if all[0] != all[1] || all[0] != all[2] {
            found[1] += 1;
            println!("REPLICAS seed {seed} round {round} absent {absent} AB {:?} AC {:?} | {says}", (0..4).map(|at| differ(&all[0][at], &all[1][at])).collect::<Vec<_>>(), (0..4).map(|at| differ(&all[0][at], &all[2][at])).collect::<Vec<_>>());
        }
        let read = premises(vec![when_is("dialog.rule/quarantined", var("x"), var("v"))])?;
        let gone = asked(&here, &one_env, &PremiseQuery::new(read, ["x", "v"])?).await?;
        let aside = installed.iter().filter(|rules| gone.iter().any(|it| it.contains(&rules[0].this().to_string()))).count();
        for (at, name) in [(0, "one"), (2, "many")] {
            if all[0][at] != all[0][at + 1] {
                found[2 + at / 2] += 1;
                println!("FAMILIES seed {seed} round {round} absent {absent} as {name} aside {aside} of {} rows {} {:?} | {says}", gone.len(), all[0][at].len(), differ(&all[0][at], &all[0][at + 1]));
            }
        }
    }
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok(found)
}

#[test]
fn zz_circles() -> Result<()> {
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    let first = get("ZZ_FIRST", 0);
    let mut all = [[0; 5]; 2];
    for seed in first..first + get("ZZ_COUNT", 1) {
        match tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build()?.block_on(circles(seed)) {
            Ok(it) => (0..5).for_each(|at| all[usize::from(seed % 3 == 2)][at] += it[at]),
            Err(error) => println!("FAILED seed {seed} {error:#}"),
        }
    }
    println!("CIRCLES [syncs, replicas apart, families apart as one, as many, installs refused] without absence {:?} with {:?}", all[0], all[1]);
    Ok(())
}

// A rule over a list, evaluated once or once for each field (#2682). Random
// bodies over the entries of a keyed collection, with what depends on the item and
// what depends on the key, read whole, by a constant, from a join, and by rules
// that keep one value. `dialog_query::ZZ_APART`, a switch the reviewed tree gets for
// this (see the README), turns the evaluation once off, so both ways are run on the same data.

fn lists_fact(dice: &mut Dice, items: usize) -> Stored {
    let numbers = || [Value::UnsignedInt(4), Value::SignedInt(-4), Value::Float(4.0), Value::Float(4.3), Value::Decimal("4.3".parse().unwrap()), Value::Decimal("4.0".parse().unwrap())];
    let item = node(dice.up_to(items));
    let word = |dice: &mut Dice| Value::String(format!("t{}", dice.up_to(3)));
    let number = |dice: &mut Dice| numbers()[dice.up_to(6)].clone();
    let link = |dice: &mut Dice| Value::Entity(node(dice.up_to(items)).parse().unwrap());
    let layer = if dice.odds(20) { any_layer(dice) } else { None };
    let layer = layer.filter(|_| std::env::var("ZZ_PLAIN").is_err());
    let (the, of, is, one) = match dice.up_to(14) {
        0..=2 => (["hl.x/k0", "hl.x/k1", "hl.x/k2", "hl.x/k3", "hl.x/k4"][dice.up_to(5)], format!("holder:{}", dice.up_to(2)), link(dice), dice.odds(70)),
        3 | 4 => ("it/title", item, word(dice), true),
        5 | 6 => ("it/size", item, number(dice), true),
        7 => ("it/tag", item, word(dice), false),
        8 => ("it/amount", item, number(dice), false),
        9 => ("it/reply", item, link(dice), true),
        10 => ("it/note", item, word(dice), true),
        11 | 12 => ("mark/key", format!("mark:{}", dice.up_to(4)), Value::String(format!("k{}", dice.up_to(5))), true),
        _ => ("it/hidden", item, word(dice), true),
    };
    Stored { the, of, is, one, layer }
}

struct Listed { says: String, head: Json, fields: Vec<(String, String, bool)>, rules: Vec<DeductiveRule> }

fn compiled(rule: &Json) -> Result<DeductiveRule> {
    let read: DeductiveRuleDescriptor = serde_json::from_value(rule.clone()).with_context(|| rule.to_string())?;
    read.compile().with_context(|| rule.to_string())
}

fn list_rule(dice: &mut Dice, at: usize) -> Result<Listed> {
    let one = |the: &str, kind: &str, name: &str| json!({ "assert": { "with": { "is": { "the": the, "as": kind } } }, "where": { "this": var("this"), "is": var(name) } });
    let many = |the: &str, kind: &str, name: &str| json!({ "assert": { "with": { "is": { "the": the, "as": kind, "cardinality": "many" } } }, "where": { "this": var("this"), "is": var(name) } });
    let holder = if dice.odds(40) { json!({ "entity:": "holder:0" }) } else { var("of") };
    let mut when = vec![json!({
        "assert": { "with": { "log": { "the": { "domain": "hl.x", "keyed": "dictionary" }, "as": "entity:", "cardinality": "many" } } },
        "where": { "this": holder.clone(), "log": { "the": var("key"), "is": var("this") } }
    })];
    let mut unless: Vec<Json> = Vec::new();
    let mut rules = Vec::new();
    // What each premise binds that a head can hold: a name, a type.
    let mut bound: Vec<(&str, &str)> = vec![("key", "text:")];
    if holder == var("of") { bound.push(("of", "entity:")) }
    let mut says = String::new();
    let mut used = std::collections::BTreeSet::new();
    for _ in 0..1 + dice.up_to(4) {
        let which = dice.up_to(16);
        if !used.insert(which) { continue }
        says += &format!("{which} ");
        match which {
            0 | 1 => { when.push(one("it/title", "text:", ["title", "title1"][which])); bound.push((["title", "title1"][which], "text:")) }
            2 => { let kind = ["number:", "natural:", "float:", "decimal:"][dice.up_to(4)]; when.push(one("it/size", kind, "size")); bound.push(("size", kind)) }
            3 => { when.push(many("it/tag", "text:", "tag")); bound.push(("tag", "text:")) }
            4 => { when.push(many("it/amount", "number:", "amount")); bound.push(("amount", "number:")) }
            5 => {
                when.push(one("it/reply", "entity:", "reply"));
                when.push(json!({ "assert": { "with": { "is": { "the": "it/title", "as": "text:" } } }, "where": { "this": var("reply"), "is": var("retitle") } }));
                bound.extend([("reply", "entity:"), ("retitle", "text:")]);
            }
            // What the key names, not the item.
            6 | 7 => {
                when.push(json!({ "assert": { "with": { "is": { "the": "mark/key", "as": "text:" } } }, "where": { "this": var("mark"), "is": var("key") } }));
                if which == 6 { bound.push(("mark", "entity:")) }
            }
            8 => {
                when.push(json!({ "assert": { "with": { "a": { "the": "it/title", "as": "text:" }, "b": { "the": "it/note", "as": "text:", "optional": true } } }, "where": { "this": var("this"), "a": var("title8"), "b": var("note") } }));
                bound.push(("title8", "text:"));
                if dice.odds(60) { bound.push(("note", "text:?")) }
            }
            9 => unless.push(json!({ "assert": { "with": { "h": { "the": "it/hidden", "as": "text:" } } }, "where": { "this": var("this"), "h": { "text:": "t1" } } })),
            10 => unless.push(json!({ "assert": { "with": { "is": { "the": "mark/key", "as": "text:" } } }, "where": { "this": { "entity:": "mark:0" }, "is": var("key") } })),
            11 => { when.push(json!({ "assert": ">=", "where": { "of": var("key"), "with": { "text:": "k1" } } })) }
            12 => { when.push(one("it/title", "text:", "title12")); when.push(json!({ "assert": "==", "where": { "this": var("same"), "is": var("title12") } })); bound.push(("same", "text:")) }
            // A field that another rule concludes.
            13 => {
                rules.push(compiled(&json!({ "deduce": { "with": { "is": { "the": format!("dx{at}/via"), "as": "text:" } } },
                    "when": [one("it/reply", "entity:", "r"), { "assert": { "with": { "is": { "the": "it/title", "as": "text:" } } }, "where": { "this": var("r"), "is": var("is") } }] }))?);
                when.push(one(&format!("dx{at}/via"), "text:", "via")); bound.push(("via", "text:"));
            }
            // One that a circle concludes.
            14 => {
                let cardinality = if dice.odds(50) { "one" } else { "many" };
                let up = |of: &str, name: &str| json!({ "assert": { "with": { "is": { "the": format!("dx{at}/up"), "as": "entity:", "cardinality": cardinality } } }, "where": { "this": var(of), "is": var(name) } });
                let head = json!({ "with": { "is": { "the": format!("dx{at}/up"), "as": "entity:", "cardinality": cardinality } } });
                rules.push(compiled(&json!({ "deduce": head, "when": [one("it/reply", "entity:", "is")] }))?);
                rules.push(compiled(&json!({ "deduce": head, "when": [one("it/reply", "entity:", "r"), up("r", "is")] }))?);
                when.push(up("this", "up")); bound.push(("up", "entity:"));
                says += cardinality;
            }
            _ => {
                let layer = ["memory:far", "memory:near"][dice.up_to(2)];
                when.push(json!({ "assert": { "with": { "is": { "the": "it/title", "as": "text:", "in": { "entity:": layer } } } }, "where": { "this": var("this"), "is": var("there") } }));
                bound.push(("there", "text:"));
            }
        }
    }
    // Two fields at least: some of what is bound, some of it kept as many.
    let mut fields: Vec<(String, String, bool)> = Vec::new();
    let mut head = json!({ "with": {} });
    let least = 2.min(bound.len());
    while fields.len() < least || (fields.len() < bound.len() && dice.odds(60)) {
        let (name, kind) = bound[dice.up_to(bound.len())];
        if fields.iter().any(|it| it.0 == name) { continue }
        let mostly = matches!(name, "key" | "of" | "tag" | "amount" | "mark" | "up");
        let is_many = dice.odds(if mostly { 80 } else { 15 });
        let (kind, optional) = (kind.trim_end_matches('?'), kind.ends_with('?'));
        let mut field = json!({ "the": format!("ls{at}/{name}"), "as": kind, "cardinality": if is_many { "many" } else { "one" } });
        if optional { field["optional"] = json!(true) }
        head["with"][name] = field;
        fields.push((name.into(), kind.into(), is_many));
    }
    fields.sort();
    if fields.len() < 2 { anyhow::bail!("too few fields") }
    let mut rule = json!({ "deduce": head.clone(), "when": when });
    if !unless.is_empty() { rule["unless"] = json!(unless) }
    rules.push(compiled(&rule)?);
    // Rules that keep one value of it, by item and of all.
    let mut terms = json!({ "this": var("item") });
    for (name, ..) in &fields { terms[name] = var(name) }
    for (name, kind, _) in &fields {
        if head["with"][name]["optional"] == json!(true) { continue }
        for whole in [false, true] {
            let mut terms = terms.clone();
            let mut when = Vec::new();
            if whole { when.push(json!({ "assert": "==", "where": { "this": var("this"), "is": { "entity:": "newest:one" } } })) } else { terms["this"] = var("this") }
            when.insert(0, json!({ "assert": head, "where": terms }));
            rules.push(compiled(&json!({ "deduce": { "with": { "is": { "the": format!("pick{at}.{}/{name}", if whole { "all" } else { "each" }), "as": kind } } },
                "when": when }).to_string().replace(&format!("{}", var(name)), &format!("{}", var("is"))).parse::<Json>()?)?);
        }
    }
    Ok(Listed { says: format!("{says} {rule}"), head, fields, rules })
}

async fn listed<Env>(stack: &Stack, env: &Env, query: &std::result::Result<(dialog_query::ConceptQuery, Vec<String>), PremiseQuery>) -> Result<Vec<String>>
where
    Env: dialog_repository::StackEnv + Clone + dialog_common::ConditionalSend,
{
    let mut rows: Vec<String> = match query {
        Ok((query, fields)) => {
            let rows: Vec<dialog_query::ConceptConclusion> = stack.query().select(query.clone()).perform(env).try_vec().await?;
            rows.iter().map(|row| format!("{} {:?}", row.entity(), fields.iter().map(|it| row.view(it)).collect::<Vec<_>>())).collect()
        }
        Err(query) => return asked(stack, env, query).await,
    };
    rows.sort();
    Ok(rows)
}

async fn lists(seed: u64, items: usize, facts: usize) -> Result<[u64; 8]> {
    use std::sync::atomic::Ordering::Relaxed;
    use dialog_query::{ZZ_APART, ZZ_TAKEN, ConceptQuery, Parameters, Term};
    let _entropy = entropy::seed(DEFAULT_SEED);
    let mut dice = Dice(seed.wrapping_mul(0x1234_5678_9abc_def1));
    let scenario = Scenario {
        kind: Kind::Join, entities: 1, commits: 1, members: 1, network: None, network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-writes-live"), seed: DEFAULT_SEED,
    };
    let site = Site::seed(&scenario).await?;
    site.branch.transact(async |mut to| {
        for name in ["memory:far", "memory:near"] { to = to.assert(LayerDeclaration::new(name.parse::<Entity>().unwrap(), LayerType::Branch)) }
        Ok::<_, CommitError>(to)
    }).perform(&site.operator).await?;
    let mut all = Vec::new();
    for at in 0..3 {
        match list_rule(&mut dice, at) {
            Ok(it) => {
                let mut held = true;
                for rule in &it.rules {
                    let done = site.branch.transact(async |to| Ok::<_, CommitError>(to.assert(rule))).perform(&site.operator).await;
                    if let Err(error) = done { println!("REFUSED seed {seed} {at} {error:#} {}", it.says); held = false }
                }
                if held { all.push((at, it)) }
            }
            Err(error) => println!("NORULE seed {seed} {at} {error:#}"),
        }
    }
    // Two writers, who seldom meet: many facts in a commit, or one.
    site.branch.push().perform(&site.operator).await?;
    let (other, other_env) = site.mount("other").await?;
    other.pull(Download::MinimalRanges).perform(&other_env).await?;
    let (own, own_env) = site.mount("own").await?;
    own.pull(Download::MinimalRanges).perform(&own_env).await?;
    let (mine, theirs) = (own.stack().perform(&own_env).await?, other.stack().perform(&other_env).await?);
    let mut left = facts;
    while left > 0 {
        let some = if dice.odds(60) { 1 } else { 1 + dice.up_to(facts / 4 + 4) }.min(left);
        left -= some;
        let save = Save("facts", (0..some).map(|_| (true, lists_fact(&mut dice, items))).collect());
        if dice.odds(50) { save.perform(&mine, &own_env).await.context("own save")? } else { save.perform(&theirs, &other_env).await.context("other save")? }
        if dice.odds(20) || left == 0 {
            for (stack, env) in [(&mine, &own_env), (&theirs, &other_env), (&mine, &own_env)] {
                stack.sync(Download::MinimalRanges).perform(env).await.context("sync")?;
            }
        }
    }
    // queries, taken, rows, other rows, one twice, cold asked, longer, shorter
    let mut found = [0; 8];
    let cold = std::env::var("ZZ_COLD").is_ok();
    for (at, it) in &all {
        let mut queries = Vec::new();
        let names: Vec<String> = it.fields.iter().map(|it| it.0.clone()).collect();
        for kind in 0..5 {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            for name in &names { terms.insert(name.clone(), Term::var(name.clone())) ; }
            let (name, of, _) = &it.fields[dice.up_to(it.fields.len())];
            let mut says = format!("whole {kind}");
            if kind == 1 { terms.insert("this".into(), Term::constant(node(dice.up_to(items)).parse::<Entity>()?)); says = "this".into() }
            if kind > 1 {
                let term = match (of.as_str(), name.as_str()) {
                    ("text:", "key") => Term::constant(format!("k{}", dice.up_to(5))),
                    ("text:", _) => Term::constant(format!("t{}", dice.up_to(3))),
                    ("entity:", "of") => Term::constant("holder:1".parse::<Entity>()?),
                    ("entity:", "mark") => Term::constant("mark:1".parse::<Entity>()?),
                    ("entity:", _) => Term::constant(node(dice.up_to(items)).parse::<Entity>()?),
                    _ if kind == 2 => Term::constant(4u64),
                    _ => Term::constant(4.0f64),
                };
                says = format!("{name} {term:?}");
                terms.insert(name.clone(), term);
            }
            queries.push((says, Ok((ConceptQuery { predicate: serde_json::from_value(it.head.clone())?, terms }, names.clone()))));
        }
        let mut terms = json!({ "this": var("x") });
        for name in &names { terms[name] = var(name) }
        let mut projected: Vec<String> = names.clone();
        projected.push("x".into());
        // Many ask: each item that another names, each with a value.
        for (says, first) in [
            ("from replies", json!({ "assert": { "with": { "is": { "the": "it/reply", "as": "entity:" } } }, "where": { "this": var("asker"), "is": var("x") } })),
            ("from marks", json!({ "assert": { "with": { "is": { "the": "mark/key", "as": "text:" } } }, "where": { "this": var("asker"), "is": var("key") } })),
        ] {
            if says == "from marks" && !names.iter().any(|it| it == "key") { continue }
            let mut projected = projected.clone();
            projected.push("asker".into());
            let read = premises(vec![first, json!({ "assert": it.head, "where": terms })])?;
            match PremiseQuery::new(read, projected) { Ok(it) => queries.push((says.into(), Err(it))), Err(error) => println!("NOQUERY {error:#}") }
        }
        for (name, kind, _) in &it.fields {
            if it.head["with"][name]["optional"] == json!(true) { continue }
            for who in ["each", "all"] {
                let read = json!({ "assert": { "with": { "is": { "the": format!("pick{at}.{who}/{name}"), "as": kind } } }, "where": { "this": var("x"), "is": var("v") } });
                queries.push((format!("pick {who} {name}"), Err(PremiseQuery::new(premises(vec![read])?, ["x", "v"])?)));
            }
        }
        // A live query, kept across changes that another device brings.
        if std::env::var("ZZ_LIVE").is_ok() {
            let some: Vec<_> = queries.iter().filter_map(|it| it.1.as_ref().err().map(|query| (&it.0, query))).collect();
            let picked: Vec<_> = (0..3).map(|_| &some[dice.up_to(some.len())]).collect();
            for (nth, (says, query)) in picked.into_iter().enumerate() {
                let changes: Vec<Save> = (0..4).map(|_| Save("change", (0..1 + dice.up_to(3)).map(|_| (dice.odds(70), lists_fact(&mut dice, items))).collect())).collect();
                let mut clients = Vec::new();
                for apart in [false, true] {
                    ZZ_APART.store(apart, Relaxed);
                    let (client, env) = site.mount_ahead(&format!("v{at}-{nth}-{apart}")).await?;
                    client.pull(Download::MinimalRanges).perform(&env).await?;
                    let stack = client.stack().perform(&env).await?;
                    let live = stack.subscribe((*query).clone());
                    clients.push((apart, client, env, stack, live));
                }
                for change in 0..=changes.len() {
                    if let Some(change) = change.checked_sub(1).map(|it| &changes[it]) {
                        change.perform(&mine, &own_env).await.context("change")?;
                        mine.sync(Download::MinimalRanges).perform(&own_env).await.context("sync of a change")?;
                    }
                    let mut said = Vec::new();
                    for (apart, client, env, stack, live) in &mut clients {
                        ZZ_APART.store(*apart, Relaxed);
                        let before = ZZ_TAKEN.load(Relaxed);
                        client.pull(Download::MinimalRanges).perform(env).await.context("pull")?;
                        simulation::lockstep(true);
                        stack.schedule_poll();
                        let polled = cost(async { Ok(stack.settle(env).await.map(|_| ())?) }).await;
                        simulation::lockstep(false);
                        live.poll();
                        let mut rows: Vec<String> = live.results().iter().map(|row| format!("{row:?}").split("key: ").next().unwrap_or_default().to_string()).collect();
                        rows.sort();
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        let anew = asked(stack, env, query).await?;
                        if anew != rows { println!("STALE seed {seed} {at} {says} apart {apart} change {change} live {} anew {} | HEAD {:?} | {}", rows.len(), anew.len(), it.fields, it.says) }
                        said.push((polled?.1.0, rows, ZZ_TAKEN.load(Relaxed) > before));
                    }
                    println!("POLL seed {seed} {at} {says} change {} taken {} once {} apart {} {}", change.min(1), said[0].2, said[0].0, said[1].0, if said[0].1 == said[1].1 { "" } else { "OTHER ROWS" });
                }
            }
        }
        for (nth, (says, query)) in queries.iter().enumerate() {
            let before = ZZ_TAKEN.load(Relaxed);
            let mut both = Vec::new();
            for apart in [false, true] {
                ZZ_APART.store(apart, Relaxed);
                both.push(listed(&mine, &own_env, query).await.unwrap_or_else(|error| vec![format!("ERROR {error:#}")]));
            }
            let taken = ZZ_TAKEN.load(Relaxed) > before;
            found[0] += 1;
            if !taken { continue }
            found[1] += 1;
            found[2] += both[0].len() as u64;
            if both[0] != both[1] {
                found[3] += 1;
                let gone: Vec<_> = both[1].iter().filter(|it| !both[0].contains(it)).take(3).collect();
                let new: Vec<_> = both[0].iter().filter(|it| !both[1].contains(it)).take(3).collect();
                println!("DIFFER seed {seed} {at} {says} | {} rows, apart {} | only once {new:?} | only apart {gone:?} | HEAD {:?} | {}", both[0].len(), both[1].len(), it.fields, it.says);
            }
            if both[0].windows(2).any(|it| it[0] == it[1]) { found[4] += 1 }
            if cold {
                let mut costs = Vec::new();
                for unshaped in [false, true] {
                    for apart in [false, true] {
                        ZZ_APART.store(apart, Relaxed);
                        simulation::lockstep(true);
                        let (client, env) = match unshaped { true => site.mount(&format!("c{at}-{nth}-{unshaped}-{apart}")).await?, false => site.mount_ahead(&format!("c{at}-{nth}-{unshaped}-{apart}")).await? };
                        client.pull(Download::MinimalRanges).perform(&env).await?;
                        let stack = client.stack().perform(&env).await?;
                        let (rows, spent) = cost(async { listed(&stack, &env, query).await }).await?;
                        simulation::lockstep(false);
                        if rows != both[usize::from(apart)] { println!("COLD OTHER seed {seed} {at} {says}") }
                        costs.push(spent);
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                }
                found[5] += 1;
                for (ahead, pair) in costs.chunks(2).enumerate() {
                    let (once, apart) = (&pair[0], &pair[1]);
                    println!("TRIPS seed {seed} {at} {says} rows {} {} items {items} once {} {} {} apart {} {} {}", both[0].len(), ["ahead", "plain"][ahead], once.0, once.1, once.2, apart.0, apart.1, apart.2);
                    if once.0 > apart.0 { found[6] += 1; println!("LONGER seed {seed} {at} {says} rows {} {} once {} {} apart {} {} | HEAD {:?} | {}", both[0].len(), ["ahead", "plain"][ahead], once.0, once.1, apart.0, apart.1, it.fields, it.says) }
                    if once.0 < apart.0 { found[7] += 1 }
                }
            }
        }
    }
    ZZ_APART.store(false, Relaxed);
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok(found)
}

#[test]
fn zz_lists() -> Result<()> {
    dialog_query::ZZ_OLDEST.store(std::env::var("ZZ_WRONG").is_ok(), std::sync::atomic::Ordering::Relaxed);
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    let first = get("ZZ_FIRST", 0);
    let mut all = [0; 8];
    for seed in first..first + get("ZZ_COUNT", 1) {
        match tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build()?.block_on(lists(seed, get("ZZ_ITEMS", 4) as usize, get("ZZ_FACTS", 80) as usize)) {
            Ok(it) => (0..8).for_each(|at| all[at] += it[at]),
            Err(error) => println!("FAILED seed {seed} {error:#}"),
        }
    }
    println!("LISTS [queries, taken, rows, other rows, a row twice, cold, longer, shorter] {all:?}");
    Ok(())
}

// The hand-made cases of the above. First, which key of an item is kept, where the
// newest fact is one that goes with a key. Then the trips of the smallest list,
// by its size and by what is asked.

async fn plain_site() -> Result<Site> {
    Site::seed(&Scenario {
        kind: Kind::Join, entities: 1, commits: 1, members: 1, network: None, network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-writes-live"), seed: DEFAULT_SEED,
    }).await
}

fn smallest(fields: usize, key: bool, marked: bool) -> Result<(Json, DeductiveRule)> {
    let mut with = json!({});
    let mut terms = json!({ "this": var("this") });
    let mut head = json!({ "with": {} });
    for name in ["title", "note", "text"].into_iter().take(fields) {
        with[name] = json!({ "the": format!("it/{name}"), "as": "text:" });
        head["with"][name] = json!({ "the": format!("sm/{name}"), "as": "text:" });
        terms[name] = var(name);
    }
    if key { head["with"]["key"] = json!({ "the": "sm/key", "as": "text:", "cardinality": "many" }) }
    let mut when = vec![json!({
        "assert": { "with": { "log": { "the": { "domain": "hl.x", "keyed": "dictionary" }, "as": "entity:", "cardinality": "many" } } },
        "where": { "this": { "entity:": "holder:0" }, "log": { "the": var("key"), "is": var("this") } }
    }), json!({ "assert": { "with": with }, "where": terms })];
    if marked { when.push(json!({ "assert": { "with": { "is": { "the": "mark/key", "as": "text:" } } }, "where": { "this": var("mark"), "is": var("key") } })) }
    let rule = compiled(&json!({ "deduce": head, "when": when }))?;
    Ok((head, rule))
}

fn told_once(the: &'static str, of: &str, is: Value) -> Save {
    Save("one", vec![(true, Stored { the, of: of.into(), is, one: true, layer: None })])
}

#[test]
fn zz_lists_by_hand() -> Result<()> {
    use std::sync::atomic::Ordering::Relaxed;
    use dialog_query::{ZZ_APART, ZZ_TAKEN, ConceptQuery, Parameters, Term};
    let run = async {
        let _entropy = entropy::seed(DEFAULT_SEED);
        let text = |it: &str| Value::String(it.into());
        let item = || Value::Entity(node(1).parse().unwrap());
        let facts = [("mark/key", "mark:b".to_string(), text("k2")), ("hl.x/k1", "holder:0".into(), item()), ("it/title", node(1), text("t")), ("hl.x/k2", "holder:0".into(), item()), ("mark/key", "mark:a".into(), text("k1"))];
        for order in [[0, 1, 2, 3, 4], [4, 3, 2, 1, 0], [0, 1, 3, 4, 2], [1, 2, 3, 0, 4], [2, 0, 4, 1, 3], [0, 4, 2, 3, 1]] {
            let site = plain_site().await?;
            let stack = site.branch.stack().perform(&site.operator).await?;
            let (head, rule) = smallest(1, true, true)?;
            let pick = |the: &str, this: Json| compiled(&json!({ "deduce": { "with": { "is": { "the": the, "as": "text:" } } },
                "when": [{ "assert": head, "where": { "this": this, "title": var("title"), "key": var("is") } }, { "assert": "==", "where": { "this": var("this"), "is": if the == "pick/each" { var("this") } else { json!({ "entity:": "newest:one" }) } } }] }));
            let each = compiled(&json!({ "deduce": { "with": { "is": { "the": "pick/each", "as": "text:" } } }, "when": [{ "assert": head, "where": { "this": var("this"), "title": var("title"), "key": var("is") } }] }))?;
            for rule in [&rule, &each, &pick("pick/all", var("item"))?] { site.branch.transact(async |to| Ok::<_, CommitError>(to.assert(rule))).perform(&site.operator).await?; }
            for at in order { let (the, of, is) = facts[at].clone(); told_once(the, &of, is).perform(&stack, &site.operator).await?; }
            for the in ["pick/each", "pick/all"] {
                let read = json!({ "assert": { "with": { "is": { "the": the, "as": "text:" } } }, "where": { "this": var("x"), "is": var("v") } });
                let query = Err(PremiseQuery::new(premises(vec![read])?, ["v"])?);
                let before = ZZ_TAKEN.load(Relaxed);
                let mut both = Vec::new();
                for apart in [false, true] { ZZ_APART.store(apart, Relaxed); both.push(listed(&stack, &site.operator, &query).await?) }
                println!("KEPT order {order:?} {the} once {:?} apart {:?} taken {} {}", both[0], both[1], ZZ_TAKEN.load(Relaxed) - before, if both[0] == both[1] { "" } else { "OTHER" });
            }
            std::fs::remove_dir_all(&site.run_dir)?;
        }
        for size in [1, 3, 20, 200, 2000] {
            for (fields, key) in [(1, true), (2, false), (2, true), (3, false), (3, true)] {
                let site = plain_site().await?;
                let (head, rule) = smallest(fields, key, false)?;
                site.branch.transact(async |to| Ok::<_, CommitError>(to.assert(&rule))).perform(&site.operator).await?;
                let stack = site.branch.stack().perform(&site.operator).await?;
                let mut all = Vec::new();
                for at in 0..size {
                    for (the, is) in [("it/title", text(&format!("t{}", at % 7))), ("it/note", text(&format!("n{at:0>60}"))), ("it/text", text(&format!("x{at:0>90}")))] {
                        all.push((true, Stored { the, of: node(at), is, one: true, layer: None }));
                    }
                }
                Save("items", all).perform(&stack, &site.operator).await?;
                site.branch.transact(async |mut to| {
                    for at in 0..size {
                        to = to.assert(AttributeStatement { the: Relation::from(format!("hl.x/k{at:0>5}").parse::<CorpusRelation>().unwrap()), of: "holder:0".parse().unwrap(), is: Value::Entity(node(at).parse().unwrap()), cardinality: Some(Cardinality::One) });
                    }
                    Ok::<_, CommitError>(to)
                }).perform(&site.operator).await?;
                site.branch.push().perform(&site.operator).await?;
                for asks in ["all", "this", "title t0", "title none", "note", "key", "key none"] {
                    let mut terms = Parameters::new();
                    let names: Vec<String> = head["with"].as_object().unwrap().keys().cloned().collect();
                    terms.insert("this".into(), Term::var("this"));
                    for name in &names { terms.insert(name.clone(), Term::var(name.clone())); }
                    let mut set = |name: &str, is: String| names.iter().any(|it| it == name) && { terms.insert(name.into(), Term::constant(is)); true };
                    let does = match asks {
                        "all" => true,
                        "title t0" => set("title", "t0".into()),
                        "title none" => set("title", "zz".into()),
                        "note" => set("note", format!("n{:0>60}", size / 2)),
                        "key" => set("key", format!("k{:0>5}", size / 2)),
                        "key none" => set("key", "k9x".into()),
                        _ => { terms.insert("this".into(), Term::constant(node(size / 2).parse::<Entity>()?)); true }
                    };
                    if !does { continue }
                    let query = Ok((ConceptQuery { predicate: serde_json::from_value(head.clone())?, terms }, names));
                    let mut said = String::new();
                    for unshaped in [false, true] {
                        let mut trips = Vec::new();
                        for apart in [false, true] {
                            ZZ_APART.store(apart, Relaxed);
                            simulation::lockstep(true);
                            let name = format!("s-{}-{unshaped}-{apart}", asks.replace(' ', "-"));
                            let (client, env) = match unshaped { true => site.mount(&name).await?, false => site.mount_ahead(&name).await? };
                            client.pull(Download::MinimalRanges).perform(&env).await?;
                            let stack = client.stack().perform(&env).await?;
                            let (rows, spent) = cost(async { listed(&stack, &env, &query).await }).await?;
                            simulation::lockstep(false);
                            trips.push((spent.0, spent.1, rows.len()));
                            tokio::time::sleep(Duration::from_secs(60)).await;
                        }
                        said += &format!(" {} once {:?} apart {:?} {}", ["ahead", "plain"][usize::from(unshaped)], trips[0], trips[1], match trips[0].0.cmp(&trips[1].0) { std::cmp::Ordering::Greater => "LONG", std::cmp::Ordering::Less => "short", _ => "" });
                    }
                    println!("SMALL {size} items {fields} fields key {key} asks {asks} |{said}");
                }
                std::fs::remove_dir_all(&site.run_dir)?;
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build()?.block_on(run)
}

/// Small bodies over a list, each with what it concludes.
fn bodies() -> Result<Vec<(&'static str, (Json, DeductiveRule))>> {
    let read = |the: &str, kind: &str, of: &str, is: &str| json!({ "assert": { "with": { "is": { "the": the, "as": kind } } }, "where": { "this": var(of), "is": var(is) } });
    let title = || read("it/title", "text:", "this", "title");
    let link = || [read("it/reply", "entity:", "this", "reply"), read("it/title", "text:", "reply", "name")];
    let near = json!({ "assert": { "with": { "a": { "the": "it/title", "as": "text:" }, "b": { "the": "it/note", "as": "text:", "optional": true } } }, "where": { "this": var("this"), "a": var("title"), "b": var("other") } });
    let mark = json!({ "assert": { "with": { "is": { "the": "it/title", "as": "text:", "cardinality": "many" } } }, "where": { "this": var("this"), "is": var("any") } });
    let mut all = Vec::new();
    for (says, held, more, fields) in [
        ("title-key", true, vec![title()], vec!["title", "key"]),
        ("title-of", false, vec![title()], vec!["title", "of"]),
        ("optional-beside", true, vec![near.clone()], vec!["title", "key"]),
        ("optional-beside-of", false, vec![near], vec!["title", "of"]),
        ("link-name", true, link().into(), vec!["reply", "name"]),
        ("link-name-key", true, link().into(), vec!["reply", "name", "key"]),
        ("name-key", true, link().into(), vec!["name", "key"]),
        ("title-link-name", true, [vec![title()], link().into()].concat(), vec!["title", "reply", "name"]),
        ("title-link-name-of", false, [vec![title()], link().into()].concat(), vec!["title", "reply", "name"]),
        ("title-many-beside", true, vec![title(), mark], vec!["title", "key"]),
    ] {
        let mut when = vec![json!({
            "assert": { "with": { "log": { "the": { "domain": "hl.x", "keyed": "dictionary" }, "as": "entity:", "cardinality": "many" } } },
            "where": { "this": if held { json!({ "entity:": "holder:0" }) } else { var("of") }, "log": { "the": var("key"), "is": var("this") } }
        })];
        when.extend(more);
        let mut head = json!({ "with": {} });
        for name in fields {
            head["with"][name] = json!({ "the": format!("sm/{name}"), "as": if matches!(name, "reply" | "of") { "entity:" } else { "text:" }, "cardinality": if matches!(name, "key" | "of") { "many" } else { "one" } });
        }
        let rule = compiled(&json!({ "deduce": head, "when": when }))?;
        all.push((says, (head, rule)));
    }
    Ok(all)
}

#[test]
fn zz_lists_bodies() -> Result<()> {
    use std::sync::atomic::Ordering::Relaxed;
    use dialog_query::{ZZ_APART, ConceptQuery, Parameters, Term};
    let run = async {
        let _entropy = entropy::seed(DEFAULT_SEED);
        let text = |it: &str| Value::String(it.into());
        for size in [1, 3, 8, 14, 20, 30, 45, 70, 100, 150, 200, 400, 800, 2000] {
            for (fields, key) in bodies()? {
                let site = plain_site().await?;
                let (head, rule) = key;
                site.branch.transact(async |to| Ok::<_, CommitError>(to.assert(&rule))).perform(&site.operator).await?;
                let stack = site.branch.stack().perform(&site.operator).await?;
                let mut all = Vec::new();
                let person = |at: usize| Value::Entity(node(size + at % 9).parse().unwrap());
                for at in 0..size {
                    for (the, is) in [("it/reply", person(at)), ("it/title", text(&format!("t{}", at % 7))), ("it/note", text(&format!("n{at:0>60}"))), ("it/text", text(&format!("x{at:0>90}")))] {
                        all.push((true, Stored { the, of: node(at), is, one: true, layer: None }));
                    }
                }
                for at in size..size + 9 { all.push((true, Stored { the: "it/title", of: node(at), is: text(&format!("t{}", at % 7)), one: true, layer: None })) }
                Save("items", all).perform(&stack, &site.operator).await?;
                site.branch.transact(async |mut to| {
                    for at in 0..size {
                        to = to.assert(AttributeStatement { the: Relation::from(format!("hl.x/k{at:0>5}").parse::<CorpusRelation>().unwrap()), of: "holder:0".parse().unwrap(), is: Value::Entity(node(at).parse().unwrap()), cardinality: Some(Cardinality::One) });
                    }
                    Ok::<_, CommitError>(to)
                }).perform(&site.operator).await?;
                site.branch.push().perform(&site.operator).await?;
                for asks in ["all", "this", "title t0", "name", "key"] {
                    let mut terms = Parameters::new();
                    let names: Vec<String> = head["with"].as_object().unwrap().keys().cloned().collect();
                    terms.insert("this".into(), Term::var("this"));
                    for name in &names { terms.insert(name.clone(), Term::var(name.clone())); }
                    let mut set = |name: &str, is: String| names.iter().any(|it| it == name) && { terms.insert(name.into(), Term::constant(is)); true };
                    let does = match asks {
                        "all" => true,
                        "title t0" => set("title", "t0".into()),
                        "name" => set("name", "t1".into()),
                        "note" => set("note", format!("n{:0>60}", size / 2)),
                        "key" => set("key", format!("k{:0>5}", size / 2)),
                        "key none" => set("key", "k9x".into()),
                        _ => { terms.insert("this".into(), Term::constant(node(size / 2).parse::<Entity>()?)); true }
                    };
                    if !does { continue }
                    let query = Ok((ConceptQuery { predicate: serde_json::from_value(head.clone())?, terms }, names));
                    let mut said = String::new();
                    for unshaped in [false, true] {
                        let mut trips = Vec::new();
                        for apart in [false, true] {
                            ZZ_APART.store(apart, Relaxed);
                            simulation::lockstep(true);
                            let name = format!("s-{}-{unshaped}-{apart}", asks.replace(' ', "-"));
                            let (client, env) = match unshaped { true => site.mount(&name).await?, false => site.mount_ahead(&name).await? };
                            client.pull(Download::MinimalRanges).perform(&env).await?;
                            let stack = client.stack().perform(&env).await?;
                            let (rows, spent) = cost(async { listed(&stack, &env, &query).await }).await?;
                            simulation::lockstep(false);
                            trips.push((spent.0, spent.1, rows.len()));
                            tokio::time::sleep(Duration::from_secs(60)).await;
                        }
                        said += &format!(" {} once {:?} apart {:?} {}", ["ahead", "plain"][usize::from(unshaped)], trips[0], trips[1], match trips[0].0.cmp(&trips[1].0) { std::cmp::Ordering::Greater => "LONG", std::cmp::Ordering::Less => "short", _ => "" });
                    }
                    println!("BODY {size} items {fields} asks {asks} |{said}");
                }
                std::fs::remove_dir_all(&site.run_dir)?;
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build()?.block_on(run)
}
