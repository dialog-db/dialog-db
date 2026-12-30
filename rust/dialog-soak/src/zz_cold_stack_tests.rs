//! Random reads by a cold replica of a stack: a primary and two durable
//! layers, plain facts and rules, the reads naming a layer or none. Prints the
//! rows, round trips, requests and bytes of each, twice over: the first read a
//! replica makes, and another on the same replica. Two commits are compared by
//! running it on both, and `scripts/cold-stack/compare.py BEFORE AFTER` over the outputs.
//!
//! Put this in `rust/dialog-soak/src/` as `zz_cold_stack_tests.rs`, with
//! `#[cfg(test)] mod zz_cold_stack_tests;` in `lib.rs`. Then, on each commit:
//!
//! ```sh
//! ZZ_FIRST=0 ZZ_COUNT=30 ZZ_ITEMS=3000 RUST_MIN_STACK=67108864 \
//!   cargo test -p dialog-soak --lib zz_cold_stack -- --nocapture > OUT
//! ```
//!
//! `ZZ_ITEMS`: how many things. A few hundred arrive whole with the pull and
//! say nothing. `ZZ_SHOW=1` prints the rules. `ZZ_WRITTEN=FILE` runs written
//! rules and reads in place of random ones.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};

use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

struct Dice(u64);
impl Dice {
    fn up_to(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
    fn odds(&mut self, percent: usize) -> bool {
        self.up_to(100) < percent
    }
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}
fn node(at: usize) -> String {
    format!("node:{:0>40}", (at * 7919) % 100_003)
}
fn var_name(term: &Json) -> Option<String> {
    Some(term.get("?")?.get("name")?.as_str()?.to_string())
}

/// A body: reads joined on what those before them bind. `links` binds things.
fn body(dice: &mut Dice, items: usize, first: Json, derived: usize) -> (Vec<Json>, Vec<String>) {
    let mut things = vec![first];
    let mut premises = Vec::new();
    let mut names: Vec<String> = Vec::new();
    for at in 0..1 + dice.up_to(4) {
        let of = things[dice.up_to(things.len())].clone();
        let which = dice.up_to(4 + derived.min(2));
        let the = match which {
            0 | 1 => format!("g/link{which}"),
            2 => "g/text".into(),
            3 => "g/kind".into(),
            _ => format!("g/derived{}", dice.up_to(derived)),
        };
        let links = which != 2 && which != 3;
        let new = format!("v{at}");
        let mut is = var(&new);
        if which == 3 && dice.odds(50) {
            is = json!(format!("kind{}", dice.up_to(5)));
        } else if links && things.len() > 1 && dice.odds(15) {
            is = things[dice.up_to(things.len())].clone();
        } else if links && dice.odds(10) {
            is = json!({ "entity:": node(dice.up_to(items)) });
        }
        if links && var_name(&is).as_deref() == Some(new.as_str()) {
            things.push(is.clone());
        }
        let mut premise = json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": of, "is": is }
        });
        match dice.up_to(20) {
            0..7 => {}
            7..16 => premise["where"]["in"] = json!({ "entity:": "memory:" }),
            16..19 => premise["where"]["in"] = json!({ "entity:": "memory:far" }),
            _ => premise["where"]["in"] = var("at"),
        }
        for term in ["of", "is", "in"] {
            if let Some(name) = premise["where"].get(term).and_then(var_name)
                && !names.contains(&name)
            {
                names.push(name);
            }
        }
        premises.push(premise);
    }
    (premises, names)
}

fn rules(dice: &mut Dice, items: usize) -> Vec<DeductiveRule> {
    let mut rules = Vec::new();
    for at in 0..5 {
        for _ in 0..1 + dice.up_to(2) {
            for _ in 0..50 {
                let (when, names) = body(dice, items, var("this"), at + 1);
                // The head's value is a thing the body binds.
                let when = Json::from(when).to_string();
                let bound: Vec<_> = names
                    .iter()
                    .filter(|name| {
                        name.as_str() != "this"
                            && name.as_str() != "at"
                            && when.contains(&format!("\"of\":{}", var(name)))
                    })
                    .collect();
                let Some(value) = bound.first() else { continue };
                let when = when.replace(&format!("\"name\":\"{value}\""), "\"name\":\"to\"");
                let read = serde_json::from_value::<DeductiveRuleDescriptor>(json!({
                    "deduce": { "with": { "to": { "the": format!("g/derived{at}"), "as": "entity:", "cardinality": "many" } } },
                    "when": serde_json::from_str::<Json>(&when).unwrap()
                }));
                if let Ok(rule) = read
                    .map_err(anyhow::Error::from)
                    .and_then(|rule| Ok(rule.compile()?))
                {
                    rules.push(rule);
                    break;
                }
            }
        }
    }
    rules
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

async fn seeded(dice: &mut Dice, items: usize) -> Result<(Site, usize)> {
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-zz-cold-stack"),
        seed: DEFAULT_SEED,
    };
    let site = Site::seed(&scenario).await?;
    let names: Vec<Entity> = vec!["memory:far".parse()?, "memory:near".parse()?];
    let written = written()?;
    let rules = match &written {
        Some(it) => it["rules"]
            .as_array()
            .context("rules")?
            .iter()
            .map(|it| Ok(serde_json::from_value::<DeductiveRuleDescriptor>(it.clone())?.compile()?))
            .collect::<Result<Vec<_>>>()?,
        None => rules(dice, items),
    };
    site.branch
        .transact(async |mut to| {
            for name in &names {
                to = to.assert(LayerDeclaration::new(name.clone(), LayerType::Branch));
            }
            for rule in &rules {
                to = to.assert(rule);
            }
            Ok::<_, CommitError>(to)
        })
        .perform(&site.operator)
        .await?;
    if std::env::var("ZZ_SHOW").is_ok() {
        for rule in &rules {
            println!("RULE {}", serde_json::to_string(&rule.descriptor())?);
        }
    }
    let stack = site.branch.stack().perform(&site.operator).await?;
    // How much of the facts the layers hold: from a few to most of them.
    let apart = [2, 20, 60][dice.up_to(3)];
    let mut to = stack.transaction();
    for at in 0..items {
        let of = node(at);
        let mut facts = vec![
            fact("g/text", &of, Value::String(format!("{at:0>200}")))?,
            fact("g/kind", &of, Value::String(format!("kind{}", at % 5)))?,
        ];
        for link in 0..2 {
            let target = node(dice.up_to(items)).parse()?;
            facts.push(fact(&format!("g/link{link}"), &of, Value::Entity(target))?);
        }
        for fact in facts {
            to = match dice.odds(apart) {
                true => to.assert(fact.at(names[usize::from(dice.odds(30))].clone())),
                false => to.assert(fact),
            };
        }
    }
    to.commit().publish().perform(&site.operator).await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("pushed")?;
    Ok((site, rules.len()))
}

/// `ZZ_WRITTEN=FILE`: a program in place of random ones, its rules and reads:
/// `{"rules": [..], "reads": [[premise, ..], ..]}`.
fn written() -> Result<Option<Json>> {
    let Ok(at) = std::env::var("ZZ_WRITTEN") else {
        return Ok(None);
    };
    Ok(Some(serde_json::from_str(&std::fs::read_to_string(at)?)?))
}

type Cost = (usize, u64, u64, u64);

/// What each of `queries` costs, one after the other, on one fresh replica.
async fn read(site: &Site, name: &str, queries: [&PremiseQuery; 2]) -> Result<Vec<Cost>> {
    simulation::lockstep(true);
    simulation::reset_tally();
    let (client, operator) = site.mount(name).await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    let mut costs = Vec::new();
    for query in queries {
        let mut phases = Vec::new();
        let rows: Result<Vec<PremiseRow>> = measured("read", &mut phases, async {
            Ok(stack
                .query()
                .select(query.clone())
                .perform(&operator)
                .try_vec()
                .await?)
        })
        .await;
        let rows = match rows {
            Ok(rows) => rows.len(),
            Err(error) => {
                println!(
                    "ERROR {name} {}",
                    error.to_string().chars().take(200).collect::<String>()
                );
                usize::MAX
            }
        };
        let phase = phases.pop().context("measured")?;
        costs.push((
            rows,
            phase.round_trips.unwrap_or(0),
            phase.traffic.requests,
            phase.traffic.bytes,
        ));
    }
    simulation::lockstep(false);
    Ok(costs)
}

async fn one(seed: u64, items: usize, unshaped: bool) -> Result<()> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let mut dice = Dice(seed.wrapping_mul(0x1234_5678_9abc_def1));
    let (mut site, rules) = seeded(&mut dice, items).await?;
    site.unshaped = unshaped;
    if let Some(it) = written()? {
        for (at, premises) in it["reads"].as_array().context("reads")?.iter().enumerate() {
            let premises = premises.as_array().context("premises")?;
            let name = premises[0]["where"]
                .as_object()
                .context("where")?
                .values()
                .find_map(var_name)
                .context("a variable")?;
            let premises = premises
                .iter()
                .map(|it| {
                    Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                        it.clone(),
                    )?))
                })
                .collect::<Result<Vec<_>>>()?;
            let query = PremiseQuery::new(premises, [name.as_str()])?;
            let costs = read(&site, &format!("r{at}"), [&query, &query]).await?;
            println!(
                "ZZ seed {seed} q{at}.0 ahead {} | {:?} | written",
                !unshaped, costs[0]
            );
        }
        std::fs::remove_dir_all(&site.run_dir)?;
        return Ok(());
    }
    for at in 0..8 {
        let mut some = Vec::new();
        while some.len() < 2 {
            let first = match dice.odds(50) {
                true => json!({ "entity:": node(dice.up_to(items)) }),
                false => var("x"),
            };
            let (premises, names) = body(&mut dice, items, first, 5);
            if names.is_empty() {
                continue;
            }
            let text = Json::from(premises.clone()).to_string();
            let Ok(premises) = premises
                .into_iter()
                .map(|it| Ok(Premise::Assert(serde_json::from_value::<Proposition>(it)?)))
                .collect::<Result<Vec<_>>>()
            else {
                continue;
            };
            let names: Vec<&str> = names.iter().map(String::as_str).collect();
            let Ok(names) = <[&str; 1]>::try_from(&names[..1]) else {
                continue;
            };
            some.push((PremiseQuery::new(premises, names)?, text));
        }
        let queries = [&some[0].0, &some[1].0];
        let costs = read(&site, &format!("r{at}"), queries).await?;
        for nth in 0..2 {
            println!(
                "ZZ seed {seed} q{at}.{nth} ahead {} rules {rules} | {:?} | {}",
                !unshaped, costs[nth], some[nth].1
            );
        }
    }
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok(())
}

#[test]
fn zz_cold_stack() -> Result<()> {
    let get = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|it| it.parse().ok())
            .unwrap_or(or)
    };
    let items = get("ZZ_ITEMS", 300) as usize;
    let first = get("ZZ_FIRST", 0);
    for seed in first..first + get("ZZ_COUNT", 1) {
        for unshaped in [false, true] {
            if unshaped && get("ZZ_ONLY_AHEAD", 0) == 1 {
                continue;
            }
            let done = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()?
                .block_on(one(seed, items, unshaped));
            if let Err(error) = done {
                println!("ZZ FAILED seed {seed} {error:#}");
            }
        }
    }
    Ok(())
}
