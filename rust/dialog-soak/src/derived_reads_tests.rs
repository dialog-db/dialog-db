//! What a cold read of a relation a rule derives waits for, over facts and
//! rules drawn at random (#1607). The two programs are the ones of a hundred
//! drawn that waited a round trip longer once a scan set out beside the
//! question whether a rule derives its relation, until the read that took its
//! place no longer asked again for the block the scan had asked for, nor
//! looked less far ahead for the rows the scan had held.
// Seeds with the one-shot `.commit().publish().perform(..)`, as the
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};
use tokio::runtime::Builder;

use crate::scenario::{Kind, Scenario, Site, measured};

/// The numbers a program is drawn by.
struct Draws(u64);

impl Draws {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xD1B5_4A32_D192_ED03)
    }

    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 20) % limit as u64) as usize
    }

    fn chance(&mut self, of_hundred: usize) -> bool {
        self.below(100) < of_hundred
    }
}

/// The relations of a program: the name, the cardinality, and whether its
/// values are entities.
const RELATIONS: [(&str, &str, bool); 8] = [
    ("r/a", "many", true),
    ("r/b", "many", true),
    ("r/c", "many", true),
    ("r/d", "one", true),
    ("r/f", "one", true),
    ("r/t", "one", false),
    ("r/u", "many", false),
    ("r/s", "one", false),
];

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The cardinality [`RELATIONS`] gives `the`.
fn cardinality(the: &str) -> &'static str {
    RELATIONS
        .iter()
        .find(|(name, ..)| *name == the)
        .map_or("one", |(_, cardinality, _)| *cardinality)
}

fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality(the) },
        "where": { "of": variable(of), "is": variable(is) }
    })
}

/// [`read`] in `layer`, any where it is `None`.
fn read_in(the: &str, of: &str, is: &str, layer: Option<&str>) -> Json {
    let mut read = read(the, of, is);
    read["where"]["in"] = layer.map_or(json!({ "?": {} }), variable);
    read
}

fn rule(the: &str, of: &str, is: &str, when: Vec<Json>) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": cardinality(the) },
            "of": variable(of),
            "is": variable(is)
        }],
        "when": when
    }))?;
    Ok(descriptor.compile()?)
}

/// The round trips and the requests of a cold read of `premises` on demand,
/// where `seed` drew the facts, the layers and the rules, and how many rows it
/// answers.
async fn read_cold(seed: u64, premises: Vec<Json>, names: &[&str]) -> Result<(u64, u64, usize)> {
    let mut draws = Draws::new(seed);
    let _entropy = entropy::seed(seed);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-derived-reads"),
        seed,
    };
    let mut site = Site::seed(&scenario).await?;
    let layers = (0..draws.below(4))
        .map(|at| Ok(format!("memory:l{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    let entities = [60, 250, 700][draws.below(3)];
    let mut rules = Vec::new();
    if draws.chance(45) {
        let when = vec![read("r/b", "x", "y"), read("r/c", "y", "z")];
        rules.push(rule("r/a", "x", "z", when)?);
    }
    if draws.chance(45) {
        rules.push(rule("r/d", "x", "y", vec![read("r/f", "x", "y")])?);
    }
    if draws.chance(45) {
        let when = vec![read("r/d", "x", "y"), read("r/s", "y", "n")];
        rules.push(rule("r/t", "x", "n", when)?);
    }
    anyhow::ensure!(!draws.chance(30), "neither program derives `r/b`");
    for at in 0..[0, 0, 300][draws.below(3)] {
        let when = vec![read("r/s", "d", "k")];
        rules.push(rule(&format!("other/r{at}"), "d", "k", when)?);
    }
    site.branch
        .transact(async |mut declared| {
            for layer in &layers {
                declared = declared.assert(LayerDeclaration::new(layer.clone(), LayerType::Branch));
            }
            for rule in &rules {
                declared = declared.assert(rule);
            }
            Ok::<_, CommitError>(declared)
        })
        .perform(&site.operator)
        .await?;
    let stack = site.branch.stack().perform(&site.operator).await?;
    for _ in 0..1 + draws.below(3) {
        let mut transaction = stack.transaction();
        for of in 0..entities {
            for (the, cardinality, links) in RELATIONS {
                if !draws.chance(45) {
                    continue;
                }
                let is = match links {
                    true => Value::Entity(format!("e:{:04}", draws.below(entities)).parse()?),
                    false => Value::String(format!("v{}{:0>90}", draws.below(9), "")),
                };
                let fact = AttributeStatement {
                    the: Relation::from(the.parse::<CorpusRelation>()?),
                    of: format!("e:{of:04}").parse()?,
                    is,
                    cardinality: Some(match cardinality {
                        "one" => Cardinality::One,
                        _ => Cardinality::Many,
                    }),
                };
                transaction = match !layers.is_empty() && draws.chance(50) {
                    true => {
                        let layer = layers[draws.below(layers.len())].clone();
                        transaction.assert(fact.at(layer))
                    }
                    false => transaction.assert(fact),
                };
            }
        }
        transaction
            .commit()
            .publish()
            .perform(&site.operator)
            .await?;
    }
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("the facts are pushed")?;

    let premises = premises
        .into_iter()
        .map(|premise| {
            Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?))
        })
        .collect::<Result<Vec<_>>>()?;
    let query = PremiseQuery::new(
        premises,
        names.iter().map(ToString::to_string).collect::<Vec<_>>(),
    )?;

    site.unshaped = true;
    simulation::lockstep(true);
    simulation::reset_tally();
    let (client, operator) = site.mount("derived-reads").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    let mut phases = Vec::new();
    let rows = measured("read", &mut phases, async {
        Ok(stack
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?
            .len())
    })
    .await?;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    let phase = phases.pop().context("the read is measured")?;
    let trips = phase.round_trips.context("the read counts its chain")?;
    Ok((trips, phase.traffic.requests, rows))
}

/// A relation some rule derives is read in fewer round trips than where its
/// scan waited to learn that, 11 and 9 for these two, and in as many requests:
/// every entity's over three layers beside 300 rules it does not concern, and
/// a join of four relations, two of them derived, over one.
#[test]
fn it_reads_a_derived_relation_in_fewer_trips_and_asks_for_no_block_twice() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    let every = vec![read("r/t", "x", "y1")];
    let join = vec![
        read_in("r/t", "x", "y1", None),
        read_in("r/s", "x", "y2", None),
        read("r/d", "x", "x"),
        read_in("r/f", "x", "y3", Some("l1")),
    ];
    for (seed, premises, names, most, rows) in [
        (41005, every, vec!["x", "y1"], (10, 43), 666),
        (40031, join, vec!["x", "y1", "y2", "l1", "y3"], (8, 38), 1),
    ] {
        let (trips, requests, found) = Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(read_cold(seed, premises, &names))?;
        assert_eq!(found, rows, "{seed}: the rows");
        assert!(
            trips <= most.0 && requests <= most.1,
            "{seed}: {trips} round trips and {requests} requests, at most {most:?}"
        );
    }
    Ok(())
}
