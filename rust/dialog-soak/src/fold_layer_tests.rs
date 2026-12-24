//! What a fold costs a cold replica (#1261): read naming no layer or read
//! within one, the round trips and requests of the fold that names the
//! layer itself.

// One writer commits here, so no commit loses its branch's race.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeStatement, Cardinality, Premise, Proposition, Relation};
use dialog_remote_fs::simulation;
use dialog_repository::{Download, LayerDeclaration, LayerType, session_layer};
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

/// How many entities hold values, enough for their part of the index to
/// span leaves.
const ENTITIES: usize = 300;

/// The durable layer beside the primary.
const DURABLE: &str = "memory:a";

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn memory() -> Json {
    json!({ "entity:": "memory:" })
}

/// A read of `the`, in the layer `within` says or naming none.
fn read(the: &str, value: &str, cardinality: &str, within: Option<Json>) -> Json {
    let mut read = json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": var("e"), "is": var(value) }
    });
    if let Some(layer) = within {
        read["where"]["in"] = layer;
    }
    read
}

/// The rules counting `k/tag` of an entity into `<name>/count`, reading the
/// tags in the layer `within` says, and copying that count into
/// `<name>/copy`, naming no layer.
fn rules(name: &str, within: Option<Json>) -> Result<[DeduceDescriptor; 2]> {
    let head = |the: String, is: &str| json!({ "attribute": { "the": the, "cardinality": "one" }, "of": var("e"), "is": var(is) });
    let mut counted = head(format!("{name}/count"), "v");
    counted["fold"] = json!({ "apply": "count" });
    let count = json!({
        "deduce": [counted],
        "when": [read("k/tag", "v", "many", within)],
    });
    let copy = json!({
        "deduce": [head(format!("{name}/copy"), "n")],
        "when": [read(&format!("{name}/count"), "n", "one", None)],
    });
    Ok([
        serde_json::from_value(count)?,
        serde_json::from_value(copy)?,
    ])
}

/// What a cold replica's read of a count costs where the tags lie in the
/// primary, a durable layer and the session, in each way of naming a
/// layer: the read, its rows, its round trips and its requests.
async fn read_layers(phases: &mut Vec<PhaseReport>) -> Result<Vec<(String, usize, u64, u64)>> {
    let site = Site::seed(&scenario()).await?;
    site.branch
        .transaction()
        .assert(LayerDeclaration::new(DURABLE.parse()?, LayerType::Branch))
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    let stack = site.branch.stack().perform(&site.operator).await?;
    let mut transaction = stack.transaction();
    for rule in rules("open", None)?
        .into_iter()
        .chain(rules("every", Some(json!({ "?": {} })))?)
    {
        transaction = transaction.assert(rule.compile()?);
    }
    for at in 0..ENTITIES {
        for value in 0..3 {
            transaction = transaction.assert(tag(at, value)?);
        }
        for value in 2..4 {
            transaction = transaction.assert(tag(at, value)?.at(DURABLE.parse()?));
        }
    }
    transaction
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    stack
        .sync(Download::MinimalRanges)
        .perform(&site.operator)
        .await?;

    let mut costs = Vec::new();
    for the in ["count", "copy"] {
        for (at, (rule, within)) in [
            ("every", None),
            ("open", None),
            ("open", Some(memory())),
            ("open", Some(json!({ "entity:": DURABLE }))),
            ("open", Some(json!({ "entity:": "session:" }))),
            ("open", Some(var("layer"))),
            ("open", Some(json!({ "?": {} }))),
        ]
        .into_iter()
        .enumerate()
        {
            let (client, operator) = site.mount(&format!("layers-{the}-{at}")).await?;
            client
                .pull(Download::MinimalRanges)
                .perform(&operator)
                .await?;
            let stack = client.stack().perform(&operator).await?;
            let mut transaction = stack.transaction();
            for at in 0..ENTITIES {
                transaction = transaction.assert(tag(at, 9)?.at(session_layer()));
            }
            transaction.commit().publish().perform(&operator).await?;
            let said = format!("{rule}/{the} {within:?}");
            let query = query(&format!("{rule}/{the}"), within)?;
            let rows = measured("read", phases, async {
                Ok(stack
                    .query()
                    .select(query)
                    .perform(&operator)
                    .try_vec()
                    .await?)
            })
            .await?;
            let phase = phases.pop().context("the read is measured")?;
            let trips = phase.round_trips.context("the read counts its chain")?;
            println!(
                "COST {said}: {} rows, {trips} trips, {} requests",
                rows.len(),
                phase.traffic.requests
            );
            costs.push((said, rows.len(), trips, phase.traffic.requests));
        }
    }
    std::fs::remove_dir_all(&site.run_dir)?;
    Ok(costs)
}

fn scenario() -> Scenario {
    Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-fold-layer"),
        seed: DEFAULT_SEED,
    }
}

/// The tag numbered `value` of the entity numbered `at`.
fn tag(at: usize, value: usize) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from("k/tag".parse::<CorpusRelation>()?),
        of: format!("item:{at:05}").parse()?,
        is: Value::String(format!("{value}{at:x>200}")),
        cardinality: Some(Cardinality::Many),
    })
}

/// A select of the counts `the` holds, in the layer `within` says.
fn query(the: &str, within: Option<Json>) -> Result<PremiseQuery> {
    let premise = serde_json::from_value::<Proposition>(read(the, "n", "one", within))?;
    Ok(PremiseQuery::new(
        vec![Premise::Assert(premise)],
        ["e", "n"],
    )?)
}

/// One test, since the requests are counted for the whole process.
#[tokio::test(start_paused = true)]
async fn it_folds_within_a_layer_for_the_trips_of_a_fold_naming_it() -> Result<()> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let site = Site::seed(&scenario()).await?;
    let mut transaction = site.branch.transaction();
    for rule in [rules("open", None)?, rules("named", Some(memory()))?]
        .into_iter()
        .flatten()
    {
        transaction = transaction.assert(rule.compile()?);
    }
    for at in 0..ENTITIES {
        for value in 0..3 {
            transaction = transaction.assert(tag(at, value)?);
        }
    }
    transaction
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    site.branch
        .push()
        .perform(&site.operator)
        .await?
        .context("the values are pushed")?;

    simulation::lockstep(true);
    simulation::reset_tally();
    let mut phases = Vec::new();
    let mut costs = Vec::new();
    for the in ["count", "copy"] {
        for (at, (rule, within)) in [
            ("named", None),
            ("open", None),
            ("open", Some(memory())),
            ("open", Some(var("layer"))),
        ]
        .into_iter()
        .enumerate()
        {
            let (client, operator) = site.mount(&format!("{the}-{at}")).await?;
            client
                .pull(Download::MinimalRanges)
                .perform(&operator)
                .await?;
            let query = query(&format!("{rule}/{the}"), within)?;
            let rows = measured("read", &mut phases, async {
                Ok(client
                    .query()
                    .select(query)
                    .perform(&operator)
                    .try_vec()
                    .await?)
            })
            .await?;
            let phase = phases.pop().context("the read is measured")?;
            let trips = phase.round_trips.context("the read counts its chain")?;
            println!(
                "COST {the} {at}: {} rows, {trips} trips, {} requests",
                rows.len(),
                phase.traffic.requests
            );
            costs.push((the, at, rows.len(), trips, phase.traffic.requests));
        }
    }
    let layered = read_layers(&mut phases).await?;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;

    for reads in costs.chunks(4) {
        let (.., trips, requests) = reads[0];
        for read in reads {
            assert_eq!(read.2, ENTITIES, "a count for each entity: {costs:?}");
            assert!(read.3 <= trips, "no trip more: {costs:?}");
            assert!(read.4 <= requests, "no request more: {costs:?}");
        }
    }

    // Of the tags in three layers: the fold naming every layer first, then
    // the one naming none, read bare, in each layer, in a free one and
    // `:in _`.
    let rows = [1, 1, 1, 1, 1, 3, 1].map(|layers| layers * ENTITIES);
    for reads in layered.chunks(rows.len()) {
        let every = &reads[0];
        for (read, rows) in reads.iter().zip(rows) {
            assert_eq!(read.1, rows, "a count a layer read: {layered:?}");
            assert!(read.2 <= every.2, "no trip more: {layered:?}");
            assert!(read.3 <= every.3, "no request more: {layered:?}");
        }
        for read in &reads[2..5] {
            assert!(read.3 < every.3, "one layer's tags alone: {layered:?}");
        }
    }
    Ok(())
}
