//! What an optional read in a layer another premise binds costs a cold
//! replica: `(?d doc/note (option ?n) :in ?l)` beside a title and
//! `(?d doc/shared* ?l)`, over documents spread across durable layers
//! (#1331).

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeStatement, Cardinality, Premise, Proposition, Relation};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use serde_json::{Value as Json, json};

use crate::report::PhaseReport;
use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, cardinality: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": var("d"), "is": var(is) }
    })
}

fn fact(the: &str, of: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: of.parse()?,
        is,
        cardinality: Some(Cardinality::Many),
    })
}

/// What reading `documents` documents over `layers` layers costs a fresh
/// client, the premises taken in `order`: the rows, and the phase. `every`
/// shares each document with every layer, and `pinned` reads the fifth of
/// them that is open, which the engine drives from that one scan.
async fn read_cold(
    documents: usize,
    layers: usize,
    order: [usize; 3],
    every: bool,
    pinned: bool,
    ahead: bool,
) -> Result<(usize, PhaseReport)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-optional-layer"),
        seed: DEFAULT_SEED,
    };
    let mut site = Site::seed(&scenario).await?;
    let names = (0..layers)
        .map(|at| Ok(format!("memory:l{at}").parse()?))
        .collect::<Result<Vec<Entity>>>()?;
    site.branch
        .transact(async |mut declared| {
            for name in &names {
                declared = declared.assert(LayerDeclaration::new(name.clone(), LayerType::Branch));
            }
            Ok::<_, CommitError>(declared)
        })
        .perform(&site.operator)
        .await?;
    let stack = site.branch.stack().perform(&site.operator).await?;
    let mut transaction = stack.transaction();
    for at in 0..documents {
        let document = format!("doc:{at:05}");
        let layer = &names[at % layers];
        transaction = transaction
            .assert(fact(
                "doc/title",
                &document,
                Value::String(format!("{at:0>200}")),
            )?)
            .assert(fact("doc/shared", &document, Value::Entity(layer.clone()))?)
            .assert(fact("doc/open", &document, Value::Boolean(at % 5 == 0))?);
        if every {
            for layer in &names {
                transaction = transaction.assert(fact(
                    "doc/shared",
                    &document,
                    Value::Entity(layer.clone()),
                )?);
            }
        }
        // Every other document holds a note in its layer, and one in
        // another where there is another.
        if at % 2 == 0 {
            let note = Value::String(format!("{at:x>200}"));
            transaction = transaction.assert(fact("doc/note", &document, note)?.at(layer.clone()));
        }
        if layers > 1 {
            let other = &names[(at + 1) % layers];
            let note = Value::String(format!("{at:y>200}"));
            transaction = transaction.assert(fact("doc/note", &document, note)?.at(other.clone()));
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
        .context("the documents are pushed")?;

    let mut note = read("doc/note", "one", "n");
    note["assert"]["optional"] = json!(true);
    note["where"]["in"] = var("l");
    let premises = [
        read("doc/title", "one", "t"),
        read("doc/shared", "many", "l"),
        note,
    ];
    let mut open = read("doc/open", "one", "o");
    open["where"]["is"] = json!(true);
    let filter = pinned.then_some(3);
    let premises = [premises.as_slice(), &[open]].concat();
    let premises = order
        .iter()
        .chain(&filter)
        .map(|at| {
            Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                premises[*at].clone(),
            )?))
        })
        .collect::<Result<Vec<_>>>()?;
    let query = PremiseQuery::new(premises, ["d", "t", "l", "n"])?;

    // The reader fetches ahead of what it asks for, or nothing.
    site.unshaped = !ahead;
    simulation::lockstep(true);
    simulation::reset_tally();
    let (client, operator) = site.mount("optional-layer").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    let mut phases = Vec::new();
    let rows: Result<Vec<PremiseRow>> = measured("read", &mut phases, async {
        Ok(stack
            .query()
            .select(query)
            .perform(&operator)
            .try_vec()
            .await?)
    })
    .await;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    let phase = phases.pop();
    let rows = rows?;
    Ok((rows.len(), phase.context("the read is measured")?))
}

/// The rows, the round trips and the requests of [`read_cold`], on tokio's
/// paused clock as the soak binary runs.
fn cost(
    documents: usize,
    layers: usize,
    order: [usize; 3],
    every: bool,
    pinned: bool,
    ahead: bool,
) -> Result<(usize, u64, u64)> {
    let (rows, phase) = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?
        .block_on(read_cold(documents, layers, order, every, pinned, ahead))?;
    let trips = phase.round_trips.context("the read counts its chain")?;
    Ok((rows, trips, phase.traffic.requests))
}

/// Every document keeps a row for each layer it is shared with, in every
/// order of the premises and at one cost: the read merges its three ranges,
/// and takes the note of a row's layer from the range, so a thousand rows
/// ask for the ranges and what the first rows look up. A read one scan drives
/// probes the note of each row, and keeps the row where its layer holds none.
///
/// The requests are counted for the whole process, so it takes its turn with
/// the other tests that count them.
///
/// Before #1331 the same reads, at the same cost, gave the half of the rows
/// whose layer holds a note, and failed over one layer.
#[test]
fn it_reads_an_optional_field_in_a_bound_layer_for_the_cost_of_its_ranges() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    // Of 1,000 documents: the layers, whether each document is shared with
    // every one, whether one scan drives the read, whether the reader fetches
    // ahead, and the round trips and requests it takes. A smaller tree
    // arrives whole with the pull, and says nothing of the cost.
    //
    // Before #1318 these reads took 6, 16, 11, 11, 22 and 25 round trips on
    // demand, and 5, 4, 9, 9, 7 and 7 fetching ahead, and one request less in
    // each shape: 10 for 11 in the first, and so on. That request goes out
    // beside others, and waits for nothing.
    //
    // Before #2730 a read no one scan drives took 4, 5 and 5 round trips on
    // demand, and 2, 3 and 3 fetching ahead, with 11, 23 and 25 requests
    // either way. It looks up its first rows while the ranges are estimated,
    // which saves a round trip in all but the fourth, and a merge has no use
    // for what it found: up to 5 requests here, and up to 6 of 2,000 and of
    // 6,000 documents.
    for (layers, every, pinned, ahead, most) in [
        (1, false, false, false, (3, 13)),
        (1, false, true, false, (5, 17)),
        (3, false, false, false, (4, 26)),
        (3, true, false, false, (4, 28)),
        (3, false, true, false, (5, 23)),
        (3, true, true, false, (7, 26)),
        (1, false, false, true, (2, 16)),
        (1, false, true, true, (2, 17)),
        (3, false, false, true, (2, 27)),
        (3, true, false, true, (2, 30)),
        (3, false, true, true, (3, 23)),
        (3, true, true, true, (3, 26)),
    ] {
        let documents = if pinned { 200 } else { 1000 };
        let rows = documents * if every { layers } else { 1 };
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let (found, trips, requests) = cost(1000, layers, order, every, pinned, ahead)?;
            let read = format!(
                "{layers} layers, every {every}, pinned {pinned}, ahead {ahead}, {order:?}"
            );
            assert_eq!(found, rows, "{read}: every row is kept");
            assert!(trips <= most.0, "{read}: a chain of {trips}");
            assert!(requests <= most.1, "{read}: {requests} requests");
        }
    }
    Ok(())
}
