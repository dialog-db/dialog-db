//! What a read of a stack waits for where a peer wrote into several of its
//! layers since the last one: each layer lacks a leaf, in the middle of what
//! is held.
// Seeds with the one-shot `.commit().publish().perform(..)`, as the
// scenarios do.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, AttributeStatement, Cardinality, Relation, Term};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use tokio::runtime::Builder;

use crate::scenario::{DEFAULT_SEED, Kind, Scenario, Site, measured};

fn note_relation() -> Result<Relation> {
    Ok(Relation::from("doc/note".parse::<CorpusRelation>()?))
}

/// The note of the document `at`, as `writer` writes it.
fn note(at: usize, writer: &str) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: note_relation()?,
        of: format!("doc:{at:05}").parse()?,
        is: Value::String(format!("{writer}{at:0>200}")),
        cardinality: Some(Cardinality::One),
    })
}

/// The round trips and requests of reading every note of `layers` layers,
/// each with one on every one of `documents` documents, on a replica that
/// read them all before a peer wrote a run of notes anew in each layer, apart
/// from those of the others: enough of them to change leaves, which a few
/// that stay in the buffers near the root do not.
async fn read_again(documents: usize, layers: usize) -> Result<(u64, u64)> {
    let _entropy = entropy::seed(DEFAULT_SEED);
    let scenario = Scenario {
        kind: Kind::Join,
        entities: 1,
        commits: 1,
        members: 1,
        network: None,
        network_label: "none".into(),
        vault_dir: std::env::temp_dir().join("dialog-soak-updated-layers"),
        seed: DEFAULT_SEED,
    };
    let site = Site::seed(&scenario).await?;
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
    let writer = site.branch.stack().perform(&site.operator).await?;
    let mut transaction = writer.transaction();
    for name in &names {
        for at in 0..documents {
            transaction = transaction.assert(note(at, "first")?.at(name.clone()));
        }
    }
    transaction
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    let push = site.branch.push().perform(&site.operator).await?;
    push.context("the notes are pushed")?;

    simulation::lockstep(true);
    let (client, operator) = site.mount("updated-layers").await?;
    client
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    let stack = client.stack().perform(&operator).await?;
    let notes = || -> Result<AttributeQuery> {
        let of = Term::<Entity>::var("d");
        let is = Term::<String>::var("n");
        Ok(AttributeQuery::from(
            Term::from(note_relation()?).of(of).is(is),
        ))
    };
    let session = stack.query();
    let first = session.select(notes()?).perform(&operator);
    assert!(first.try_vec().await?.len() >= documents);

    let mut transaction = writer.transaction();
    for (layer, name) in names.iter().enumerate() {
        let from = layer * documents / layers;
        for at in from..from + documents / layers / 2 {
            transaction = transaction.assert(note(at, "again")?.at(name.clone()));
        }
    }
    transaction
        .commit()
        .publish()
        .perform(&site.operator)
        .await?;
    let push = site.branch.push().perform(&site.operator).await?;
    push.context("the second notes are pushed")?;
    stack
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;

    simulation::reset_tally();
    let mut phases = Vec::new();
    let again = notes()?;
    let rows = measured("read", &mut phases, async {
        let read = session.select(again).perform(&operator);
        Ok(read.try_vec().await?)
    })
    .await?;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    let again = rows
        .iter()
        .filter(|claim| matches!(claim.is(), Value::String(text) if text.starts_with("again")));
    assert!(again.count() > 0, "the read answers what the peer wrote");
    let phase = phases.pop().context("the read is measured")?;
    let trips = phase.round_trips.context("the read counts its chain")?;
    Ok((trips, phase.traffic.requests))
}

/// However many layers lack leaves, the read waits as long as over one of
/// them, for an index and the leaves below it: while one layer is waited for,
/// the others are read on to what they lack.
#[test]
fn it_reads_every_layer_a_peer_wrote_into_in_the_trips_of_one() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    let mut took = Vec::new();
    for (documents, layers) in [(1000, 1), (1000, 3), (1000, 10), (4000, 3)] {
        let (trips, requests) = Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()?
            .block_on(read_again(documents, layers))?;
        took.push((documents, layers, trips, requests));
    }
    assert!(
        took.iter()
            .all(|(_, layers, trips, requests)| *trips == 2 && *requests >= *layers as u64),
        "documents, layers, round trips and requests: {took:?}"
    );
    Ok(())
}
