//! What a read of a stack waits for where a peer wrote into several of its
//! layers since the last one: each layer lacks a leaf, in the middle of what
//! is held.
// Seeds with the one-shot `.commit().publish().perform(..)`, as the
// scenarios do.
#![allow(deprecated)]

use std::time::Duration;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, AttributeStatement, Cardinality, Relation, Term};
use dialog_remote_fs::simulation;
use dialog_repository::{CommitError, Download, LayerDeclaration, LayerType};
use futures_util::{StreamExt as _, TryStreamExt as _};
use tokio::runtime::Builder;
use tokio::time::sleep;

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

/// Which notes of its layer a peer writes anew.
#[derive(Debug, Clone, Copy)]
enum Anew {
    /// The first ones of every layer.
    First,
    /// Those of a part of the documents, another part in each layer.
    Apart,
    /// Every twentieth, others in each layer.
    Spread,
}

impl Anew {
    /// Whether the note on the document `at` is written in the layer `layer`.
    fn writes(self, at: usize, layer: usize, documents: usize, layers: usize) -> bool {
        match self {
            Anew::First => at < documents / 5,
            Anew::Apart => {
                let from = layer * documents / layers;
                (from..from + documents / layers / 2).contains(&at)
            }
            Anew::Spread => at % 20 == layer,
        }
    }
}

/// The round trips and requests of reading the first `rows` notes of `layers` layers,
/// each with one on every one of `documents` documents, on a replica that
/// read them all before a peer wrote some `anew` in each layer: enough of them to change leaves, which a few
/// that stay in the buffers near the root do not.
async fn read_again(
    anew: Anew,
    documents: usize,
    layers: usize,
    rows: usize,
) -> Result<(u64, u64)> {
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
        for at in (0..documents).filter(|at| anew.writes(*at, layer, documents, layers)) {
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
    let answered = measured("read", &mut phases, async {
        let read = session.select(again).perform(&operator);
        Ok(read.take(rows).try_collect::<Vec<_>>().await?)
    })
    .await?;
    // The read is dropped, with what it read ahead: nothing goes on for it.
    measured("after", &mut phases, async {
        sleep(Duration::from_secs(60)).await;
        Ok(())
    })
    .await?;
    simulation::lockstep(false);
    std::fs::remove_dir_all(&site.run_dir)?;
    // A document may have a note in more than one layer.
    assert!(answered.len() >= rows.min(documents));
    let after = phases.pop().context("what follows it is measured")?;
    assert_eq!(after.traffic.requests, 0, "a dropped read asks for nothing");
    let phase = phases.pop().context("the read is measured")?;
    let trips = phase.round_trips.context("the read counts its chain")?;
    Ok((trips, phase.traffic.requests))
}

/// However many layers lack leaves, and wherever they lie, the read waits as
/// long as over one of them, for an index and the leaves below it: while one
/// layer is waited for, the others are read on to what they lack. A read that
/// stops after a few rows waits once, for one block of each layer.
#[test]
fn it_reads_every_layer_a_peer_wrote_into_in_the_trips_of_one() -> Result<()> {
    let _counting = crate::COUNTING.blocking_lock();
    let mut dearer = Vec::new();
    for anew in [Anew::First, Anew::Apart, Anew::Spread] {
        for (documents, layers, rows, most) in [
            (1000, 1, usize::MAX, (2, 4)),
            (1000, 3, usize::MAX, (2, 9)),
            (1000, 10, usize::MAX, (2, 23)),
            (4000, 3, usize::MAX, (2, 51)),
            (1000, 3, 50, (1, 3)),
            (1000, 10, 1, (1, 10)),
            (4000, 3, 500, (2, 51)),
        ] {
            let took = Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .build()?
                .block_on(read_again(anew, documents, layers, rows))?;
            if took.0 > most.0 || took.1 > most.1 {
                dearer.push((anew, documents, layers, rows, took, most));
            }
        }
    }
    assert!(
        dearer.is_empty(),
        "anew, documents, layers, rows, round trips and requests, the most allowed: {dearer:#?}"
    );
    Ok(())
}
