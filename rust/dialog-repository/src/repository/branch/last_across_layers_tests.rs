//! `last` is the order a single-valued read elects a claim by, so the two
//! answer one value where two layers each hold one that nothing succeeds
//! (#1275). The pairs are written each by one commit, over two session
//! layers and over two durable ones, on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, ensure};
use dialog_corpus::{Cardinality, Changes, Relation as CorpusRelation, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::{AttributeQuery, Fold, Premise, Relation, Term};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{LayerDeclaration, LayerType};

/// How many pairs of values: before, about half of them disagreed.
const PAIRS: usize = 24;

fn read(the: &CorpusRelation, cardinality: Cardinality) -> Result<PremiseQuery> {
    Ok(PremiseQuery::new(
        vec![Premise::from(AttributeQuery::new(
            Term::from(Relation::from(the.clone())),
            Term::var("e"),
            Term::var("v"),
            Term::blank(),
            Some(cardinality),
        ))],
        ["e", "v"],
    )?)
}

async fn scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    layers: [&str; 2],
    declared: bool,
) -> Result<()> {
    let the: CorpusRelation = "doc/tag".parse()?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    if declared {
        for layer in layers {
            branch
                .transaction()
                .assert(LayerDeclaration::new(layer.parse()?, LayerType::Branch))
                .commit()
                .publish()
                .perform(session)
                .await?;
        }
    }
    let stack = branch.stack().perform(session).await?;
    for at in 0..PAIRS {
        let mut changes = Changes::new();
        for (layer, letter) in layers.into_iter().zip(["p", "q"]) {
            changes.associate_in(
                layer.parse()?,
                the.clone(),
                format!("doc:{at}").parse()?,
                Value::String(format!("{letter}{at}")),
                Cardinality::Many,
            );
        }
        stack
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }

    let mut single: Vec<(Option<Value>, Option<Value>)> = stack
        .query()
        .select(read(&the, Cardinality::One)?)
        .perform(session)
        .try_vec()
        .await?
        .iter()
        .map(|row| (row.get("e").cloned(), row.get("v").cloned()))
        .collect();
    let last = Fold::new(
        read(&the, Cardinality::Many)?,
        read(&the, Cardinality::Many)?,
        Reduce::new(
            vec!["e".into()],
            vec![ReduceEntry::new("last", Aggregator::Last, Term::var("v"))],
        ),
    );
    let mut folded: Vec<(Option<Value>, Option<Value>)> = stack
        .query()
        .select(last)
        .perform(session)
        .try_vec()
        .await?
        .iter()
        .map(|row| (row.get("e").cloned(), row.get("last").cloned()))
        .collect();
    ensure!(single.len() == PAIRS, "{} of {PAIRS} rows", single.len());
    single.sort_by_key(|row| format!("{row:?}"));
    folded.sort_by_key(|row| format!("{row:?}"));
    assert_eq!(single, folded, "{layers:?}");
    Ok(())
}

async fn both<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    scenario(session, peer, ["session:a", "session:z"], false).await?;
    scenario(session, peer, ["memory:a", "memory:b"], true).await
}

#[dialog_common::test]
async fn it_elects_by_the_order_of_last_across_layers_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    both(&session, &peer).await
}

/// Native only: the web has no filesystem.
/// `it_elects_by_the_order_of_last_across_layers_on_a_volatile_branch` pins
/// the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_by_the_order_of_last_across_layers_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    both(&session, &peer).await
}
