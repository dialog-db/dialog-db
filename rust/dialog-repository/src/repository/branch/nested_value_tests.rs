//! A value nested to the limit, two composites beside each other at every
//! level, written by a peer: the replica that pulls it opens, reads, commits
//! and syncs as before. Making or reading one once took twice as long for
//! each level, so a value of under two kilobytes was one no replica finished
//! reading.
//!
//! Here the replicas are branches of one store, which runs in the browser too.
//! `stack::separate_stores_tests::nested_value_tests` syncs the same values
//! between two peers that each keep a store of their own.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::helpers::composite_steps;
use dialog_corpus::selector::Constrained;
use dialog_corpus::{Changes, Composite, Entity, Fact, MAX_DEPTH, Selector, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{AttributeStatement, Cardinality, Relation};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Download};

fn text(text: &str) -> Value {
    Value::String(text.into())
}

/// `core` nested to the limit, every level a set of two composites, or a map
/// with a key said twice.
pub(crate) fn nested(core: Value, sets: bool) -> Result<Value> {
    let other = Value::Composite(Composite::tuple([text("zzz")])?);
    let mut value = Value::Composite(Composite::tuple([core])?);
    for _ in 1..MAX_DEPTH {
        value = Value::Composite(match sets {
            true => Composite::set([value, other.clone()])?,
            false => Composite::map([(text("a"), value), (text("a"), other.clone())])?,
        });
    }
    Ok(value)
}

/// The values a peer writes: one of each kind, and one past the inline
/// threshold, which spills to a block of its own.
pub(crate) fn values() -> Result<Vec<(Entity, Value)>> {
    Ok(vec![
        ("id:set".parse()?, nested(text("core"), true)?),
        ("id:map".parse()?, nested(text("core"), false)?),
        (
            "id:large".parse()?,
            nested(text(&"long ".repeat(4_000)), true)?,
        ),
    ])
}

pub(crate) fn statement(of: &Entity, the: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<dialog_corpus::Relation>()?),
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::One),
    })
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    statement: AttributeStatement,
) -> Result<()> {
    let transaction = branch.transaction().assert(statement);
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

pub(crate) async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    selector: Selector<Constrained>,
) -> Result<Vec<Fact>> {
    let facts = branch.claims().select(selector).to_owned();
    Ok(facts.perform(session).await?.try_collect().await?)
}

async fn pull<S: PeerSpace>(
    into: &Branch,
    from: &Branch,
    session: &Peer<S, Session>,
) -> Result<()> {
    let pull = into.pull(Download::MinimalRanges).from(from);
    pull.perform(session).await?;
    Ok(())
}

async fn synced<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let steps = composite_steps();
    let values = values()?;
    let own: Entity = "id:own".parse()?;

    let repo = test_repo(session, peer).await;
    let theirs = repo.branch("theirs").open().perform(session).await?;
    let mut changes = Changes::new();
    for (of, is) in &values {
        statement(of, "x/kept", is.clone())?.assert(&mut changes);
    }
    arrive(&theirs, session, changes).await?;

    let branch = repo.branch("main").open().perform(session).await?;
    commit(&branch, session, statement(&own, "x/note", text("before"))?).await?;
    pull(&branch, &theirs, session).await?;

    // Opened again, it answers what was pulled and what it held.
    let branch = repo.branch("main").load().perform(session).await?;
    let kept = read(&branch, session, Selector::new().the("x/kept".parse()?)).await?;
    assert_eq!(kept.len(), values.len());
    for (of, is) in &values {
        let by_entity = read(&branch, session, Selector::new().of(of.clone())).await?;
        assert_eq!(by_entity.len(), 1);
        assert_eq!(by_entity[0].is, *is, "{of}");
        assert_eq!(by_entity[0].is.reference(), is.reference());
        let by_value = read(&branch, session, Selector::new().is(is.clone())).await?;
        assert_eq!(by_value.len(), 1);
        assert_eq!(by_value[0].of, *of);
    }
    let notes = || Selector::new().of(own.clone());
    assert_eq!(read(&branch, session, notes()).await?[0].is, text("before"));

    // It commits, over one of the values too, and the peer takes it back.
    commit(&branch, session, statement(&own, "x/note", text("after"))?).await?;
    let replaced = nested(text("changed"), true)?;
    let (of, _) = &values[0];
    commit(&branch, session, statement(of, "x/kept", replaced.clone())?).await?;
    pull(&theirs, &branch, session).await?;
    for branch in [&branch, &theirs] {
        assert_eq!(read(branch, session, notes()).await?[0].is, text("after"));
        let kept = read(branch, session, Selector::new().of(of.clone())).await?;
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].is, replaced);
    }
    // Two to the power of the levels would be no number of steps at all.
    let steps = composite_steps() - steps;
    assert!(steps < 5_000_000, "{steps} steps");
    Ok(())
}

#[dialog_common::test]
async fn it_syncs_a_value_nested_to_the_limit() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    synced(&session, &peer).await
}

/// The same on the filesystem. In the browser the volatile run stands for
/// both: what is stored is the value's bytes, whichever provider keeps them.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_syncs_a_value_nested_to_the_limit_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    synced(&session, &peer).await
}
