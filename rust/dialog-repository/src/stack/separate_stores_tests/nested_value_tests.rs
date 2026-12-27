//! A value nested to the limit, two composites beside each other at every
//! level (#1706), written by a peer with a store of its own and pulled from
//! the remote by another: it opens, reads, commits and syncs as before.

use dialog_corpus::Selector;
use dialog_corpus::helpers::composite_steps;

use super::*;
use crate::repository::branch::nested_value_tests::{nested, read as facts, statement, values};

async fn synced<S: PeerSpace>(replicas: Vec<Apart<S>>) -> Result<()> {
    let steps = composite_steps();
    let (a, mut b) = pair(replicas);
    let values = values()?;
    b.commit(tagged("before")).await?;

    // As a peer's data arrives, past every check of the local API.
    let mut changes = Changes::new();
    for (of, is) in &values {
        statement(of, "x/kept", is.clone())?.assert(&mut changes);
    }
    arrive(a.stack.primary(), &a.operator, changes).await?;
    a.write("layer").await?;
    a.sync(Download::QueriedRanges).await?;

    b.sync(Download::QueriedRanges).await?;
    b.reopen().await?;
    let kept = Selector::new().the("x/kept".parse()?);
    let kept = facts(b.stack.primary(), &b.operator, kept).await?;
    assert_eq!(kept.len(), values.len());
    for (of, is) in &values {
        let one = Selector::new().of(of.clone());
        let one = facts(b.stack.primary(), &b.operator, one).await?;
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].is, *is, "{of}");
        assert_eq!(one[0].is.reference(), is.reference());
    }
    assert_eq!(b.tags().await?, ids(&["before"]));
    assert_eq!(b.read().await?, ids(&["layer"]));

    // It writes over one of them, and the peer takes that back.
    let (of, _) = &values[0];
    let replaced = nested(Value::String("changed".into()), true)?;
    let mut changes = tagged("after");
    statement(of, "x/kept", replaced.clone())?.assert(&mut changes);
    b.commit(changes).await?;
    b.sync(Download::QueriedRanges).await?;
    a.sync(Download::QueriedRanges).await?;
    for replica in [&a, &b] {
        assert_eq!(replica.tags().await?, ids(&["after", "before"]));
        let one = Selector::new().of(of.clone());
        let one = facts(replica.stack.primary(), &replica.operator, one).await?;
        assert_eq!(one.len(), 1, "{}", replica.name);
        assert_eq!(one[0].is, replaced, "{}", replica.name);
    }
    // Two to the power of the levels would be no number of steps at all.
    let steps = composite_steps() - steps;
    assert!(steps < 5_000_000, "{steps} steps");
    Ok(())
}

#[dialog_common::test]
async fn it_syncs_a_value_nested_to_the_limit_from_another_store() -> Result<()> {
    let seed = Seed::new(1706);
    let _entropy = seed.entropy();
    synced(apart(&seed, volatile_peers(&seed, 2).await).await?).await
}

#[dialog_common::test]
async fn it_syncs_a_value_nested_to_the_limit_from_another_store_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(1707);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    synced(apart(&seed, filesystem_peers(&seed, 2, root.path()).await?).await?).await
}
