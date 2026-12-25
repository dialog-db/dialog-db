//! Not for merging. A plain fact stated again on one replica while another
//! retracts it: whether stating it makes a revision, and which of the two
//! stands once both synced, for a relation of one value and of many.
//!
//! `cargo test -p dialog-repository --lib -- --nocapture probe_fact`

use dialog_corpus::{Cardinality, Update as _};

use super::remote::Shared;
use super::*;

#[dialog_common::test]
async fn probe_fact() -> Result<()> {
    for cardinality in [Cardinality::One, Cardinality::Many] {
        for again in [false, true] {
            let (owner, owner_profile) = test_session_with_peer().await;
            let (operator, profile) = test_session_with_peer().await;
            let shared = Shared::new(&owner, &owner_profile).await?;
            let one = &shared.main;
            let changes = |retract: bool| -> Result<Changes> {
                let mut changes = Changes::new();
                let (the, of) = ("own/a".parse()?, "id:e".parse()?);
                let is = Value::String("a".into());
                match retract {
                    false => changes.associate(the, of, is, cardinality),
                    true => changes.dissociate(the, of, is),
                }
                Ok(changes)
            };
            let stated = one.transaction().assert(changes(false)?);
            stated.commit().publish().perform(&owner).await?;
            one.push().perform(&owner).await?;
            let other = shared.replica(&owner, &operator, &profile).await?;
            pull_upstream(&other, &operator).await?;
            let before = one.revision();
            if again {
                let stated = one.transaction().assert(changes(false)?);
                stated.commit().publish().perform(&owner).await?;
            }
            let moved = one.revision() != before;
            let retracted = other.transaction().assert(changes(true)?);
            retracted.commit().publish().perform(&operator).await?;
            assert!(read(&other, &operator, "own/a", None).await?.is_empty());
            one.push().perform(&owner).await?;
            pull_upstream(&other, &operator).await?;
            other.push().perform(&operator).await?;
            pull_upstream(one, &owner).await?;
            println!(
                "{cardinality:?}, stated again: {again}, a new revision: {moved}, one: {:?}, other: {:?}",
                read(one, &owner, "own/a", None).await?,
                read(&other, &operator, "own/a", None).await?
            );
        }
    }
    Ok(())
}

async fn pull_upstream<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<()> {
    branch
        .pull(Download::MinimalRanges)
        .perform(operator)
        .await?;
    Ok(())
}
