//! A rule saved again on one replica while another retracts it: what the
//! save writes is a claim the retraction did not see, so the rule stays
//! installed, and counts as installed by that save.
//!
//! Native only: the replicas share a remote on the filesystem, as those of
//! [`offline`](super::offline) do. That a claim a
//! retraction did not see survives a merge is pinned on wasm by
//! `it_keeps_a_concurrent_assertion_the_retraction_never_observed`.

use super::super::rule_layer_tests::rule_facts;
use super::remote::Shared;
use super::*;

/// One replica holds the integers' cycle and a text rule set aside as the
/// later. The other retracts the rule closing the cycle, and the first,
/// which has not seen that, saves it again, or not. With the save the rule
/// stands on both, as the last installed; without, it is gone from both.
async fn against_scenario<S: PeerSpace>(
    (owner, owner_profile): (Peer<S, Session>, Peer<S>),
    (operator, profile): (Peer<S, Session>, Peer<S>),
    saved: bool,
) -> Result<()> {
    let shared = Shared::new(&owner, &owner_profile).await?;
    let one = &shared.main;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    install(one, &owner, &[&i1, &i2, &r]).await?;
    plant(one, &owner, &[&t]).await?;
    one.push().perform(&owner).await?;
    let other = shared.replica(&owner, &operator, &profile).await?;
    other
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    assert_eq!(set_aside(&other, &operator).await?.0, vec![t.this()]);

    if saved {
        install(one, &owner, &[&r]).await?;
    } else {
        let entity: Entity = "id:e".parse()?;
        let fact = the!("own/a").of(entity).is("a".to_string());
        let transaction = one.transaction().assert(fact);
        transaction.commit().publish().perform(&owner).await?;
    }
    assert_eq!(set_aside(one, &owner).await?.0, vec![t.this()]);
    let retraction = other.transaction().retract(r.clone());
    retraction.commit().publish().perform(&operator).await?;
    assert!(rule_facts(&other, &operator, &r.this()).await?.is_empty());

    one.push().perform(&owner).await?;
    other
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    other.push().perform(&operator).await?;
    one.pull(Download::MinimalRanges).perform(&owner).await?;
    let seen = [
        (
            rule_facts(one, &owner, &r.this()).await?.len(),
            set_aside(one, &owner).await?.0,
        ),
        (
            rule_facts(&other, &operator, &r.this()).await?.len(),
            set_aside(&other, &operator).await?.0,
        ),
    ];
    assert_eq!(seen[0], seen[1], "both replicas agree");
    let (facts, aside) = &seen[0];
    assert_eq!(
        *facts > 0,
        saved,
        "a save the retraction did not see stands"
    );
    let expected = if saved { vec![r.this()] } else { vec![] };
    assert_eq!(*aside, expected, "saved: {saved}");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_saved_again_while_a_peer_retracts_it() -> Result<()> {
    for saved in [true, false] {
        against_scenario(
            test_session_with_peer().await,
            test_session_with_peer().await,
            saved,
        )
        .await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_saved_again_while_a_peer_retracts_it_on_filesystem() -> Result<()> {
    for saved in [true, false] {
        let (owner, replica) = (tempfile::tempdir()?, tempfile::tempdir()?);
        against_scenario(
            filesystem_session_with_peer(owner.path()).await?,
            filesystem_session_with_peer(replica.path()).await?,
            saved,
        )
        .await?;
    }
    Ok(())
}
