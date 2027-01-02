//! What a pull waits for where many values were retracted, on a replica that
//! holds none of the tree but its root. Each of the values was written by a
//! commit of its own beside another value of its cell, so the merge asks the
//! history of each such commit whether it wrote the retracted value too
//! (dialog-db/dialog-db#1419). What one retraction asks does not depend on
//! what another does, so a hundred wait about as long as one.
//!
//! No scenario of the Replication gate merges retractions, so this test is
//! what holds the count. Native only, as the whole harness is. One test,
//! since the count is of the process.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::attribute::Relation;
use dialog_query::{AttributeQuery, Output as _, Term};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, ConnectedReplica, Download, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};

/// The documents upstream holds, each with a body.
const DOCUMENTS: usize = 1_000;

/// The entities tagged with two values, each by a commit of its own.
const CELLS: usize = 100;

/// The trips more that a hundred retractions may take than one: they lie in
/// more leaves, some of which a merge comes to one after another. Settled one
/// after another they take 10 more at the least, and 20 in the worst case.
const SLACK: u64 = 8;

type Operator = Peer<VolatileSpace, Session>;

/// Which side retracts the values.
#[derive(Clone, Copy, Debug)]
enum Retracts {
    /// The replica that pulls.
    Ours,
    /// The side it pulls from.
    Theirs,
    /// Each on its own.
    Both,
}

/// The replica of `subject` served at `address`, as `operator` reaches it
/// through a contact, the peer `vault`.
async fn connect(
    address: SiteAddress,
    vault: &Did,
    subject: Did,
    operator: &Operator,
) -> Result<ConnectedReplica> {
    contact(vault)
        .add_address(address)
        .name("origin")
        .perform(operator)
        .await?;
    Ok(contact("origin")
        .connect()
        .repository(subject)
        .open()
        .perform(operator)
        .await?)
}

/// The body of document `at`.
fn body(at: usize, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(
        "doc/body".parse()?,
        format!("doc:{at}").parse()?,
        Value::String(format!("{is} {at:0>200}")),
        Cardinality::One,
    );
    Ok(changes)
}

/// The document that is the `cell`th of the [`CELLS`], spread over all.
fn tagged(cell: usize) -> Result<Entity> {
    Ok(format!("doc:{}", cell * (DOCUMENTS / CELLS)).parse()?)
}

async fn write(branch: &Branch, operator: &Operator, changes: Changes) -> Result<()> {
    branch.refresh(operator).await?;
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

/// The trips and requests of a pull in which `red` is retracted of the first
/// `retracted` of the [`CELLS`], each tagged both `red` and `blue`, and how
/// many tags stand after. `ours` and `theirs` are the commits each side made
/// beside its retraction.
async fn cost(
    retracts: Retracts,
    retracted: usize,
    (ours, theirs): (usize, usize),
) -> Result<(u64, u64, usize)> {
    let seed = Seed::new(1419);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("retraction"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("retraction"));
    let files = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&files)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    let remote = connect(address.clone(), &vault, repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;

    let mut bodies = Changes::new();
    for at in 0..DOCUMENTS {
        bodies.associate(
            "doc/body".parse()?,
            format!("doc:{at}").parse()?,
            Value::String(format!("{at:0>200}")),
            Cardinality::One,
        );
    }
    write(&upstream, &operator, bodies).await?;
    for cell in 0..CELLS {
        let mut tags = Changes::new();
        for value in ["red", "blue"] {
            tags.associate(
                "doc/tag".parse()?,
                tagged(cell)?,
                Value::String(value.into()),
                Cardinality::Many,
            );
        }
        // Enough beside them that each commit is in a leaf of its own.
        for extra in 0..20 {
            tags.associate(
                "doc/extra".parse()?,
                format!("extra:{cell}-{extra}").parse()?,
                Value::String("e".repeat(200)),
                Cardinality::Many,
            );
        }
        write(&upstream, &operator, tags).await?;
    }
    upstream.push().perform(&operator).await?;

    let joiner = Seed::new(9_419);
    let (session, peer) = joiner.session_with_peer().await;
    let granted = repository
        .access()
        .claim(&repository)
        .delegate(peer.did())
        .perform(&operator)
        .await?;
    peer.access().save(granted).perform(&session).await?;
    let replica = peer
        .space(joiner.name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect(address, &vault, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("the replica adopts the head")?;

    let red = || -> Result<Changes> {
        let mut changes = Changes::new();
        for cell in 0..retracted {
            changes.dissociate(
                "doc/tag".parse()?,
                tagged(cell)?,
                Value::String("red".into()),
            );
        }
        Ok(changes)
    };
    if matches!(retracts, Retracts::Ours | Retracts::Both) {
        write(&branch, &session, red()?).await?;
    }
    if matches!(retracts, Retracts::Theirs | Retracts::Both) {
        write(&upstream, &operator, red()?).await?;
    }
    for at in 0..ours {
        write(&branch, &session, body(700 + at, "ours")?).await?;
    }
    for at in 0..theirs {
        write(&upstream, &operator, body(300 + at, "theirs")?).await?;
    }
    upstream.push().perform(&operator).await?;
    branch.refresh(&session).await?;

    simulation::lockstep(true);
    let (trips, tally) = (simulation::longest_chain(), simulation::tally());
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?;
    let trips = simulation::longest_chain() - trips;
    let requests = simulation::tally().since(&tally).total().0;
    simulation::lockstep(false);

    branch.refresh(&session).await?;
    let tags = AttributeQuery::from(
        Term::<Relation>::from(Relation::from(
            "doc/tag".parse::<dialog_corpus::Relation>()?,
        ))
        .of(Term::<Entity>::var("of"))
        .is(Term::<String>::var("is")),
    );
    let left = branch
        .query()
        .select(tags)
        .perform(&session)
        .try_vec()
        .await?
        .len();
    Ok((trips, requests, left))
}

/// One commit wrote `red` and `blue` of a cell, a hundred times over, and
/// `red` is retracted of all. The pull that merges it waits no longer than
/// for one cell, but for a few trips, whichever way it merges: change by change,
/// where a side is a few commits ahead, or by joining the trees and repairing
/// what the retractions cover, where both are many.
#[tokio::test(start_paused = true)]
async fn it_settles_many_retractions_in_the_trips_of_one() -> Result<()> {
    let _alone = crate::ALONE.lock().await;
    for (retracts, ahead) in [
        (Retracts::Ours, (14, 14)),
        (Retracts::Theirs, (14, 14)),
        (Retracts::Both, (14, 14)),
        (Retracts::Both, (1, 0)),
    ] {
        let one = cost(retracts, 1, ahead).await?;
        let many = cost(retracts, CELLS, ahead).await?;
        println!("{retracts:?} {ahead:?}: one {one:?}, a hundred {many:?}");
        assert_eq!(
            (one.2, many.2),
            (2 * CELLS - 1, CELLS),
            "every value but the retracted ones stands"
        );
        assert!(
            many.0 <= one.0 + SLACK,
            "{retracts:?}, {ahead:?} commits ahead: {} trips for one, {} for a hundred",
            one.0,
            many.0
        );
    }
    Ok(())
}
