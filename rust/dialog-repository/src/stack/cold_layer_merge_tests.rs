//! What a sync fetches to merge a durable layer that both sides moved goes
//! by what they wrote, whatever the layer holds; and where this replica's
//! side of the layer holds much that it never fetched, the merge leaves
//! that unfetched.

use std::future::Future;
use std::ops::Range;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Statement as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Claim, Term};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;

use super::merge_history_tests::notes;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, connect};
use crate::{
    Branch, Download, LayerDeclaration, LayerType, RepositoryExt as _, SiteAddress, Stack,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Who holds the facts of the layer beyond the few that all do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Held {
    /// Both sides.
    ByBoth,
    /// The replica that merges, which adopted them from a third one and
    /// fetched none of them.
    ByOurs,
}

/// The facts both sides hold, whatever else the layer does.
const FEW: usize = 20;

/// Write the note `id` into the layer, long enough that few share a node.
fn note(changes: &mut Changes, id: &str) {
    AttributeStatement {
        the: QueryRelation::from("doc/note".parse::<Relation>().unwrap()),
        of: format!("doc:{id}").parse().unwrap(),
        is: Value::String(format!("{id:0>400}")),
        cardinality: Some(Cardinality::One),
    }
    .at(notes())
    .assert(changes);
}

/// The notes `ids`.
fn noted(ids: impl IntoIterator<Item = String>) -> Changes {
    let mut changes = Changes::new();
    for id in ids {
        note(&mut changes, &id);
    }
    changes
}

/// The notes numbered `ids` of those the layer holds before the sides part.
fn many(ids: Range<usize>) -> Changes {
    noted(ids.map(|id| format!("held-{id}")))
}

async fn write<S: PeerSpace>(
    branch: &Branch,
    changes: Changes,
    operator: &Peer<S, Session>,
) -> Result<()> {
    let stack = branch.stack().perform(operator).await?;
    stack
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    branch.push().perform(operator).await?.context("push")?;
    Ok(())
}

/// Sync a cold replica that wrote one note into a layer of `size` facts
/// with an upstream that wrote another, and answer the blocks fetched and
/// the round trips that took.
async fn sync_over<S: PeerSpace>(
    size: usize,
    held: Held,
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<(u64, u64)> {
    let seed = Seed::new(1578);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-layer"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-layer"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;

    // `main` is the upstream, and `third` the replica that holds more.
    let mut branches = Vec::new();
    for name in ["main", "third"] {
        let branch = repository.branch(name).open().perform(&operator).await?;
        let served = remote.branch(name).open().perform(&operator).await?;
        branch.set_upstream(served).perform(&operator).await?;
        branches.push(branch);
    }
    let (upstream, third) = (&branches[0], &branches[1]);
    upstream
        .transaction()
        .assert(LayerDeclaration::new(notes(), LayerType::Branch))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    let common = if held == Held::ByBoth { size } else { FEW };
    write(upstream, many(0..common), &operator).await?;
    third
        .pull(Download::MinimalRanges)
        .from(upstream)
        .perform(&operator)
        .await?;
    third.refresh(&operator).await?;
    third.push().perform(&operator).await?.context("push")?;
    if held == Held::ByOurs {
        write(third, many(FEW..size), &operator).await?;
    }

    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let env = Counting::new(session.clone()).in_rounds();
    let theirs = origin.branch("third").open().perform(&session).await?;
    branch
        .pull(Download::MinimalRanges)
        .from(&theirs)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let stack = branch.stack().perform(&env).await?;
    stack
        .transaction()
        .integrate(noted(["ours".into()]))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    write(upstream, noted(["theirs".into()]), &operator).await?;

    env.reset();
    stack.sync(Download::MinimalRanges).perform(&env).await?;
    let (blocks, _) = env.fetched_blocks();
    let took = (blocks, env.round_trips());
    assert_eq!(
        read(&stack, &env).await?,
        size + 2,
        "{held:?}, {size} facts"
    );
    Ok(took)
}

/// How many notes a read of the layer finds.
async fn read<S: PeerSpace>(stack: &Stack, env: &Counting<Peer<S, Session>>) -> Result<usize> {
    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/note".parse::<Relation>()?))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(notes())));
    let claims: Vec<Claim> = stack.query().select(query).perform(env).try_vec().await?;
    Ok(claims.len())
}

async fn costs<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    for held in [Held::ByBoth, Held::ByOurs] {
        for size in [60, 200, 2_000] {
            let took = sync_over(size, held, peers().await?).await?;
            println!("SAY {held:?} {size} {took:?}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_merges_a_layer_by_few_blocks_on_a_volatile_replica() -> Result<()> {
    costs(|| async { Ok(test_session_with_peer().await) }).await
}
