//! A replica that holds none of the tree merges one fact of its own with
//! one from upstream by fetching about the paths to the two, whatever the
//! size of the tree.

use std::future::Future;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Selector, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::StreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The facts upstream holds before the two sides part: several, since the
/// blocks a merge fetched in excess went by the shape of the tree, such as
/// how many children its root had.
const SIZES: [usize; 5] = [100, 500, 1_000, 2_000, 5_000];

/// The most blocks a merge of one fact a side may fetch: the upstream root,
/// and the few nodes on the paths to the facts written and to the heads'
/// records.
const FETCHED: u64 = 12;

fn text(of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: "plain/name".parse()?,
            of: of.parse()?,
            is: Value::String(is.into()),
        },
        Cardinality::One,
    ))
}

/// Merge one fact of a cold replica's own with one from upstream, over
/// `size` facts both hold, and answer how many blocks the merge fetched.
async fn merge_over<S: PeerSpace>(
    size: usize,
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<u64> {
    let seed = Seed::new(1313);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-merge"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-merge"));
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
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let held = (0..size)
        .map(|at| text(&format!("id:{at}"), &format!("{at:0>400}")))
        .collect::<Result<Changes>>()?;
    upstream
        .transaction()
        .integrate(held)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    upstream.push().perform(&operator).await?.context("push")?;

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
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session);
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;

    for (branch, whose) in [(&branch, "id:ours"), (&upstream, "id:theirs")] {
        let write = branch
            .transaction()
            .integrate([text(whose, whose)?].into_iter().collect::<Changes>())
            .commit()
            .publish();
        match whose {
            "id:ours" => write.perform(&env).await?,
            _ => write.perform(&operator).await?,
        };
    }
    upstream.push().perform(&operator).await?.context("push")?;

    env.reset();
    let merged = branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the pull merges")?;
    let fetched = env.count("Hydrate");

    assert_ne!(
        Some(merged),
        upstream.revision(),
        "the fixture merges, and adopts neither head"
    );
    for whose in ["id:ours", "id:theirs", "id:7"] {
        let found = branch
            .claims()
            .select(
                Selector::new()
                    .the("plain/name".parse()?)
                    .of(whose.parse()?),
            )
            .to_owned()
            .perform(&env)
            .await?
            .collect::<Vec<_>>()
            .await;
        assert_eq!(found.len(), 1, "the merged head answers {whose}");
    }
    Ok(fetched)
}

async fn assert_merges_fetch_little<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let mut fetched = Vec::new();
    for size in SIZES {
        fetched.push((size, merge_over(size, peers().await?).await?));
    }
    assert!(
        fetched
            .iter()
            .all(|(_, blocks)| (1..=FETCHED).contains(blocks)),
        "a merge of one fact a side fetches at most {FETCHED} blocks, by facts held: {fetched:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_merges_a_fact_a_side_by_few_blocks_on_a_volatile_replica() -> Result<()> {
    assert_merges_fetch_little(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// replica is kept in IndexedDB and OPFS, and the web run of
/// `it_merges_a_fact_a_side_by_few_blocks_on_a_volatile_replica` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_a_fact_a_side_by_few_blocks_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_merges_fetch_little(|| filesystem_session_with_peer(root.path())).await
}
