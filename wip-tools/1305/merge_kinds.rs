//! A replica that holds none of the tree merges one fact of its own with
//! one from upstream by fetching about the paths to the two, whatever the
//! size of the tree.

use std::future::Future;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;

use crate::helpers::{Counting, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The facts upstream holds before the two sides part: several, since the
/// blocks a merge fetched in excess went by the shape of the tree, such as
/// how many children its root had.
const SIZES: [usize; 5] = [100, 300, 1_000, 2_000, 5_000];

/// The most blocks a merge of one fact a side may fetch: the upstream root,
/// and the few nodes on the paths to the facts written and to the heads'
/// records.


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
    seed: u64,
    kind: &str,
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<(u64, usize)> {
    let seed = Seed::new(seed);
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
    let env = Counting::new(session).in_rounds();
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;

    let step = size / 20;
    let writes = |ours: bool| -> Result<Changes> {
        let side = if ours { 0 } else { 1 };
        match kind {
            "new" => Ok([text(if ours { "id:ours" } else { "id:theirs" }, "x")?].into_iter().collect()),
            "overwritten" => Ok([text(if ours { "id:3" } else { "id:5" }, "x")?].into_iter().collect()),
            "deleted" => {
                let at = 3 + 2 * side;
                Ok([Instruction::Retract(Fact {
                    the: "plain/name".parse()?,
                    of: format!("id:{at}").parse()?,
                    is: Value::String(format!("{at:0>400}")),
                })].into_iter().collect())
            }
            "scattered" => (0..20).map(|at| text(&format!("id:{}x{side}", at * step), "x")).collect(),
            "scatterdel" => (0..20).map(|at| { let at = at * step + side; Ok(Instruction::Retract(Fact {
                    the: "plain/name".parse()?,
                    of: format!("id:{at}").parse()?,
                    is: Value::String(format!("{at:0>400}")),
                }))}).collect(),
            _ => unreachable!(),
        }
    };
    branch.transaction().integrate(writes(true)?).commit().publish().perform(&env).await?;
    upstream.transaction().integrate(writes(false)?).commit().publish().perform(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    env.reset();
    let merged = branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the pull merges")?;
    let fetched = (env.rounds(), env.fetched().len());

    assert_ne!(
        Some(merged),
        upstream.revision(),
        "the fixture merges, and adopts neither head"
    );
    Ok(fetched)
}


#[dialog_common::test]
async fn zz_rounds() -> Result<()> {
    for size in SIZES {
        for kind in ["new", "overwritten", "deleted", "scattered", "scatterdel"] {
            for seed in 0..10 {
                let (rounds, blocks) = merge_over(size, seed, kind, test_session_with_peer().await).await?;
                eprintln!("SAY merge size={size} {kind} seed={seed} rounds {rounds} blocks {blocks}");
            }
        }
    }
    Ok(())
}
