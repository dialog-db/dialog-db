//! A replica that holds none of the tree merges changes of its own with
//! changes from upstream by fetching about the paths to them, whatever the
//! size of the tree, and in a few round trips: what a merge saves in blocks
//! it must not pay for by fetching them one after another.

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
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The facts upstream holds before the two sides part: several, since the
/// blocks a merge fetched in excess went by the shape of the tree, such as
/// how many children its root had.
const SIZES: [usize; 5] = [100, 500, 1_000, 2_000, 5_000];

/// How many facts each side of a [`Write::Scattered`] merge adds.
const SCATTERED: usize = 20;

/// What each side writes before the two merge. The sides write different
/// facts.
#[derive(Clone, Copy, Debug)]
enum Write {
    /// A fact neither side held.
    New,
    /// Another value for a fact that both hold.
    Overwritten,
    /// The retraction of a fact that both hold.
    Deleted,
    /// [`SCATTERED`] new facts, spread over the ones held.
    Scattered,
}

impl Write {
    const ALL: [Self; 4] = [Self::New, Self::Overwritten, Self::Deleted, Self::Scattered];

    /// The most blocks and the most round trips a merge may take: the
    /// upstream root, the few nodes on the paths to the facts written and
    /// to the heads' records, and the pieces beside them that a run of
    /// facts too long for one node is cut into. The trips go by the depth
    /// of the tree and not by how many paths there are.
    fn allows(self) -> (usize, usize) {
        match self {
            Self::New | Self::Overwritten | Self::Deleted => (12, 3),
            Self::Scattered => (40, 5),
        }
    }

    /// The writes of one side, over `size` facts held.
    fn of(self, side: Side, size: usize) -> Result<Changes> {
        let at = side as usize;
        Ok(match self {
            Self::New => Changes::from_iter([text(&format!("id:new-{at}"), "new")?]),
            Self::Overwritten => Changes::from_iter([text(&id(3 + at), "other")?]),
            Self::Deleted => Changes::from_iter([Instruction::Retract(held(3 + at)?)]),
            Self::Scattered => (0..SCATTERED)
                .map(|fact| text(&format!("{}-{at}", id(fact * size / SCATTERED)), "new"))
                .collect::<Result<Changes>>()?,
        })
    }
}

#[derive(Clone, Copy, Debug)]
enum Side {
    Ours,
    Theirs,
}

fn id(at: usize) -> String {
    format!("id:{at}")
}

/// The fact numbered `at` of those both sides hold.
fn held(at: usize) -> Result<Fact> {
    fact(&id(at), &format!("{at:0>400}"))
}

fn fact(of: &str, is: &str) -> Result<Fact> {
    Ok(Fact {
        the: "plain/name".parse()?,
        of: of.parse()?,
        is: Value::String(is.into()),
    })
}

fn text(of: &str, is: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(fact(of, is)?, Cardinality::One))
}

/// Merge what a cold replica wrote with what upstream did, over `size`
/// facts both hold, and answer how many blocks the merge fetched and in
/// how many round trips.
async fn merge_over<S: PeerSpace>(
    size: usize,
    write: Write,
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<(usize, usize)> {
    let reader: Option<u64> = READER.get();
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
    let facts = (0..size)
        .map(|at| Ok(Instruction::Assert(held(at)?, Cardinality::One)))
        .collect::<Result<Changes>>()?;
    upstream
        .transaction()
        .integrate(facts)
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
    let replica = match reader {
        Some(reader) => {
            let seed = Seed::new(reader);
            peer.space(seed.name("replica")).create().with_credential(seed.signer("replica").await?).perform(&session).await?;
            peer.space(Seed::new(reader).name("replica")).open().perform(&session).await?
        }
        None => peer.space(unique_name("replica")).open().perform(&session).await?,
    };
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

    branch
        .transaction()
        .integrate(write.of(Side::Ours, size)?)
        .commit()
        .publish()
        .perform(&env)
        .await?;
    upstream
        .transaction()
        .integrate(write.of(Side::Theirs, size)?)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let more = |name: &str| std::env::var(name).ok().and_then(|it| it.parse::<usize>().ok()).unwrap_or(0);
    for at in 0..more("ZOURS") {
        branch.transaction().integrate(Changes::from_iter([text(&format!("{}-ours", id(at * 97 % size)), "new")?])).commit().publish().perform(&env).await?;
    }
    for at in 0..more("ZTHEIRS") {
        upstream.transaction().integrate(Changes::from_iter([text(&format!("{}-theirs", id(at * 61 % size)), "new")?])).commit().publish().perform(&operator).await?;
    }
    upstream.push().perform(&operator).await?.context("push")?;

    env.reset();
    let pull = branch.pull(Download::MinimalRanges).perform(&env);
    let (merged, trips) = env.rounds(Order::Together, pull).await;
    let merged = merged?.context("the pull merges")?;
    let took = (env.fetched().len(), trips.len());
    println!("ZT|{trips:?}|{}", env.fetched().iter().map(|it| it.len()).sum::<usize>());

    assert_ne!(
        Some(merged),
        upstream.revision(),
        "the fixture merges, and adopts neither head"
    );
    let found = branch
        .claims()
        .select(Selector::new().the("plain/name".parse()?))
        .to_owned()
        .perform(&env)
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let expected = match write {
        Write::New => size + 2,
        Write::Overwritten => size,
        Write::Deleted => size - 2,
        Write::Scattered => size + 2 * SCATTERED,
    } + more("ZOURS") + more("ZTHEIRS");
    assert_eq!(
        found.len(),
        expected,
        "the merged head holds what both sides wrote ({write:?})"
    );
    Ok(took)
}

async fn assert_merges_take_little<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let mut excess = Vec::new();
    for write in Write::ALL {
        let (blocks, trips) = write.allows();
        for size in SIZES {
            let took = merge_over(size, write, peers().await?).await?;
            if took.0 == 0 || took.0 > blocks || took.1 > trips {
                excess.push(format!(
                    "{write:?} over {size} facts took {} blocks in {} round trips, \
                     where {blocks} in {trips} are allowed",
                    took.0, took.1
                ));
            }
        }
    }
    assert!(excess.is_empty(), "{excess:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_merges_by_few_blocks_and_round_trips_on_a_volatile_replica() -> Result<()> {
    assert_merges_take_little(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// replica is kept in IndexedDB and OPFS, and the web run of
/// `it_merges_by_few_blocks_and_round_trips_on_a_volatile_replica` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_merges_by_few_blocks_and_round_trips_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_merges_take_little(|| filesystem_session_with_peer(root.path())).await
}

std::thread_local! { static READER: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) }; }

#[tokio::test]
async fn zz_merge() -> Result<()> {
    let get = |name: &str, or: u64| std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or);
    for at in get("ZF", 0)..get("ZT", 10) {
        for write in Write::ALL {
            for size in SIZES {
                READER.set(Some(20_000 + at));
                let took = merge_over(size, write, Seed::new(20_000 + at).session_with_peer().await).await?;
                println!("ZM|{at}|{write:?}|{size}|{took:?}");
            }
        }
    }
    Ok(())
}
