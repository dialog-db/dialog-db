//! A branch opened more than once in one environment, and connected to a
//! remote through any of its handles: a block it holds by reference is
//! fetched from what the branch tracks, whichever handle was opened last,
//! is still open, or asks.

use std::future::Future;
use std::mem::replace;

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Instruction, Selector, Value};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::provider::{FileSystem, Volatile};
use dialog_storage::resource::Resource as _;
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, Order, connect};
use crate::{
    Branch, ConnectedBranch, ConnectedReplica, Download, Repository, RepositoryExt as _,
    SiteAddress,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The facts upstream holds, enough that a pull of the least leaves most of
/// the tree by reference.
const FACTS: usize = 500;

/// When a second handle of the branch is opened, and through which of the
/// two the branch is connected and pulled.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Second {
    /// There is none.
    Never,
    /// Opened before the first connects the remote, and kept.
    Kept,
    /// Opened before the first connects the remote, and dropped then.
    Dropped,
    /// Opened before the first connects the remote, and dropped after the
    /// pull.
    DroppedLater,
    /// Opened first of all, before the remote is connected and pulled
    /// through a handle that is then dropped: this one, refreshed, is what
    /// reads.
    Outlives,
}

impl Second {
    const ALL: [Self; 5] = [
        Self::Never,
        Self::Kept,
        Self::Dropped,
        Self::DroppedLater,
        Self::Outlives,
    ];
}

/// How the first handle pulls from the remote.
#[derive(Clone, Debug)]
enum Pull {
    /// From the upstream it set.
    Tracked(Download),
    /// From a branch it names and does not track.
    From(Download),
}

impl Pull {
    const ALL: [Self; 5] = [
        Self::Tracked(Download::MinimalRanges),
        Self::Tracked(Download::QueriedRanges),
        Self::Tracked(Download::Operational),
        Self::From(Download::MinimalRanges),
        Self::From(Download::Operational),
    ];
}

fn text(of: &str) -> Result<Instruction> {
    Ok(Instruction::Assert(
        Fact {
            the: "plain/name".parse()?,
            of: of.parse()?,
            is: Value::String(format!("{of:0>400}")),
        },
        Cardinality::One,
    ))
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    facts: impl IntoIterator<Item = String>,
    env: &Counting<Peer<S, Session>>,
) -> Result<()> {
    let changes = facts
        .into_iter()
        .map(|of| text(&of))
        .collect::<Result<Changes>>()?;
    branch
        .transaction()
        .integrate(changes)
        .commit()
        .publish()
        .perform(env)
        .await?;
    Ok(())
}

/// How many facts `branch` reads.
async fn count<S: PeerSpace>(branch: &Branch, env: &Counting<Peer<S, Session>>) -> Result<usize> {
    Ok(branch
        .claims()
        .select(Selector::new().the("plain/name".parse()?))
        .to_owned()
        .perform(env)
        .await?
        .try_collect::<Vec<_>>()
        .await?
        .len())
}

/// A repository and the remotes it is pushed to, written by one peer.
struct Origin {
    seed: Seed,
    operator: Counting<Peer<VolatileSpace, Session>>,
    repository: Repository<SignerCredential>,
    upstream: Branch,
    addresses: Vec<SiteAddress>,
}

impl Origin {
    async fn new(remotes: usize) -> Result<Self> {
        let seed = Seed::new(2269);
        let _entropy: entropy::Seeded = seed.entropy();
        let (operator, profile) = seed.session_with_peer().await;
        let repository = profile
            .space(seed.name("handles"))
            .create()
            .with_credential(seed.signer("space").await?)
            .perform(&operator)
            .await?;
        let mut addresses = Vec::new();
        for _ in 0..remotes {
            let location = Location::new(Directory::Temp, unique_name("handles"));
            let site = FileSystem::open(&location).await?;
            repository
                .did()
                .credential()
                .key("self")
                .save(Credential::Signer(repository.credential().clone()))
                .perform(&site)
                .await?;
            addresses.push(SiteAddress::Fs(FsAddress::new(location)));
        }
        let upstream = repository.branch("main").open().perform(&operator).await?;
        let origin = Self {
            seed,
            operator: Counting::new(operator),
            repository,
            upstream,
            addresses,
        };
        origin
            .write((0..FACTS).map(|at| format!("id:{at}")))
            .await?;
        Ok(origin)
    }

    /// Write `facts` and push them to every remote.
    async fn write(&self, facts: impl IntoIterator<Item = String>) -> Result<()> {
        commit(&self.upstream, facts, &self.operator).await?;
        for (at, address) in self.addresses.iter().enumerate() {
            let served = connect(
                &format!("remote-{at}"),
                address.clone(),
                self.repository.did(),
                &self.operator,
            )
            .await?
            .branch("main")
            .open()
            .perform(&self.operator)
            .await?;
            self.upstream
                .push()
                .to(&served)
                .perform(&self.operator)
                .await?
                .context("push")?;
        }
        Ok(())
    }

    /// A replica held by `peer`, which may read and write the remotes, and
    /// the remotes as it reaches them.
    async fn replica<S: PeerSpace>(
        &self,
        (session, peer): (Peer<S, Session>, Peer<S>),
    ) -> Result<(
        Repository<Credential>,
        Vec<ConnectedReplica>,
        Counting<Peer<S, Session>>,
    )> {
        let grant = self
            .repository
            .access()
            .claim(&self.repository)
            .delegate(peer.did())
            .perform(&self.operator)
            .await?;
        peer.access().save(grant).perform(&session).await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(&session)
            .await?;
        let mut remotes = Vec::new();
        for (at, address) in self.addresses.iter().enumerate() {
            let name = format!("remote-{at}");
            remotes.push(connect(&name, address.clone(), self.repository.did(), &session).await?);
        }
        Ok((replica, remotes, Counting::new(session)))
    }
}

async fn main_of<S: PeerSpace>(
    remote: &ConnectedReplica,
    env: &Counting<Peer<S, Session>>,
) -> Result<ConnectedBranch> {
    Ok(remote.branch("main").open().perform(env).await?)
}

/// What the branch costs from the pull on: the blocks fetched, and the
/// blocks each round trip brought.
type Cost = (usize, Vec<usize>);

/// Open, connect and pull a branch as `second` and `pull` say, then commit
/// to it and read it through every handle that is open: what it cost.
async fn scenario<S: PeerSpace>(
    second: Second,
    pull: Pull,
    peers: (Peer<S, Session>, Peer<S>),
) -> Result<Cost> {
    let origin = Origin::new(1).await?;
    let _entropy: entropy::Seeded = origin.seed.entropy();
    let (replica, remotes, env) = origin.replica(peers).await?;
    let open = || replica.branch("main").open().perform(&env);

    let mut first = open().await?;
    let mut other = match second {
        Second::Never => None,
        _ => Some(open().await?),
    };
    if second == Second::Dropped {
        other = None;
    }
    if second == Second::Outlives {
        // The one opened last connects and pulls, the first stays.
        let kept = other.take().context("a second was opened")?;
        other = Some(replace(&mut first, kept));
    }

    let tracked = main_of(&remotes[0], &env).await?;
    env.reset();
    let ((), mut trips) = env
        .rounds(Order::Together, async {
            match pull.clone() {
                Pull::Tracked(download) => {
                    first.set_upstream(&tracked).perform(&env).await.unwrap();
                    first.pull(download).perform(&env).await.unwrap()
                }
                Pull::From(download) => (first.pull(download).from(&tracked))
                    .perform(&env)
                    .await
                    .unwrap(),
            }
            .expect("the branch adopts the head");
        })
        .await;

    match second {
        Second::DroppedLater => other = None,
        Second::Outlives => {
            first = other.take().context("one was open first")?;
            first.refresh(&env).await?;
        }
        _ => {}
    }

    // Another open finds the routes there are, and leaves them so.
    let before = first.routes().to(first.of());
    anyhow::ensure!(!before.is_empty(), "no remote to fetch from");
    drop(open().await?);
    let after = first.routes().to(first.of());
    anyhow::ensure!(after == before, "{before:?} became {after:?}");

    let (used, more) = env
        .rounds(Order::Together, async {
            // A commit first: it reads the little it needs of a tree none
            // of which was read.
            commit(&first, ["id:ours".to_string()], &env).await?;
            anyhow::ensure!(count(&first, &env).await? == FACTS + 1);
            if let Some(other) = &other {
                other.refresh(&env).await?;
                commit(other, ["id:theirs".to_string()], &env).await?;
                anyhow::ensure!(count(other, &env).await? == FACTS + 2);
                first.refresh(&env).await?;
                anyhow::ensure!(count(&first, &env).await? == FACTS + 2);
            }
            anyhow::Ok(())
        })
        .await;
    used?;
    trips.extend(more);
    Ok((env.fetched().len(), trips))
}

/// Every schedule answers as a branch with one handle does, and fetches no
/// more for it.
async fn assert_handles_agree<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    let mut wrong = Vec::new();
    for pull in Pull::ALL {
        let mut alone = None;
        for second in Second::ALL {
            match Box::pin(scenario(second, pull.clone(), peers().await?)).await {
                Err(error) => wrong.push(format!("{second:?}, {pull:?}: {error:#}")),
                Ok(cost) => {
                    let alone = alone.get_or_insert_with(|| cost.clone());
                    if cost != *alone {
                        wrong.push(format!(
                            "{second:?}, {pull:?}: took {cost:?}, one handle {alone:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_fetches_through_any_handle_of_a_volatile_branch() -> Result<()> {
    assert_handles_agree(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// replica is kept in IndexedDB and OPFS, and the web run of
/// `it_fetches_through_any_handle_of_a_volatile_branch` pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fetches_through_any_handle_of_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    assert_handles_agree(|| filesystem_session_with_peer(root.path())).await
}

/// A second remote, set through another handle than the first one was, is
/// fetched from beside it; and one taken in place of the other is fetched
/// from first, whichever handle still remembers the old one.
#[dialog_common::test]
async fn it_fetches_from_the_remotes_every_handle_connected() -> Result<()> {
    let origin = Origin::new(2).await?;
    let (replica, remotes, env) = origin.replica(test_session_with_peer().await).await?;
    let open = || replica.branch("main").open().perform(&env);
    let first = open().await?;
    let second = open().await?;
    let stale = open().await?;
    let one = main_of(&remotes[0], &env).await?;
    let two = main_of(&remotes[1], &env).await?;
    let routes = |branch: &Branch| branch.routes().to(branch.of());
    assert!(routes(&first).is_empty(), "nothing is tracked yet");

    first.set_upstream(&one).perform(&env).await?;
    let only_one = routes(&stale);
    assert_eq!(only_one.len(), 1);
    second.set_upstream(&two).perform(&env).await?;
    let both = routes(&stale);
    assert_eq!(both.len(), 2, "{both:?}");
    assert!(both.contains(&only_one[0]));

    // The first handle still knows of one remote alone: taking that one
    // away leaves the other.
    first.unset_upstream(&one).perform(&env).await?;
    let only_two = routes(&stale);
    assert_eq!(only_two.len(), 1, "{only_two:?}");
    assert_ne!(only_two, only_one);
    drop(first);
    drop(second);
    drop(open().await?);
    assert_eq!(routes(&stale), only_two);

    let last = open().await?;
    last.pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the branch adopts the head")?;
    drop(last);
    stale.refresh(&env).await?;
    assert_eq!(count(&stale, &env).await?, FACTS);
    Ok(())
}

/// The routes go with the last handle, and another environment over the
/// same store has its own.
#[dialog_common::test]
async fn it_forgets_the_remotes_with_the_last_handle() -> Result<()> {
    let origin = Origin::new(1).await?;
    let (replica, remotes, env) = origin.replica(test_session_with_peer().await).await?;
    let open = || replica.branch("main").open().perform(&env);
    let first = open().await?;
    let second = open().await?;
    let tracked = main_of(&remotes[0], &env).await?;
    first.set_upstream(&tracked).perform(&env).await?;
    let (routes, of) = (first.routes().clone(), first.of().clone());
    let tracks = routes.to(&of);
    assert_eq!(tracks.len(), 1);
    drop(first);
    assert_eq!(routes.to(&of), tracks, "a handle is open still");
    drop(second);
    assert_eq!(routes.to(&of), [], "none is");
    let again = open().await?;
    assert_eq!(again.routes().to(&of), tracks, "read from its cell");

    // A bare store holds nothing between two opens.
    let bare = Volatile::new();
    let branch = replica.branch("main").open().perform(&bare).await?;
    assert_eq!(branch.routes().to(&of), []);
    Ok(())
}
