use dialog_corpus::PreloadRequest;
use dialog_corpus::tree::{CorpusCache, CorpusNode};
use dialog_effects::archive::ArchiveError;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_search_tree::DialogSearchTreeError;
use dialog_search_tree::nodes;
use std::any::{Any, type_name};
use std::collections::BTreeMap;
use std::fmt;
use std::future::{Future, pending, poll_fn, ready};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use dialog_capability::{Capability, Command, Policy as _, Provider, Resume, Subject};
use dialog_common::time::sleep;
use dialog_common::{Blake3Hash, Buffer, ConditionalSend, ConditionalSync};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::archive::{Get, Import};
use dialog_search_tree::{NodeBody, PersistentNode};
use parking_lot::{Mutex, MutexGuard};
use std::collections::{HashMap, HashSet};

mod rounds;
use rounds::Gate;
pub use rounds::Order;

// Operator-dependent helpers (test_session, unique_name, ...) live in
// `dialog_peer::helpers`: the operator sits above this crate, so tests
// import them from there via the dev-dependency. `test_repo` is the one
// exception: it returns THIS crate's types, and through the dev-dependency
// cycle the operator's copy of this crate is a distinct compilation — its
// `Repository` is not `crate::Repository` — so this crate's tests need a
// local one built from `crate::` paths.

/// Create a test repository (this crate's types) under `peer`, through
/// `session` as the effect environment.
#[cfg(test)]
pub async fn test_repo<S: PeerSpace, M: Mode>(
    session: &Peer<S, M>,
    peer: &Peer<S>,
) -> Repository<Credential> {
    use crate::RepositoryExt as _;
    use dialog_identity::SpaceHandle;
    use dialog_peer::helpers::unique_name;
    let handle = SpaceHandle {
        peer: peer.did(),
        name: unique_name("repo"),
    };
    handle
        .open()
        .perform(session)
        .await
        .expect("test_repo: failed to open repository")
}

/// A session on a fresh peer kept on the filesystem under `root`, and the
/// peer it is a session of: the native provider a peer stores its
/// repositories with on a machine of its own.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a peer is kept in IndexedDB and OPFS.
#[cfg(all(test, not(target_arch = "wasm32")))]
pub async fn filesystem_session_with_peer(
    root: &Path,
) -> anyhow::Result<(Peer<NativeSpace, Session>, Peer<NativeSpace>)> {
    use dialog_capability::Subject;
    use dialog_effects::storage::{Directory, Location};
    use dialog_peer::helpers::{onboard, test_grant, test_state, test_system, unique_name};
    use dialog_storage::provider::storage::CredentialStore;
    use dialog_varsig::Principal as _;

    let base = Directory::At(root.to_string_lossy().into_owned());
    let name = unique_name("peer");
    let storage = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
    let credential = dialog_peer::OpenCredential::open(name.clone())
        .at(base.clone())
        .perform(&CredentialStore::<NativeSpace>::default())
        .await?;
    let peer = Peer::new(credential.clone())
        .at(Location::new(base.clone(), name))
        .with(storage)
        .space(test_state(&credential.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    onboard(&peer).await?;
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    Ok((session, peer))
}

/// The space a flaky test peer runs over: volatile, with a memory
/// provider that loses the publishes a test plans.
#[cfg(test)]
pub type FlakySpace = Space<Volatile, Flaky, Volatile, Volatile, Volatile>;

/// A session on a peer whose memory loses the publishes a test plans,
/// and the peer it was built from: the peer's storage is how a test
/// reaches the [`Flaky`] memory of a repository, by its DID, to plan
/// them.
#[cfg(test)]
pub async fn flaky_session_with_peer() -> (Peer<FlakySpace, Session>, Peer<FlakySpace>) {
    use dialog_capability::Subject;
    use dialog_effects::storage::Location;
    use dialog_peer::helpers::{open_peer, test_owned, unique_name};
    let peer = open_peer(
        test_owned(Storage::<FlakySpace>::new()).await,
        Location::profile(unique_name("test")),
    )
    .await
    .expect("flaky_session_with_peer: failed to open peer");
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await
        .expect("flaky_session_with_peer: failed to build session");
    (session, peer)
}

#[cfg(test)]
use crate::registry::RegistryEnv;
#[cfg(test)]
use crate::{Branch, RepositoryMemoryExt as _};
#[cfg(test)]
use crate::{ConnectedReplica, PeersEnv, Repository, SiteAddress, contact, peer_did};
#[cfg(test)]
use base58::ToBase58 as _;
#[cfg(test)]
use dialog_credentials::Credential;
#[cfg(test)]
use dialog_effects::archive::prelude::DEFAULT_CATALOG;
use dialog_effects::blob::Import as BlobImport;
use dialog_effects::blob::Read as BlobRead;
#[cfg(test)]
use dialog_peer::{Mode, Peer, PeerSpace, Session};
#[cfg(test)]
use dialog_storage::Flaky;
#[cfg(all(test, not(target_arch = "wasm32")))]
use dialog_storage::provider::storage::NativeSpace;
#[cfg(test)]
use dialog_storage::provider::storage::Storage;
#[cfg(test)]
use dialog_storage::provider::storage::VolatileSpace;
#[cfg(test)]
use dialog_storage::provider::{Space, Volatile};
#[cfg(test)]
use dialog_varsig::Did;
#[cfg(test)]
use std::iter::once;
#[cfg(all(test, not(target_arch = "wasm32")))]
use std::path::Path;

/// Make the peer reached at `address` a contact named `name`, and connect
/// to its replica of the repository `subject`: what tests once did by
/// creating a named remote. The peer's DID is derived from the address,
/// and connecting goes by it: names are the host's, so two tests' peers
/// may share one.
#[cfg(test)]
pub async fn connect<Env: PeersEnv>(
    name: &str,
    address: impl Into<SiteAddress>,
    subject: Did,
    env: &Env,
) -> anyhow::Result<ConnectedReplica> {
    let address = address.into();
    let did = peer_did(&address)?;
    contact(&did)
        .add_address(address)
        .name(name)
        .perform(env)
        .await?;
    Ok(contact(&did)
        .connect()
        .repository(subject)
        .open()
        .perform(env)
        .await?)
}

/// Fill `branch` with what a tonk profile's account branch carries, at a
/// scale that makes a cold clone do real work.
///
/// Modelled on what a real profile carries (see `tonk-account` and
/// `onboarding.rs`), which is SMALL: a few delegations -- passkey
/// recovery, account recovery, device grants -- each decomposing into
/// facts plus a signed envelope blob, alongside a handful of device-link
/// rows. A profile is not a data store; its branch holds definitions and
/// authority, not bulk.
///
/// `scale` of 1 targets the shape the app's own `/diagnose` view reports
/// for a real profile: ONE index node with ~68 children (fanout 256,
/// max-segment 65536), i.e. a root plus a wide child level. That shape is
/// the whole point -- the download walks the root, then a level of ~68
/// siblings whose reads are independent. Fetched together they cost one
/// round trip; fetched one at a time they cost 68, which over a 2s link
/// is the difference between a second and a minute.
///
/// Returns the number of delegations retained, so a caller can assert
/// the envelope blobs actually shipped.
#[cfg(test)]
pub async fn fill_account_branch<Env>(
    branch: &crate::Branch,
    scale: usize,
    env: &Env,
) -> anyhow::Result<usize>
where
    Env: Provider<BlobImport>
        + Provider<BlobRead>
        + Provider<Get>
        + Provider<Put>
        + Provider<Resolve>
        + Provider<Publish>
        + Provider<Identify>
        + Provider<Attest>
        + Provider<Import>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<Write>
        + Provider<ArchiveLoad>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + ConditionalSync
        + Provider<BlobLoad>
        + Provider<Fork<Network, Resolve>>
        + dialog_common::Holds
        + ConditionalSync
        + 'static,
{
    use dialog_corpus::{Fact, Instruction, Value};
    use dialog_credentials::Ed25519Signer;
    use dialog_ucan_core::subject::Subject;
    use dialog_varsig::Principal as _;
    use futures_util::stream;

    let space = Ed25519Signer::generate().await?;
    let delegations = 3 * scale;
    // Sized so the tree reaches a wide child level rather than a single
    // leaf: the siblings are what must overlap.
    for _ in 0..delegations {
        let holder = Ed25519Signer::generate().await?;
        let delegation = dialog_ucan_core::DelegationBuilder::new()
            .issuer(dialog_credentials::Signer::from(space.clone()))
            .audience(&holder.did())
            .subject(Subject::Specific(space.did()))
            .command(vec!["storage".to_string()])
            .try_build()
            .await?;
        branch
            .delegations()
            .retain(dialog_ucan::UcanDelegation::new(
                dialog_ucan_core::DelegationChain::new(delegation),
            ))
            .perform(env)
            .await?;
    }

    for round in 0..(6 * scale) {
        let rows: Vec<_> = (0..150)
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "device/link".parse().expect("valid attribute"),
                        of: format!("device:{round}-{i}").parse().expect("valid entity"),
                        is: Value::String(format!("device-{round}-{i}").repeat(24)),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        branch.commit(stream::iter(rows)).perform(env).await?;
    }

    Ok(delegations)
}

use dialog_capability::Fork;
use dialog_effects::archive::Put;
use dialog_effects::authority::{Attest, Identify};
#[cfg(test)]
use dialog_effects::blob::Write;
use dialog_effects::memory::{MemoryError, Publish, Resolve, Version};
use dialog_network::HydrationRequest;
#[cfg(test)]
use dialog_network::Network;

/// A [`Provider`] wrapper that tallies every effect execution by its
/// type name, so a test can measure an operation's cost in effect
/// dispatches rather than wall time. Archive `Get` carries one digest
/// per call, so its tally is exactly the number of block reads.
///
/// It also measures how many block reads are in flight AT ONCE. That is
/// the quantity that decides wall time over a remote archive: n reads
/// awaited one after another cost n round trips, while n overlapped reads
/// cost one. A tally cannot tell those apart — both count n — so
/// [`peak_block_reads_in_flight`](Self::peak_block_reads_in_flight)
/// reports the overlap directly. Every read yields once before it is
/// answered, so reads issued by concurrently polled work are genuinely in
/// flight together.
///
/// Clones share the tally.
///
/// A load ([`archive::Load`](dialog_effects::archive::Load) or
/// [`blob::Load`](dialog_effects::blob::Load)) is answered here, the way a
/// peer answers it ([`load_or_hydrate`](crate::load_or_hydrate)), through
/// this wrapper's own `Get` and `Hydrate`: so every block a load reads is
/// tallied as the `Get` it is, and every miss that goes to a remote as the
/// `Hydrate` it costs, exactly as when readers performed those themselves.
#[derive(Clone)]
pub struct Counting<P> {
    inner: P,
    counts: Arc<Mutex<BTreeMap<&'static str, u64>>>,
    reads: Arc<Mutex<InFlight>>,
    forks: Arc<Mutex<InFlight>>,
    /// Where a read of the local store says that a remote is asked, if it
    /// stands for one ([`Counting::as_remote`]).
    remote: Option<crate::Routes>,
    gate: Arc<Gate>,
    fetched: Arc<Mutex<Vec<Arc<Vec<u8>>>>>,
    rounds: Arc<Mutex<Rounds>>,
    /// Whether hints of what to fetch ahead are taken by nobody
    /// ([`Counting::on_demand`]).
    on_demand: bool,
    /// How many block reads were asked for, where some are answered late
    /// ([`Counting::late`]).
    late: Option<Arc<AtomicU64>>,
    loads: Loads<P>,
}

impl<P: fmt::Debug> fmt::Debug for Counting<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Counting")
            .field("inner", &self.inner)
            .field("counts", &self.counts)
            .finish_non_exhaustive()
    }
}

/// A load's answer.
type Loaded<'a> = Resume<'a, Result<Option<Buffer>, ArchiveError>>;
/// A node read's answer.
type NodeRead<'a> = Resume<'a, Result<Option<CorpusNode>, DialogSearchTreeError>>;
/// A node write's answer.
type NodesWritten<'a> = Resume<'a, Result<(), DialogSearchTreeError>>;

/// How a [`Counting`] answers the two loads through itself, fixed when it
/// is built, where the wrapped env's capabilities are known.
struct Loads<P> {
    block: for<'a> fn(&'a Counting<P>, ArchiveLoad) -> Loaded<'a>,
    blob: for<'a> fn(&'a Counting<P>, BlobLoad) -> Loaded<'a>,
    read: for<'a> fn(&'a Counting<P>, nodes::Read<CorpusNode>) -> NodeRead<'a>,
    preload: for<'a> fn(&'a Counting<P>, nodes::Preload<CorpusNode>) -> Resume<'a, ()>,
    write: for<'a> fn(&'a Counting<P>, nodes::Write<CorpusNode>) -> NodesWritten<'a>,
}

impl<P> Clone for Loads<P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P> Copy for Loads<P> {}

/// The [`Hydrate`](crate::Hydrate) half of a counting env's capabilities:
/// what [`Counting::new`] needs of the env it wraps to answer loads through
/// itself.
pub trait CountedLoads:
    Provider<Get>
    + Provider<Import>
    + Provider<BlobRead>
    + Provider<crate::Hydrate>
    + dialog_common::Holds
    + ConditionalSync
    + 'static
{
}

impl<T> CountedLoads for T where
    T: Provider<Get>
        + Provider<Import>
        + Provider<BlobRead>
        + Provider<crate::Hydrate>
        + dialog_common::Holds
        + ConditionalSync
        + 'static
{
}

fn load_block<P: CountedLoads>(env: &Counting<P>, load: ArchiveLoad) -> Loaded<'_> {
    Resume::later(crate::load_or_hydrate(env, load))
}

// The node requests are answered through this env's own loads and
// imports, so every block a node read or write touches is tallied as the
// `Get`, `Hydrate` or `Import` it is. A node the env holds is at hand,
// uncounted: no block is read for it.
fn read_node<P: CountedLoads>(env: &Counting<P>, read: nodes::Read<CorpusNode>) -> NodeRead<'_> {
    let Some(cache) = CorpusCache::of(env, read.subject.did()) else {
        return read.through_loader(|load| crate::load_or_hydrate(env, load), None);
    };
    if let Some(node) = cache.get_cached(&read.name) {
        return Resume::now(Ok(Some(node)));
    }
    Resume::later(async move {
        read.through_loader(|load| crate::load_or_hydrate(env, load), Some(&cache))
            .await
    })
}

fn preload_node<P: CountedLoads>(
    env: &Counting<P>,
    preload: nodes::Preload<CorpusNode>,
) -> Resume<'_, ()> {
    if CorpusCache::of(env, preload.subject.did()).is_none() {
        return Resume::now(());
    }
    match read_node(env, preload.read()).into_now() {
        Ok(_) => Resume::now(()),
        Err(reading) => Resume::later(async move {
            let _ = reading.await;
        }),
    }
}

fn write_nodes<P: CountedLoads>(
    env: &Counting<P>,
    write: nodes::Write<CorpusNode>,
) -> NodesWritten<'_> {
    write.through_held_blocks(env)
}

fn load_blob<P: CountedLoads>(env: &Counting<P>, load: BlobLoad) -> Loaded<'_> {
    Resume::later(crate::load_blob_or_hydrate(env, load))
}

impl<P: dialog_common::Holds> dialog_common::Holds for Counting<P> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: dialog_common::Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        self.inner.held_or(key, make)
    }
}

/// How many reads are open now, and the most that were ever open at once.
#[derive(Debug, Default)]
struct InFlight {
    current: usize,
    peak: usize,
    /// The effects of the consecutive opens that were alone in flight, and
    /// the longest such run seen. See [`Counting::longest_serial_fetch_run`].
    alone: Vec<&'static str>,
    longest_alone: Vec<&'static str>,
    /// The greatest depth of a read answered so far, and of any issued: a
    /// read is one deeper than every read answered before it was issued.
    answered: u64,
    longest_chain: u64,
}

/// The round trips of a [`Counting`] that answers its remote fetches a
/// round at a time ([`Counting::in_rounds`]).
#[derive(Debug, Default)]
struct Rounds {
    /// Whether fetches wait for their round.
    held: bool,
    /// The rounds answered.
    answered: u64,
    /// The fetches of the round not answered yet.
    open: Vec<Arc<InTransit>>,
    /// What runs beside the fetches and is none itself, such as a read of
    /// the local store. It takes its time, on another thread, and what it
    /// finds can ask for more: the round waits for its answer.
    beside: Vec<Arc<InTransit>>,
    /// The blocks asked for in the round not answered yet. One can be in
    /// the local store before the round is answered: whoever reads it there
    /// waits for the round with the reader that fetched it, or what a read
    /// finds would depend on how soon a block came.
    wanted: Vec<Blake3Hash>,
    /// The blocks of the rounds answered. A reader that missed one in the
    /// local store just before it was written there still asks to hydrate
    /// it, and is answered by the store: that is no fetch, and opens no
    /// round.
    arrived: HashSet<Blake3Hash>,
}

impl Rounds {
    /// Whether the block of every fetch of the round is here, and nothing
    /// beside them waits for an answer that may ask for more.
    fn full(&self) -> bool {
        self.open.iter().chain(&self.beside).all(|one| one.here())
    }

    /// End the round: what was asked for in it has arrived.
    fn answer(&mut self) {
        self.answered += 1;
        self.open.clear();
        self.arrived.extend(self.wanted.drain(..));
    }
}

/// One fetch of a round, or one request beside it, and what is known of its
/// answer.
#[derive(Debug, Default)]
struct InTransit {
    /// The reader took the block and waits for the round.
    taken: AtomicBool,
    /// Something arrived for the fetch since it was last looked into. The
    /// stream that started a fetch may leave it for a while to read
    /// elsewhere first, and the block does not wait for that.
    woken: AtomicBool,
}

impl InTransit {
    fn here(&self) -> bool {
        self.taken.load(Ordering::SeqCst) || self.woken.load(Ordering::SeqCst)
    }

    /// Run `answer`, noting when something arrives for it and when it is
    /// done.
    async fn note<T>(self: &Arc<Self>, answer: impl Future<Output = T>) -> T {
        let mut answer = pin!(answer);
        let output = poll_fn(|context| {
            self.woken.store(false, Ordering::SeqCst);
            let arrival = Waker::from(Arc::new(Arrival {
                fetch: self.clone(),
                reader: context.waker().clone(),
            }));
            answer.as_mut().poll(&mut Context::from_waker(&arrival))
        })
        .await;
        self.taken.store(true, Ordering::SeqCst);
        output
    }
}

/// Wakes whoever polls a fetch, and notes that it was woken.
struct Arrival {
    fetch: Arc<InTransit>,
    reader: Waker,
}

impl Wake for Arrival {
    fn wake(self: Arc<Self>) {
        self.fetch.woken.store(true, Ordering::SeqCst);
        self.reader.wake_by_ref();
    }
}

/// How often a full round is looked at again before it is answered: a
/// fetch the work beside it issues meanwhile belongs to it. Polls, so
/// what a slow machine does between two of them does not count.
#[cfg(not(target_arch = "wasm32"))]
const SETTLED: usize = 64;
/// How often a full round is looked at again before it is answered. Each
/// look waits for a turn of the browser's event loop, some milliseconds, so
/// fewer of them give the work beside the round its time.
#[cfg(target_arch = "wasm32")]
const SETTLED: usize = 8;

/// Let everything else run once before the round is looked at again.
///
/// In a browser a block arrives on the event loop, which does not turn
/// while a task only yields: a round that did would wait for ever for the
/// fetches beside it.
async fn look_away() {
    #[cfg(not(target_arch = "wasm32"))]
    yield_once().await;
    #[cfg(target_arch = "wasm32")]
    sleep(Duration::ZERO).await;
}

/// One fetch of a round, taken out of it when it is dropped unanswered.
struct InRound<'a> {
    rounds: &'a Mutex<Rounds>,
    round: u64,
    fetch: Arc<InTransit>,
}

impl<'a> InRound<'a> {
    /// Join the round with a fetch of `digest`: none where rounds are not
    /// held, or the block came with an earlier one.
    fn fetching(rounds: &'a Mutex<Rounds>, digest: &Blake3Hash) -> Option<Self> {
        let mut state = rounds.lock();
        if !state.held || state.arrived.contains(digest) {
            return None;
        }
        state.wanted.push(digest.clone());
        Some(Self::join(rounds, state))
    }

    /// Join the round with a read of `digest` from the local store, where
    /// the block is one the round brings.
    fn reading(rounds: &'a Mutex<Rounds>, digest: &Blake3Hash) -> Option<Self> {
        let state = rounds.lock();
        (state.held && state.wanted.contains(digest)).then(|| Self::join(rounds, state))
    }

    fn join(rounds: &'a Mutex<Rounds>, mut state: MutexGuard<'a, Rounds>) -> Self {
        let fetch = Arc::new(InTransit::default());
        state.open.push(fetch.clone());
        let round = state.answered;
        drop(state);
        Self {
            rounds,
            round,
            fetch,
        }
    }

    /// Run the fetch, and give its answer once every fetch of the round
    /// has arrived and no other joins it.
    async fn answered<T>(self, answer: impl Future<Output = T>) -> T {
        let output = self.fetch.note(answer).await;
        self.closed().await;
        output
    }

    async fn closed(&self) {
        let (mut settled, mut joined) = (0, 0);
        loop {
            {
                let mut state = self.rounds.lock();
                if state.answered != self.round {
                    return;
                }
                if state.full() && state.open.len() == joined {
                    settled += 1;
                } else {
                    (settled, joined) = (0, state.open.len());
                }
                if settled == SETTLED {
                    state.answer();
                    return;
                }
            }
            look_away().await;
        }
    }
}

impl Drop for InRound<'_> {
    fn drop(&mut self) {
        let mut state = self.rounds.lock();
        if state.answered == self.round {
            state.open.retain(|fetch| !Arc::ptr_eq(fetch, &self.fetch));
        }
    }
}

/// A request that is no fetch, which the round open meanwhile waits for.
struct Beside<'a> {
    rounds: &'a Mutex<Rounds>,
    request: Arc<InTransit>,
}

impl<'a> Beside<'a> {
    /// Run `answer` beside the fetches of the round.
    async fn run<T>(rounds: &'a Mutex<Rounds>, answer: impl Future<Output = T>) -> T {
        let request = Arc::new(InTransit::default());
        rounds.lock().beside.push(request.clone());
        let beside = Self { rounds, request };
        beside.request.note(answer).await
    }
}

impl Drop for Beside<'_> {
    fn drop(&mut self) {
        let mut state = self.rounds.lock();
        state
            .beside
            .retain(|request| !Arc::ptr_eq(request, &self.request));
    }
}

/// Yields to the executor exactly once, so work polled alongside the
/// caller gets a chance to run before the caller resumes.
async fn yield_once() {
    let mut yielded = false;
    poll_fn(move |context| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

impl<P: CountedLoads> Counting<P> {
    /// Wrap `inner`, starting with an empty tally.
    pub fn new(inner: P) -> Self {
        Self {
            inner,
            counts: Arc::new(Mutex::new(BTreeMap::new())),
            reads: Arc::new(Mutex::new(InFlight::default())),
            forks: Arc::new(Mutex::new(InFlight::default())),
            remote: None,
            gate: Arc::default(),
            fetched: Arc::new(Mutex::new(Vec::new())),
            rounds: Arc::new(Mutex::new(Rounds::default())),
            on_demand: false,
            late: None,
            loads: Loads {
                block: load_block::<P>,
                blob: load_blob::<P>,
                read: read_node::<P>,
                preload: preload_node::<P>,
                write: write_nodes::<P>,
            },
        }
    }
}

impl<P> Counting<P> {
    /// The greatest number of block reads ever in flight at once since
    /// the last [`reset`](Self::reset).
    ///
    /// 1 means strictly serial: each read was awaited before the next was
    /// issued, so over a remote archive each cost its own round trip.
    pub fn peak_block_reads_in_flight(&self) -> usize {
        self.reads.lock().peak
    }

    /// The most REMOTE fetches ever in flight at once: `Hydrate` (a block
    /// read that missed locally and went to the remote) and forked
    /// effects (a push's uploads).
    ///
    /// A local read is cheap and its overlap does not matter; what decides
    /// wall time is how many round trips are open together, so this is the
    /// quantity a HAR reports and the one an assertion should use.
    pub fn peak_forks_in_flight(&self) -> usize {
        self.forks.lock().peak
    }

    /// The longest run of remote fetches that were each ALONE in flight.
    ///
    /// A peak hides this. One phase that fans out lifts the peak above 1
    /// while another is still strictly serial, so a run whose download
    /// makes thirty one-at-a-time round trips and whose upload then
    /// overlaps eleven reports a healthy peak and a serial download at the
    /// same time -- which is exactly the shape a HAR of the app shows.
    ///
    /// This counts the serialization directly: how many fetches in a row
    /// had no company.
    pub fn longest_serial_fetch_run(&self) -> usize {
        self.forks.lock().longest_alone.len()
    }

    /// The effects that made up the longest serial run, in order: which
    /// reader issued each solo fetch, so a run can be attributed to the
    /// loop that owns it rather than guessed at.
    pub fn longest_serial_fetch_run_effects(&self) -> Vec<&'static str> {
        self.forks.lock().longest_alone.clone()
    }

    /// The round trips the remote fetches so far took: the longest run of
    /// them in which each was issued only after the one before it had been
    /// answered. Fetches open together count once. Two that only chance put
    /// one after the other count as two, so this is never too low.
    pub fn fetch_chain(&self) -> u64 {
        self.forks.lock().longest_chain
    }

    /// Runs `work`, a read over this env, and counts the round trips it
    /// takes by what waits for what: each remote block read is held until
    /// the program can go no further, then all that is held is answered, in
    /// `order`. Returns how many blocks each round fetched, one asked for
    /// twice counted once.
    ///
    /// Unlike [`fetch_chain`](Self::fetch_chain), this does not count two
    /// reads as two because chance answered one of them first. What a
    /// program asks for may still depend on the order of the answers, so a
    /// test asks in each ([`Order::ALL`]).
    pub async fn rounds<T>(&self, order: Order, work: impl Future<Output = T>) -> (T, Vec<usize>) {
        self.gate.rounds(order, work).await
    }

    /// Take each read of a block from the local store for one of a remote, in
    /// what [`rounds`](Self::rounds) counts, and say so ([`Routes::ask`]): the
    /// replica has a store beside it and still reads as a cold one does.
    ///
    /// [`Routes::ask`]: crate::Routes::ask
    pub fn as_remote(mut self) -> Self
    where
        P: dialog_common::Holds,
    {
        self.remote = Some(crate::Routes::of(&self.inner));
        self
    }

    /// Take no hint of what to fetch ahead: what is fetched is what is
    /// read, the same on every run.
    pub fn on_demand(mut self) -> Self {
        self.on_demand = true;
        self
    }

    /// Answer every other block read, local or remote, a little late, as a
    /// busy store does.
    pub fn late(mut self) -> Self {
        self.late = Some(Arc::default());
        self
    }

    /// Total executions of effects whose type name contains `needle`
    /// (e.g. `"archive::Get"`).
    pub fn count(&self, needle: &str) -> u64 {
        self.counts
            .lock()
            .iter()
            .filter(|(name, _)| name.contains(needle))
            .map(|(_, tally)| *tally)
            .sum()
    }

    /// Block reads performed so far: archive `Get` executions.
    pub fn block_reads(&self) -> u64 {
        self.count("archive::Get")
    }

    /// The blocks fetched from a remote, each once, in the order they
    /// arrived: tree nodes and spilled values alike, so a test can say what
    /// was fetched and not only how much. Several reads that asked for one
    /// block while it was on its way were answered by one fetch, and a
    /// block is here once however many asked.
    pub fn fetched(&self) -> Vec<Arc<Vec<u8>>> {
        self.fetched.lock().clone()
    }

    /// How many blocks were [`fetched`](Self::fetched), and their bytes.
    pub fn fetched_blocks(&self) -> (u64, u64) {
        let fetched = self.fetched.lock();
        let bytes: usize = fetched.iter().map(|block| block.len()).sum();
        (fetched.len() as u64, bytes as u64)
    }

    /// Answer remote fetches a round at a time from now: a fetch waits
    /// until every one in flight with it has arrived, every other request
    /// is answered and the work beside them issues no more, as over a link on which every request takes
    /// equally long. [`round_trips`](Self::round_trips) then counts the
    /// round trips something waits for, whatever the machine is doing.
    pub fn in_rounds(self) -> Self {
        self.rounds.lock().held = true;
        self
    }

    /// The rounds of remote fetches answered, for an env made
    /// [`in_rounds`](Self::in_rounds).
    pub fn round_trips(&self) -> u64 {
        self.rounds.lock().answered
    }

    /// Clear the tally, the observed concurrency, the fetched blocks and
    /// the rounds. No fetch may be in flight.
    pub fn reset(&self) {
        {
            let mut rounds = self.rounds.lock();
            rounds.answer();
            rounds.answered = 0;
        }
        self.fetched.lock().clear();
        self.counts.lock().clear();
        *self.reads.lock() = InFlight::default();
        *self.forks.lock() = InFlight::default();
    }

    /// The full tally, keyed by effect type name.
    pub fn snapshot(&self) -> BTreeMap<&'static str, u64> {
        self.counts.lock().clone()
    }
}

/// A request's answer as the output of the command `C` it was performed
/// as: the two are the same type, told apart only at run time.
fn answered<C: Command>(output: impl Any) -> C::Output
where
    C::Output: 'static,
{
    let mut output = Some(output);
    (&mut output as &mut dyn Any)
        .downcast_mut::<Option<C::Output>>()
        .and_then(Option::take)
        .expect("a request answers with its own output")
}

impl<C, P> Provider<C> for Counting<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        // A load is answered through this env's own reads (see the type's
        // docs), and tallied by what it reads, not as itself.
        let mut input = Some(input);
        let slot = &mut input as &mut dyn Any;
        if let Some(load) = slot.downcast_mut::<Option<ArchiveLoad>>() {
            let load = load.take().expect("the input is taken once");
            return (self.loads.block)(self, load).map(answered::<C>);
        } else if let Some(load) = slot.downcast_mut::<Option<BlobLoad>>() {
            let load = load.take().expect("the input is taken once");
            return (self.loads.blob)(self, load).map(answered::<C>);
        } else if let Some(read) = slot.downcast_mut::<Option<nodes::Read<CorpusNode>>>() {
            let read = read.take().expect("the input is taken once");
            return (self.loads.read)(self, read).map(answered::<C>);
        } else if let Some(preload) = slot.downcast_mut::<Option<nodes::Preload<CorpusNode>>>() {
            let preload = preload.take().expect("the input is taken once");
            return (self.loads.preload)(self, preload).map(answered::<C>);
        } else if let Some(write) = slot.downcast_mut::<Option<nodes::Write<CorpusNode>>>() {
            let write = write.take().expect("the input is taken once");
            return (self.loads.write)(self, write).map(answered::<C>);
        } else if self.on_demand && slot.is::<Option<PreloadRequest>>() {
            return Resume::now(answered::<C>(false));
        }
        let input = input.expect("the input is taken only by a load");
        Resume::later(self.counted(input))
    }
}

impl<P> Counting<P> {
    /// Performs `input` on the wrapped env, tallied as the command it is
    /// and, for what crosses to a store or a remote, as one more read in
    /// flight while it runs.
    async fn counted<C>(&self, input: C::Input) -> C::Output
    where
        C: Command + 'static,
        C::Input: 'static,
        C::Output: 'static,
        P: Provider<C> + ConditionalSync,
    {
        let name = type_name::<C>();
        *self.counts.lock().entry(name).or_insert(0) += 1;
        let fetched = (&input as &dyn Any).downcast_ref::<HydrationRequest>();
        let fetched = fetched.map(|request| request.digest.clone()).or_else(|| {
            let remote = self.remote.as_ref()?;
            let read = (&input as &dyn Any).downcast_ref::<Capability<Get>>()?;
            remote.ask();
            Some(Get::of(read).digest.clone())
        });

        // What costs a round trip, and what does not.
        //
        // A block read that misses locally becomes a `Hydrate` -- that
        // effect IS the remote fetch (it resolves the route, fetches, and
        // writes back), so it is the download's round trip. A push's
        // uploads cross as `Fork<RemoteSite, Put>`. A bare `archive::Get`
        // is the local store: those overlap for free and say nothing
        // about wall time, which is why an earlier peak taken over all
        // block reads read healthy while every fetch was serial.
        //
        // Both remote forms feed one gauge, so the two directions report
        // the same quantity the HAR does: fetches open at once.
        let gauge = if name.contains("hydrate::Hydrate") || name.contains("fork::Fork") {
            &self.forks
        } else if name.contains("archive::Get") {
            &self.reads
        } else {
            let _running = self.gate.begin(None).await;
            return Beside::run(&self.rounds, self.inner.execute(input)).await;
        };

        let depth = {
            let mut open = gauge.lock();
            let depth = open.answered + 1;
            open.longest_chain = open.longest_chain.max(depth);
            open.current += 1;
            open.peak = open.peak.max(open.current);
            if open.current == 1 {
                open.alone.push(name);
                if open.alone.len() > open.longest_alone.len() {
                    open.longest_alone = open.alone.clone();
                }
            } else {
                open.alone.clear();
            }
            depth
        };
        // Yield before answering, so a read issued by work polled
        // alongside this one is in flight together with it. Without this
        // a same-tick read could complete before its sibling is polled,
        // and genuinely concurrent work would measure as serial.
        yield_once().await;
        let running = self.gate.begin(fetched).await;
        if let Some(asked) = &self.late
            && asked.fetch_add(1, Ordering::Relaxed) % 2 == 0
        {
            sleep(Duration::from_millis(1)).await;
        }
        let requested = &input as &dyn Any;
        let read = requested
            .downcast_ref::<Capability<Get>>()
            .map(|request| Get::of(request).digest.clone());
        let round = requested
            .downcast_ref::<crate::HydrationRequest>()
            .and_then(|request| InRound::fetching(&self.rounds, &request.digest));
        // A block is noted as it arrives, not as its reader goes on after
        // the round: the reader may be gone by then, and the block has been
        // fetched and may have been read all the same.
        let answer = async {
            let output = self.inner.execute(input).await;
            if name == type_name::<crate::Hydrate>()
                && let Some(Ok(Some(block))) =
                    (&output as &dyn Any).downcast_ref::<<crate::Hydrate as Command>::Output>()
            {
                let mut fetched = self.fetched.lock();
                if !fetched.iter().any(|held| held == block) {
                    fetched.push(block.clone());
                }
            }
            output
        };
        let output = match round {
            Some(round) => round.answered(answer).await,
            None => Beside::run(&self.rounds, answer).await,
        };
        drop(running);
        let found = matches!(
            (&output as &dyn Any).downcast_ref::<<Get as Command>::Output>(),
            Some(Ok(Some(_)))
        );
        if found
            && let Some(round) = read.and_then(|digest| InRound::reading(&self.rounds, &digest))
        {
            round.answered(ready(())).await;
        }
        let mut open = gauge.lock();
        open.current -= 1;
        open.answered = open.answered.max(depth);
        drop(open);
        output
    }
}

/// A future an [`Interposing`] env runs under a read, before answering it.
#[cfg(not(target_arch = "wasm32"))]
pub type Interposed<'a> = Pin<Box<dyn Future<Output = ()> + Send + 'a>>;
/// A future an [`Interposing`] env runs under a read, before answering it.
#[cfg(target_arch = "wasm32")]
pub type Interposed<'a> = Pin<Box<dyn Future<Output = ()> + 'a>>;

#[cfg(not(target_arch = "wasm32"))]
type Interposition<P> = Box<dyn for<'a> FnOnce(&'a P) -> Interposed<'a> + Send>;
#[cfg(target_arch = "wasm32")]
type Interposition<P> = Box<dyn for<'a> FnOnce(&'a P) -> Interposed<'a>>;

/// What an [`Interposing`] env has armed: the read to act under, which
/// one, and the action.
type Armed<P> = Option<(Under, u64, Interposition<P>)>;

/// Which read an [`Interposing`] env acts under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Under {
    /// A tree node read ([`nodes::Read`] of a [`CorpusNode`]): every
    /// block a scan, a history walk or a commit's descent touches.
    NodeRead,
    /// A spilled value's load ([`blob::Load`](BlobLoad)): a value too
    /// large for its row, read from the blob store when the row is.
    BlobLoad,
    /// A write of a memory cell ([`Publish`]): a
    /// branch's head, and what a commit keeps beside it.
    CellWrite,
    /// The same, once the store has taken the write and before its writer
    /// is answered.
    CellTaken,
}

impl Under {
    /// What it is counted as: a cell write once, before the store takes it.
    fn counted(self) -> Self {
        match self {
            Under::CellTaken => Under::CellWrite,
            other => other,
        }
    }
}

/// A [`Provider`] wrapper that does something else under one read:
/// forwards every effect to the env it wraps, and before answering the
/// k-th tree node read (or the k-th blob load, or cell write) runs an
/// action the test armed, against the wrapped env.
///
/// This is how a test puts a commit *inside* a read path: arm it with a
/// commit through another handle of the branch, and the k-th read the
/// path performs finds the head moved when it resumes. Sweeping k over
/// the reads a path performs puts the move at every point of the path,
/// which is what shows whether the path reads one revision throughout
/// (dialog-db/dialog-db#757). The action runs against the wrapped env,
/// so the reads it performs itself are not counted and cannot fire it
/// again.
///
/// Clones share the counters and the armed action.
pub struct Interposing<P> {
    inner: P,
    reads: Arc<AtomicU64>,
    loads: Arc<AtomicU64>,
    writes: Arc<AtomicU64>,
    armed: Arc<Mutex<Armed<P>>>,
    fired: Arc<AtomicBool>,
}

impl<P: fmt::Debug> fmt::Debug for Interposing<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Interposing")
            .field("inner", &self.inner)
            .field("reads", &self.reads)
            .field("loads", &self.loads)
            .finish_non_exhaustive()
    }
}

impl<P: Clone> Clone for Interposing<P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            reads: Arc::clone(&self.reads),
            loads: Arc::clone(&self.loads),
            writes: Arc::clone(&self.writes),
            armed: Arc::clone(&self.armed),
            fired: Arc::clone(&self.fired),
        }
    }
}

impl<P> Interposing<P> {
    /// Wrap `inner`, with nothing armed: every read is answered as the
    /// wrapped env answers it.
    pub fn new(inner: P) -> Self {
        Self {
            inner,
            reads: Arc::new(AtomicU64::new(0)),
            loads: Arc::new(AtomicU64::new(0)),
            writes: Arc::new(AtomicU64::new(0)),
            armed: Arc::new(Mutex::new(None)),
            fired: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The env this one wraps: where an armed action runs.
    pub fn inner(&self) -> &P {
        &self.inner
    }

    /// Arm `action` to run under the `at`-th read of the kind `under`
    /// (counted from 1, from now), once. A read the env never reaches
    /// leaves it unfired, which [`fired`](Self::fired) reports.
    pub fn under<F>(&self, under: Under, at: u64, action: F)
    where
        F: for<'a> FnOnce(&'a P) -> Interposed<'a> + ConditionalSend + 'static,
    {
        self.reads.store(0, Ordering::SeqCst);
        self.loads.store(0, Ordering::SeqCst);
        self.writes.store(0, Ordering::SeqCst);
        self.fired.store(false, Ordering::SeqCst);
        *self.armed.lock() = Some((under, at, Box::new(action)));
    }

    /// Drop whatever is armed and has not run.
    pub fn disarm(&self) {
        *self.armed.lock() = None;
    }

    /// Whether the armed action has run since it was armed.
    pub fn fired(&self) -> bool {
        self.fired.load(Ordering::SeqCst)
    }

    /// Tree node reads performed so far.
    pub fn reads(&self) -> u64 {
        self.reads.load(Ordering::SeqCst)
    }

    /// Blob loads performed so far.
    pub fn loads(&self) -> u64 {
        self.loads.load(Ordering::SeqCst)
    }

    /// Cell writes performed so far.
    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::SeqCst)
    }

    /// Count one read of the kind `under`, and take the armed action when
    /// this read is the one it waits for.
    fn due(&self, under: Under) -> Option<(Under, Interposition<P>)> {
        let counter = match under {
            Under::NodeRead => &self.reads,
            Under::BlobLoad => &self.loads,
            Under::CellWrite | Under::CellTaken => &self.writes,
        };
        let count = counter.fetch_add(1, Ordering::SeqCst) + 1;
        let mut armed = self.armed.lock();
        match armed.as_ref() {
            Some((kind, at, _)) if kind.counted() == under && *at == count => {
                self.fired.store(true, Ordering::SeqCst);
                armed.take().map(|(kind, _, action)| (kind, action))
            }
            _ => None,
        }
    }
}

impl<P: dialog_common::Holds> dialog_common::Holds for Interposing<P> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: dialog_common::Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        self.inner.held_or(key, make)
    }
}

impl<C, P> Provider<C> for Interposing<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let input_of = &input as &dyn Any;
        let under = if input_of.is::<nodes::Read<CorpusNode>>() {
            Some(Under::NodeRead)
        } else if input_of.is::<BlobLoad>() {
            Some(Under::BlobLoad)
        } else if input_of.is::<dialog_capability::Capability<Publish>>() {
            Some(Under::CellWrite)
        } else {
            None
        };
        let Some((kind, action)) = under.and_then(|under| self.due(under)) else {
            return self.inner.execute(input);
        };
        Resume::later(async move {
            if kind == Under::CellTaken {
                let answer = self.inner.execute(input).await;
                action(&self.inner).await;
                return answer;
            }
            action(&self.inner).await;
            self.inner.execute(input).await
        })
    }
}

/// How a [`Failing`] env answers the read of the tree node, or of the value too
/// large for its row, it was given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// The store fails to answer, however the read is asked: a backend
    /// that could not be read.
    Fails,
    /// The store answers bytes that are not the block, however the read
    /// is asked: this replica holds the block and it does not verify.
    Corrupt,
    /// No store holds the block: the local archive and the remote both
    /// answer that they do not have it.
    Absent,
    /// The local archive does not hold the block and the remote does not
    /// answer.
    Away,
    /// The local archive does not hold the block and the remote answers
    /// bytes that are not it.
    Tampered,
    /// The read is never answered: a remote that took the request and says
    /// nothing.
    Silent,
}

/// What a read says of the block `name` that is not held here while the remote
/// that has it does not answer, as a hydrating read says it.
fn unanswered(name: &Blake3Hash) -> String {
    format!("block {name} is not in the local archive and could not hydrate: no answer")
}

/// A write a [`Failing`] env answers with an error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// A write of tree nodes ([`nodes::Write`]), which is not made.
    Nodes,
    /// A write of a memory cell ([`Publish`]), which is not made.
    Cell,
    /// A write of a memory cell the store does take: its answer is lost.
    CellTaken,
}

/// A [`Provider`] wrapper whose storage does not read some tree nodes:
/// forwards every effect to the env it wraps, except a read of a node a
/// test names ([`fail`](Self::fail), [`fault`](Self::fault)), which is
/// answered as its [`Fault`] says.
///
/// This is how a test tells a store that failed, or that holds bytes
/// that do not verify, from a block that is not held: the first two must
/// fail the operation that read it, where the last is a claim passed
/// over.
///
/// Clones share the nodes, the count and the record of what was asked.
pub struct Failing<P> {
    inner: P,
    nodes: Arc<Mutex<HashMap<Blake3Hash, Fault>>>,
    failed: Arc<AtomicU64>,
    asked: Arc<Mutex<HashSet<Blake3Hash>>>,
    slow: Arc<Mutex<Option<crate::Routes>>>,
    refusing: Arc<Mutex<Option<(Refusal, u64)>>>,
}

impl<P: fmt::Debug> fmt::Debug for Failing<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Failing")
            .field("inner", &self.inner)
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}

impl<P: Clone> Clone for Failing<P> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            nodes: Arc::clone(&self.nodes),
            failed: Arc::clone(&self.failed),
            asked: Arc::clone(&self.asked),
            slow: Arc::clone(&self.slow),
            refusing: Arc::clone(&self.refusing),
        }
    }
}

impl<P> Failing<P> {
    /// Wrap `inner`, failing nothing: every read is answered as the
    /// wrapped env answers it.
    pub fn new(inner: P) -> Self {
        Self {
            inner,
            nodes: Arc::new(Mutex::new(HashMap::new())),
            failed: Arc::new(AtomicU64::new(0)),
            asked: Arc::new(Mutex::new(HashSet::new())),
            slow: Arc::default(),
            refusing: Arc::new(Mutex::new(None)),
        }
    }

    /// The env this one wraps.
    pub fn inner(&self) -> &P {
        &self.inner
    }

    /// Answer every read of a tree node no sooner than the second time it is
    /// polled, from now, and say a remote is asked: what reads one beside other
    /// work lets that go on, as a read of a remote does.
    pub fn slowly(&self)
    where
        P: dialog_common::Holds,
    {
        *self.slow.lock() = Some(crate::Routes::of(&self.inner));
    }

    /// Fail every read of the tree node `node` from now.
    pub fn fail(&self, node: Blake3Hash) {
        self.fault(node, Fault::Fails);
    }

    /// Answer every read of the tree node `node`, or of the value too large
    /// for its row that `node` names, as `fault` says from now, beside those
    /// named before.
    pub fn fault(&self, node: Blake3Hash, fault: Fault) {
        self.nodes.lock().insert(node, fault);
    }

    /// Refuse the `at`-th write of the kind `refusal` (counted from 1, from
    /// now) and every later one, as a full disk does, until
    /// [`heal`](Self::heal). A write refused once alone may be made again:
    /// a durable layer's is.
    pub fn refuse(&self, refusal: Refusal, at: u64) {
        *self.refusing.lock() = Some((refusal, at));
    }

    /// The refusal this write meets, where it is one of the `kinds`.
    fn refuses(&self, kinds: &[Refusal]) -> Option<Refusal> {
        let mut refusing = self.refusing.lock();
        let (refusal, at) = refusing.as_mut()?;
        if !kinds.contains(refusal) {
            return None;
        }
        *at = at.saturating_sub(1);
        (*at == 0).then_some(*refusal)
    }

    /// Answer every read and write again.
    pub fn heal(&self) {
        self.nodes.lock().clear();
        *self.refusing.lock() = None;
    }

    /// Every tree node a read has asked for, answered as a fault says
    /// or not: how a test learns which blocks a path reads.
    pub fn asked(&self) -> HashSet<Blake3Hash> {
        self.asked.lock().clone()
    }

    /// How many reads have been answered as the fault says.
    pub fn failed(&self) -> u64 {
        self.failed.load(Ordering::SeqCst)
    }
}

impl<P: dialog_common::Holds> dialog_common::Holds for Failing<P> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: dialog_common::Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        self.inner.held_or(key, make)
    }
}

impl<C, P> Provider<C> for Failing<P>
where
    C: Command + 'static,
    C::Input: ConditionalSend + 'static,
    C::Output: ConditionalSend + 'static,
    P: Provider<C> + ConditionalSync,
{
    fn execute(&self, input: C::Input) -> Resume<'_, C::Output> {
        let read = (&input as &dyn Any).is::<nodes::Read<CorpusNode>>();
        let hit = (&input as &dyn Any)
            .downcast_ref::<nodes::Read<CorpusNode>>()
            .and_then(|read| {
                self.asked.lock().insert(read.name.clone());
                self.nodes
                    .lock()
                    .get(&read.name)
                    .map(|fault| (*fault, read.local, read.name.clone()))
            });
        if let Some((fault, local, name)) = hit {
            use dialog_storage::DialogStorageError;
            if fault == Fault::Silent {
                self.failed.fetch_add(1, Ordering::SeqCst);
                return Resume::later(pending());
            }
            let storage = |error| Err(DialogSearchTreeError::Storage(error));
            let unverified = || {
                DialogStorageError::Verification(
                    "Retrieved bytes did not match the provided hash".into(),
                )
            };
            let answer: Result<Option<CorpusNode>, DialogSearchTreeError> = match (fault, local) {
                (Fault::Fails, _) => storage(DialogStorageError::Storage("the disk failed".into())),
                (Fault::Corrupt, _) | (Fault::Tampered, false) => storage(unverified()),
                (Fault::Absent | Fault::Silent, _) | (Fault::Away | Fault::Tampered, true) => {
                    Ok(None)
                }
                (Fault::Away, false) => storage(DialogStorageError::Storage(unanswered(&name))),
            };
            let answer: Box<dyn Any> = Box::new(answer);
            if let Ok(output) = answer.downcast::<C::Output>() {
                self.failed.fetch_add(1, Ordering::SeqCst);
                return Resume::now(*output);
            }
        }
        let hit = (&input as &dyn Any)
            .downcast_ref::<BlobLoad>()
            .and_then(|load| {
                let fault = self.nodes.lock().get(&load.digest).copied()?;
                Some((fault, load.local, load.digest.clone()))
            });
        if let Some((fault, local, name)) = hit {
            if fault == Fault::Silent {
                self.failed.fetch_add(1, Ordering::SeqCst);
                return Resume::later(pending());
            }
            let storage = |text: String| Err(ArchiveError::Storage(text));
            let answer: Result<Option<Buffer>, ArchiveError> = match (fault, local) {
                (Fault::Fails, _) => storage("the disk failed".into()),
                (Fault::Corrupt, _) | (Fault::Tampered, false) => {
                    storage("Retrieved bytes did not match the provided hash".into())
                }
                (Fault::Absent | Fault::Silent, _) | (Fault::Away | Fault::Tampered, true) => {
                    Ok(None)
                }
                (Fault::Away, false) => storage(unanswered(&name)),
            };
            let answer: Box<dyn Any> = Box::new(answer);
            if let Ok(output) = answer.downcast::<C::Output>() {
                self.failed.fetch_add(1, Ordering::SeqCst);
                return Resume::now(*output);
            }
        }
        let input_of = &input as &dyn Any;
        let refusal = if input_of.is::<nodes::Write<CorpusNode>>() {
            self.refuses(&[Refusal::Nodes])
        } else if input_of.is::<Capability<Publish>>() {
            self.refuses(&[Refusal::Cell, Refusal::CellTaken])
        } else {
            None
        };
        if let Some(refusal) = refusal {
            let full = "the disk is full".to_string();
            let answer: Box<dyn Any> = match refusal {
                Refusal::Nodes => {
                    let full = dialog_storage::DialogStorageError::Storage(full);
                    Box::new(Err::<(), _>(DialogSearchTreeError::Storage(full)))
                }
                Refusal::Cell | Refusal::CellTaken => {
                    Box::new(Err::<Version, _>(MemoryError::Storage(full)))
                }
            };
            if let Ok(output) = answer.downcast::<C::Output>() {
                self.failed.fetch_add(1, Ordering::SeqCst);
                if refusal != Refusal::CellTaken {
                    return Resume::now(*output);
                }
                let output = *output;
                return Resume::later(async move {
                    self.inner.execute(input).await;
                    output
                });
            }
        }
        let slow = self.slow.lock().clone();
        if let Some(remote) = slow.filter(|_| read) {
            return Resume::later(async move {
                remote.ask();
                yield_once().await;
                self.inner.execute(input).await
            });
        }
        self.inner.execute(input)
    }
}

/// The tree nodes of `subject`'s index that `roots` reach, by digest: each
/// root, and every node an index node among them links to, down to the
/// leaves. A root the archive does not hold is counted and not descended.
///
/// For a test harness over a volatile store, which keeps every block ever
/// written: the nodes of every root a setup step rewrote are garbage, and a
/// harness that measures memory must drop them to measure the product (see
/// `Volatile::retain_blocks`). Spilled values live in the blob store and are
/// not blocks of this catalog, so they are not in the answer.
pub async fn reachable_blocks<Env>(
    env: &Env,
    subject: &dialog_varsig::Did,
    roots: impl IntoIterator<Item = Blake3Hash>,
) -> anyhow::Result<HashSet<Blake3Hash>>
where
    Env: Provider<Get> + ConditionalSync,
{
    use dialog_corpus::{Datum, Key, State};

    let catalog = ArchiveScope::new(Subject::from(subject.clone())).index();
    let mut reachable = HashSet::new();
    let mut frontier: Vec<Blake3Hash> = roots.into_iter().collect();
    while let Some(hash) = frontier.pop() {
        if !reachable.insert(hash.clone()) {
            continue;
        }
        let Some(bytes) = catalog.clone().get(hash).perform(env).await? else {
            continue;
        };
        let node = PersistentNode::<Key, State<Datum>>::try_from(Buffer::from(bytes))?;
        if let NodeBody::Index(index) = node.body() {
            for link in index.links()? {
                if !reachable.contains(&link.node) {
                    frontier.push(link.node);
                }
            }
        }
    }
    Ok(reachable)
}

/// Drop every block of `repository`'s index that nothing live reaches: the
/// heads of `branches` and of the registry, and the trees each of them last
/// synced an upstream at (what a later merge reads as its base). For a
/// harness over a volatile store, between setup steps; see
/// [`reachable_blocks`].
#[cfg(test)]
pub(crate) async fn prune_unreachable<Env: RegistryEnv>(
    env: &Env,
    profile: &Peer<VolatileSpace>,
    repository: &Repository<Credential>,
    branches: &[&Branch],
) -> anyhow::Result<()> {
    let did = repository.did();
    let subject = repository.subject();
    let registry = subject.registry().open().perform(env).await?;
    let mut roots = Vec::new();
    for branch in branches.iter().copied().chain(once(&registry)) {
        if let Some(revision) = branch.revision() {
            roots.push(Blake3Hash::from(*revision.tree.hash()));
        }
        let tracking = subject.branch(branch.name()).tracking();
        tracking.resolve().perform(env).await?;
        for synced in tracking.content().unwrap_or_default().synced {
            roots.push(Blake3Hash::from(*synced.tree.hash()));
        }
    }
    let keep = reachable_blocks(env, &did, roots).await?;
    let keep: HashSet<String> = keep
        .into_iter()
        .map(|hash| hash.as_bytes().as_slice().to_base58())
        .collect();
    if let Some(archive) = profile.storage().volatile_archive(&did) {
        archive.retain_blocks(&did, DEFAULT_CATALOG, |digest| keep.contains(digest));
    }
    Ok(())
}

/// Land `changes` on `branch` as facts that arrive from elsewhere, a
/// replica on another release or another implementation: through the
/// machinery's commit, which neither refuses a rule body that does not
/// compile here, nor induces, nor settles successions, nor refuses a
/// reserved `dialog.` relation (a durable layer's pointer, say), as a
/// pull lands what another replica wrote. What a test of foreign or
/// older data writes with; a transaction refuses a rule body that is no
/// rule here, and a `dialog.` relation an application writes. It grants
/// nothing a pull from such a peer does not; an embedder must not call
/// it.
#[doc(hidden)]
pub async fn arrive<Env>(
    branch: &crate::Branch,
    env: &Env,
    changes: dialog_corpus::Changes,
) -> Result<crate::Revision, crate::CommitError>
where
    Env: Provider<BlobImport>
        + Provider<BlobRead>
        + Provider<Get>
        + Provider<Put>
        + Provider<Import>
        + Provider<nodes::Write<CorpusNode>>
        + ConditionalSync
        + Provider<Resolve>
        + Provider<Publish>
        + Provider<Identify>
        + Provider<Attest>
        + Provider<ArchiveLoad>
        + Provider<nodes::Read<CorpusNode>>
        + Provider<nodes::Preload<CorpusNode>>
        + Provider<BlobLoad>
        + Provider<Fork<crate::RemoteSite, Resolve>>
        + dialog_common::Holds
        + ConditionalSync
        + 'static,
{
    use futures_util::stream::iter;
    Box::pin(
        branch
            .commit(iter(changes.into_instructions()))
            .machinery()
            .perform(env),
    )
    .await
}

/// How many levels the tree `branch` stands at has, from its root to its
/// leaves, every one of which lies equally deep: what a bound on the round
/// trips of a lookup is stated by. `env` holds a whole path of the tree, as
/// one that wrote it does, or one that looked something up in it.
pub async fn levels<Env>(branch: &crate::Branch, env: &Env) -> Result<usize, DialogSearchTreeError>
where
    Env: Provider<nodes::Read<CorpusNode>> + ConditionalSync,
{
    let revision = branch.revision().expect("the branch has a revision");
    let mut open = vec![Blake3Hash::from(*revision.tree.hash())];
    let mut levels = 0;
    loop {
        let mut held = None;
        for at in open {
            let read = nodes::Read::<CorpusNode>::new(branch.subject(), at);
            held = read.perform(env).await?;
            if held.is_some() {
                break;
            }
        }
        let node = held.expect("a whole path of the tree is held");
        levels += 1;
        open = match node.body() {
            NodeBody::Index(index) if !index.is_empty() => {
                index.links()?.into_iter().map(|link| link.node).collect()
            }
            _ => return Ok(levels),
        };
    }
}

/// Hide the rules deriving `relation` (`domain/name`) from `branch`'s
/// program analysis, as the analysis would not see a cycle a peer's rules
/// close through an edge it does not model. Evaluation still follows
/// them: a read going round the cycle meets what the analysis missed.
/// Only `branch` is affected, for as long as it is held, so no other
/// test's branch is.
pub fn hide_from_analysis(branch: &crate::Branch, relation: &str) {
    let node: dialog_corpus::Entity = format!("on:{relation}")
        .parse()
        .expect("a relation names an `on:` entity");
    branch.rule_cache().hide(node);
}

/// Fail every evaluation of the recursion deriving `relation`
/// (`domain/name`) on `branch` with an
/// [`EvaluationError`](dialog_query::EvaluationError), as a fault met while a
/// rule is evaluated would: no rule a peer can write is known to raise one.
/// Only `branch` is affected, for as long as it is held.
pub fn fail_recursion(branch: &crate::Branch, relation: &str) {
    let node: dialog_corpus::Entity = format!("on:{relation}")
        .parse()
        .expect("a relation names an `on:` entity");
    branch.rule_cache().fail(node);
}

#[cfg(test)]
mod prune_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use anyhow::Result;
    use dialog_capability::Subject;
    use dialog_corpus::{Cardinality, DialogCorpusError, Exporter, Fact, Instruction, Value};
    use dialog_effects::archive::prelude::DEFAULT_CATALOG;
    use dialog_peer::helpers::{test_session_with_peer, unique_name};
    use futures_util::stream;
    use parking_lot::Mutex;
    use std::sync::Arc;

    use super::{prune_unreachable, reachable_blocks};
    use crate::{Branch, RepositoryExt as _, RepositoryMemoryExt as _};
    use dialog_common::Blake3Hash;

    /// An exporter that counts the facts it is handed, leaving the
    /// machinery's own (revision records, the branch's registration) out.
    #[derive(Clone, Default)]
    struct Count(Arc<Mutex<usize>>);

    #[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
    #[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
    impl Exporter for Count {
        async fn write(&mut self, fact: &Fact) -> Result<(), DialogCorpusError> {
            if fact.the.to_string() == "prune/field" {
                *self.0.lock() += 1;
            }
            Ok(())
        }

        async fn close(&mut self) -> Result<(), DialogCorpusError> {
            Ok(())
        }
    }

    fn assert_fact(entity: usize) -> Instruction {
        Instruction::Assert(
            Fact {
                the: "prune/field".parse().expect("a relation"),
                of: format!("user:{entity}").parse().expect("an entity"),
                is: Value::String("x".into()),
            },
            Cardinality::Many,
        )
    }

    /// After commits pruned as the harness prunes them, the store holds
    /// the reachable nodes alone, and a session that remembers nothing
    /// (its caches cold, so every node comes from the store) reads every
    /// fact back and opens the registry.
    #[dialog_common::test]
    async fn it_prunes_only_what_nothing_reaches() -> Result<()> {
        const COMMITS: usize = 250;
        let (operator, profile) = test_session_with_peer().await;
        let name = unique_name("prune");
        let repo = profile
            .space(name.clone())
            .open()
            .perform(&operator)
            .await?;
        let main = repo.branch("main").open().perform(&operator).await?;
        for i in 0..COMMITS {
            main.commit(stream::iter(vec![assert_fact(i)]))
                .perform(&operator)
                .await?;
            if i % 100 == 99 {
                prune_unreachable(&operator, &profile, &repo, &[&main]).await?;
            }
        }
        prune_unreachable(&operator, &profile, &repo, &[&main]).await?;

        let did = repo.did();
        let registry = repo.subject().registry().open().perform(&operator).await?;
        let roots = [&main, &registry]
            .into_iter()
            .filter_map(Branch::revision)
            .map(|revision| Blake3Hash::from(*revision.tree.hash()));
        let reachable = reachable_blocks(&operator, &did, roots).await?;
        let mut held = 0;
        profile
            .storage()
            .volatile_archive(&did)
            .expect("the space is mounted")
            .retain_blocks(&did, DEFAULT_CATALOG, |_| {
                held += 1;
                true
            });
        assert_eq!(
            held,
            reachable.len(),
            "the store holds the reachable nodes alone"
        );
        assert!(
            reachable.len() > 1,
            "more than a root was kept: {}",
            reachable.len()
        );

        let device = profile
            .session(b"device")
            .space(profile.state())
            .allow(Subject::any())
            .await?;
        let local = profile.space(name).open().perform(&device).await?;
        let cold = local.branch("main").open().perform(&device).await?;
        let count = Count::default();
        cold.export(count.clone()).perform(&device).await?;
        assert_eq!(
            *count.0.lock(),
            COMMITS,
            "every fact reads back from the store"
        );
        let feature = local.branch("feature").open().perform(&device).await?;
        feature.set_upstream(&cold).perform(&device).await?;
        feature
            .pull(crate::Download::MinimalRanges)
            .perform(&device)
            .await?;
        assert_eq!(feature.revision(), cold.revision());
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::future::{join3, pending, select};
    use tokio::sync::oneshot;

    fn held() -> Mutex<Rounds> {
        Mutex::new(Rounds {
            held: true,
            ..Rounds::default()
        })
    }

    async fn fetch(rounds: &Mutex<Rounds>, block: &[u8]) {
        let round = InRound::fetching(rounds, &Blake3Hash::hash(block)).expect("a new block");
        round.answered(ready(())).await;
    }

    /// Work beside a fetch may read the local store first, for longer than
    /// the round is looked at. What it fetches then is of the same round.
    #[dialog_common::test]
    async fn it_waits_for_a_local_read_before_it_ends_a_round() {
        let rounds = held();
        let (done, waits) = oneshot::channel();
        // Answered from elsewhere, as by the thread that reads a file.
        let elsewhere = async {
            for _ in 0..SETTLED * 4 {
                look_away().await;
            }
            let _ = done.send(());
        };
        let slow = async {
            let _ = Beside::run(&rounds, waits).await;
            fetch(&rounds, b"after the read").await;
        };
        join3(fetch(&rounds, b"at once"), slow, elsewhere).await;
        assert_eq!(rounds.lock().answered, 1);
    }

    /// A read nobody waits for any more does not hold the round open.
    #[dialog_common::test]
    async fn it_ends_a_round_beside_a_read_that_was_dropped() {
        let rounds = held();
        let mut read = Box::pin(Beside::run(&rounds, pending::<()>()));
        select(&mut read, pin!(look_away())).await;
        drop(read);
        fetch(&rounds, b"block").await;
        assert_eq!(rounds.lock().answered, 1);
    }

    /// A read that is answered, and that its reader has not come back to,
    /// does not hold the round open: the reader may wait for the round.
    #[dialog_common::test]
    async fn it_ends_a_round_beside_a_read_its_reader_left() {
        let rounds = held();
        let (done, waits) = oneshot::channel::<()>();
        let mut read = Box::pin(Beside::run(&rounds, waits));
        select(&mut read, pin!(look_away())).await;
        let _ = done.send(());
        fetch(&rounds, b"block").await;
        assert_eq!(rounds.lock().answered, 1);
        let _ = read.await;
    }
}
