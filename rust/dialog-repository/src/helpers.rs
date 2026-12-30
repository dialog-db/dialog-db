use dialog_corpus::tree::{CorpusCache, CorpusNode};
use dialog_corpus::{FetchBudget, Speculation};
use dialog_effects::archive::ArchiveError;
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::blob::Load as BlobLoad;
use dialog_search_tree::DialogSearchTreeError;
use dialog_search_tree::nodes;
use std::any::{Any, type_name};
use std::collections::BTreeMap;
use std::fmt;
use std::future::{Future, pending, poll_fn};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use dialog_capability::{Capability, Command, Policy as _, Provider, Resume, Subject};
use dialog_common::time::sleep;
use dialog_common::{Blake3Hash, Buffer, ConditionalSend, ConditionalSync};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::archive::{Get, Import};
use dialog_search_tree::{NodeBody, PersistentNode};
use parking_lot::Mutex;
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

/// Fill `branch` with what a tonk profile's persona branch carries, at a
/// scale that makes a cold clone do real work.
///
/// Modelled on what a real profile carries (see `tonk-account` and
/// `onboarding.rs`), which is SMALL: a few delegations -- passkey
/// recovery, persona recovery, device grants -- each decomposing into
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
pub async fn fill_persona_branch<Env>(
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
    /// the program can go no further, then all that is held is made, and
    /// once all of it is here the answers are given, in `order`. Returns how
    /// many blocks each round fetched, one asked for twice counted once.
    ///
    /// Unlike [`fetch_chain`](Self::fetch_chain), this does not count two
    /// reads as two because chance answered one of them first. Nor does
    /// how soon the store answers decide what the program finds answered
    /// when it looks. What it asks for may still depend on the order of the
    /// answers, and so may the trips, so a test asks in each ([`Order::ALL`]).
    ///
    /// Two things still make the count vary: another tree, so a test builds
    /// its own from a fixed seed, and a program that itself asks in another
    /// order from run to run.
    ///
    /// That a program can go no further is seen by looking, so it goes by
    /// time in four cases:
    ///
    /// - A wait of some 6 ms with no effect running and nothing waking the
    ///   program, as for a timer, ends a round. Where no read is held then,
    ///   no round can end, and it panics after some 4 s.
    /// - So does a local read that takes 200 ms.
    /// - A remote read that takes 4 s loses its turn, and is answered once it
    ///   is here.
    /// - A timer that wakes the program every few milliseconds keeps the
    ///   round open, and the count never ends.
    ///
    /// The first three, where a read is held, can put one that waited for
    /// nothing in a round of its own, which counts a trip too many.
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

    /// How many rounds the [`rounds`](Self::rounds) that is under way has
    /// answered: what is run inside of it tells its own trips by the
    /// difference. None once it is over.
    pub fn rounds_so_far(&self) -> usize {
        self.gate.rounds_so_far()
    }

    /// Fetch nothing ahead of what is read: the wrapped peer's fetch budget
    /// becomes zero, and stays so for every other handle of that peer.
    ///
    /// Refusing each hint instead is a state no peer is in: a read hears that
    /// hints are taken, offers its next rows as hints, and looks ahead no
    /// more once the first is refused. At a budget of zero it hears that they
    /// are not, and asks for the rows it holds itself, together.
    pub async fn on_demand(self) -> Self
    where
        P: Provider<Speculation>,
    {
        let queue = Provider::<Speculation>::execute(&self.inner, ()).await;
        queue.set_budget(FetchBudget::ZERO);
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

    /// Clear the tally, the observed concurrency and the fetched blocks. No
    /// fetch may be in flight.
    pub fn reset(&self) {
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
            let _zz = ZzNamed::new(name);
            return self.inner.execute(input).await;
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
        let zz_far = fetched.is_some() && ZZFAR.load(Ordering::SeqCst);
        if fetched.is_some() {
            ZZASKED.fetch_add(1, Ordering::SeqCst);
        }
        let running = self.gate.begin(fetched).await;
        let zz_named = ZzNamed::new(name);
        if zz_far {
            sleep(Duration::from_millis(20)).await;
        }
        if let Some(asked) = &self.late
            && asked.fetch_add(1, Ordering::Relaxed) % 2 == 0
        {
            sleep(Duration::from_millis(1)).await;
        }
        let output = self.inner.execute(input).await;
        if name == type_name::<crate::Hydrate>()
            && let Some(Ok(Some(block))) =
                (&output as &dyn Any).downcast_ref::<<crate::Hydrate as Command>::Output>()
        {
            if std::env::var("ZZBLOCK").is_ok() {
                zz_show(
                    self.gate.rounds_so_far(),
                    &dialog_common::Buffer::from(block.to_vec()),
                );
            }
            let mut fetched = self.fetched.lock();
            if !fetched.iter().any(|held| held == block) {
                fetched.push(block.clone());
            }
        }
        drop(zz_named);
        running.answered().await;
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
        } else if input_of.is::<Capability<Publish>>() {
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
    /// The local archive does not hold the block, and a read that may fetch
    /// it is answered as the wrapped env answers it.
    Unheld,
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
fn unanswered(name: &Blake3Hash) -> dialog_effects::Rejection {
    dialog_effects::Rejection::unavailable(format!(
        "block {name} is not in the local archive and could not hydrate: no answer"
    ))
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
    fetched: Arc<AtomicU64>,
    asked: Arc<Mutex<HashSet<Blake3Hash>>>,
    slow: Arc<Mutex<Option<crate::Routes>>>,
    refusing: Arc<Mutex<Option<(Refusal, u64)>>>,
    /// What this env holds itself, where it is [`cold`](Self::cold).
    handles: Option<Arc<Mutex<HashMap<String, dialog_common::Held>>>>,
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
            fetched: Arc::clone(&self.fetched),
            asked: Arc::clone(&self.asked),
            slow: Arc::clone(&self.slow),
            refusing: Arc::clone(&self.refusing),
            handles: self.handles.clone(),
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
            fetched: Arc::new(AtomicU64::new(0)),
            asked: Arc::new(Mutex::new(HashSet::new())),
            slow: Arc::default(),
            refusing: Arc::new(Mutex::new(None)),
            handles: None,
        }
    }

    /// [`new`](Self::new), with none of what the wrapped env holds warm: a
    /// block that env read or wrote before is asked for again, as after a
    /// restart. Without this, a block that a [`Fault`] says is not here is
    /// answered from the caches of the env that wrote it.
    pub fn cold(inner: P) -> Self {
        Self {
            handles: Some(Arc::new(Mutex::new(HashMap::new()))),
            ..Self::new(inner)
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

    /// The requests so far for a block set to fail that asked a remote for it
    /// too, and not the local archive alone.
    pub fn fetched(&self) -> u64 {
        self.fetched.load(Ordering::SeqCst)
    }
}

impl<P: dialog_common::Holds> dialog_common::Holds for Failing<P> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        match &self.handles {
            Some(handles) => handles.lock().get(key).cloned(),
            None => self.inner.held(key),
        }
    }

    fn hold(&self, key: String, handle: dialog_common::Held) {
        match &self.handles {
            Some(handles) => {
                handles.lock().insert(key, handle);
            }
            None => self.inner.hold(key, handle),
        }
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        match &self.handles {
            Some(handles) => handles
                .lock()
                .entry(key.to_string())
                .or_insert_with(make)
                .clone(),
            None => self.inner.held_or(key, make),
        }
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
            })
            .filter(|(fault, local, _)| *local || *fault != Fault::Unheld);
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
                (Fault::Absent | Fault::Silent | Fault::Unheld, _)
                | (Fault::Away | Fault::Tampered, true) => Ok(None),
                (Fault::Away, false) => storage(DialogStorageError::Rejected(unanswered(&name))),
            };
            let answer: Box<dyn Any> = Box::new(answer);
            if let Ok(output) = answer.downcast::<C::Output>() {
                self.failed.fetch_add(1, Ordering::SeqCst);
                self.fetched.fetch_add(u64::from(!local), Ordering::SeqCst);
                return Resume::now(*output);
            }
        }
        let hit = (&input as &dyn Any)
            .downcast_ref::<BlobLoad>()
            .and_then(|load| {
                let fault = self.nodes.lock().get(&load.digest).copied()?;
                Some((fault, load.local, load.digest.clone()))
            })
            .filter(|(fault, local, _)| *local || *fault != Fault::Unheld);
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
                (Fault::Absent | Fault::Silent | Fault::Unheld, _)
                | (Fault::Away | Fault::Tampered, true) => Ok(None),
                (Fault::Away, false) => Err(ArchiveError::Rejected(unanswered(&name))),
            };
            let answer: Box<dyn Any> = Box::new(answer);
            if let Ok(output) = answer.downcast::<C::Output>() {
                self.failed.fetch_add(1, Ordering::SeqCst);
                self.fetched.fetch_add(u64::from(!local), Ordering::SeqCst);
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

fn zz_key(key: &[u8]) -> String {
    let words: String = key
        .iter()
        .skip(1)
        .map(|b| {
            if b.is_ascii_graphic() {
                *b as char
            } else {
                ' '
            }
        })
        .collect();
    let words: Vec<&str> = words.split(' ').filter(|w| w.len() > 1).collect();
    let words: String = words.join(" ").chars().take(46).collect();
    format!(
        "{}/{}",
        key.first().map_or("-".into(), |it| ["E", "A", "V", "H"]
            .get(*it as usize)
            .map_or(it.to_string(), |s| s.to_string())),
        words
    )
}

fn zz_show(round: usize, block: &dialog_common::Buffer) {
    use dialog_search_tree::NodeBody;
    let Ok(node) = dialog_corpus::tree::CorpusNode::try_from(block.clone()) else {
        println!("ZZB round {round} value");
        return;
    };
    let id = node.hash().to_string();
    let id = &id[id.len() - 6..];
    match node.body() {
        NodeBody::Index(index) => {
            println!(
                "ZZB round {round} {id} INDEX pending {}",
                index.novelty_len()
            );
            for link in index.links().unwrap() {
                let it = link.node.to_string();
                println!(
                    "ZZB       {} from {}",
                    &it[it.len() - 6..],
                    zz_key(link.separator.as_ref())
                );
            }
        }
        NodeBody::Segment(leaf) => println!(
            "ZZB round {round} {id} leaf {} .. {}",
            zz_key(&leaf.first_key::<dialog_corpus::Key>().unwrap()),
            zz_key(&leaf.last_key::<dialog_corpus::Key>().unwrap())
        ),
    }
}

pub(crate) static ZZFAR: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Remote reads of a block begun, one block asked for twice counted twice.
pub(crate) static ZZASKED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

pub(crate) static ZZNAMES: Mutex<std::collections::BTreeMap<&'static str, i64>> =
    parking_lot::const_mutex(std::collections::BTreeMap::new());
struct ZzNamed(&'static str);
impl ZzNamed {
    fn new(name: &'static str) -> Self {
        *ZZNAMES.lock().entry(name).or_insert(0) += 1;
        Self(name)
    }
}
impl Drop for ZzNamed {
    fn drop(&mut self) {
        *ZZNAMES.lock().entry(self.0).or_insert(0) -= 1;
    }
}
