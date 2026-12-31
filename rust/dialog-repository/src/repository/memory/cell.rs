use crate::{Publish, PublishError, Resolve, ResolveError, RetainPublish, RetainResolve, Retract};
use dialog_capability::{Capability, Did};
use dialog_common::ConditionalSync;
use dialog_common::time::{self, Duration, SystemTime};
use dialog_effects::memory::prelude::CellScope;
use dialog_effects::memory::{self, Edition, Version};
use dialog_storage::{CborEncoder, DialogStorageError, Encoder};
use parking_lot::{Mutex, RwLock};
use serde::{Serialize, de::DeserializeOwned};
use std::fmt::Debug;
use std::sync::Arc;

/// An edition and when this replica last observed it.
///
/// The stamp is this replica's own reading of its clock at the moment
/// the value was confirmed — a resolve that answered, or a publish that
/// landed — not anything a writer minted. It says how old our knowledge
/// is, which is what a caller weighing "refresh, or act on what I hold"
/// needs to know.
///
/// It is an observation, never an input to correctness: a version is
/// what decides whether a write may land, and a clock that jumps must
/// not be able to change that. The cost of a stamp read wrongly is one
/// refresh paid or skipped.
#[derive(Debug, Clone)]
pub struct Observed<T> {
    /// The edition observed.
    pub edition: Edition<T>,
    /// When this replica confirmed it.
    pub at: SystemTime,
}

impl<T> Observed<T> {
    /// Stamp `edition` as observed now.
    pub fn now(edition: Edition<T>) -> Self {
        Self {
            edition,
            at: time::now(),
        }
    }

    /// How long ago this was observed.
    pub fn age(&self) -> Age {
        match time::now().duration_since(self.at) {
            Ok(elapsed) => Age::Since(elapsed),
            Err(_) => Age::Unknown,
        }
    }
}

/// How old a cached value's observation is.
///
/// Three answers, not two: a caller that treats "never observed" and "a
/// clock that moved" alike still gets the safe reading from
/// [`is_fresher_than`](Age::is_fresher_than), while one that meters or
/// logs can tell them apart. Collapsing them into an absent duration
/// hid a real distinction behind a value that is easy to misread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Age {
    /// Nothing is cached, so nothing has been observed.
    Unobserved,
    /// Observed this long ago.
    Since(Duration),
    /// Observed, but the clock has moved backwards since, so how long
    /// ago cannot be said.
    Unknown,
}

impl Age {
    /// Whether the observation is newer than `limit`.
    ///
    /// False for anything that is not a duration we can vouch for, so a
    /// caller asking "may I act on what I hold?" is told no when the
    /// answer is unknown.
    pub fn is_fresher_than(&self, limit: Duration) -> bool {
        matches!(self, Age::Since(elapsed) if *elapsed < limit)
    }

    /// The elapsed time, when it is known.
    pub fn elapsed(&self) -> Option<Duration> {
        match self {
            Age::Since(elapsed) => Some(*elapsed),
            Age::Unobserved | Age::Unknown => None,
        }
    }
}

/// Cached [`Observed`] edition behind a shared lock.
pub type SharedState<T> = Arc<RwLock<Option<Observed<T>>>>;

/// Typed cache over shared state. Handles encode/decode and cache updates.
#[derive(Debug)]
pub struct Cache<T, Codec: Clone = CborEncoder> {
    /// The encoder used to serialize values written to the cell.
    pub codec: Codec,
    /// Shared state holding the last-known edition for this cell.
    pub state: SharedState<T>,
    /// The order the store applied the requests of this cell in, as far
    /// as their answers tell it. Locked before `state`, which is written
    /// while it is held.
    pub order: Arc<Mutex<RequestOrder>>,
    /// The cache that several cells of one name tell what the store
    /// answered them, beside what each holds for itself. `None` for a cell
    /// that tells no other.
    pub told: Option<Arc<Cache<T, Codec>>>,
}

/// What a cell knows of the order its store applied its requests in.
///
/// The clones of a cell share one cache and make their requests at the
/// same time, and a store may answer them in another order than it
/// applied them: the answer of a write can arrive after that of the write
/// built on it, and a read can answer what a write has replaced since.
/// Such an answer must not take the place of a newer one, or a read after
/// a write that landed does not find it.
///
/// A version is the hash of a content, so two of them do not say which is
/// newer. What does is each write that landed: it names the version it
/// replaces, so it began after the write that put that one there.
///
/// Every write of a head puts a content of its own, and for those the
/// order is exact. Of a cell emptied and filled again while older requests
/// are out, an empty answer does not say which time it found the cell
/// empty: the cache can then hold the older state, as it can hold one
/// another process has replaced, until the cell is next resolved. No write
/// lands on it: a publish names the version it replaces.
#[derive(Debug, Default)]
pub struct RequestOrder {
    /// Counts the requests begun and the writes landed.
    clock: u64,
    /// When the last request began that answered what the cache holds.
    since: u64,
    /// When a request out began: apart from the others, as it is mostly
    /// the only one, and a list of one would be allocated for each cell.
    out: Option<u64>,
    /// When each other request out began: empty where `out` is `None`.
    others: Vec<u64>,
    /// The writes that landed, each kept while a request is out that began
    /// before its answer.
    landed: Vec<Landed>,
}

/// A write that landed, as [`RequestOrder`] keeps it.
#[derive(Debug)]
struct Landed {
    /// The version it replaced; `None`: the cell was empty.
    replaced: Option<Version>,
    /// The version it put there; `None`: it emptied the cell.
    put: Option<Version>,
    /// When it began.
    began: u64,
    /// When its answer arrived.
    answered: u64,
}

impl RequestOrder {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    /// Note a request begun now, and say when that is.
    fn begin(&mut self) -> u64 {
        let began = self.tick();
        if self.out.is_none() {
            self.out = Some(began);
        } else {
            self.others.push(began);
        }
        began
    }

    /// Drop the request that began at `began`, and each write no request
    /// still out asks about.
    fn end(&mut self, began: u64) {
        if self.out == Some(began) {
            self.out = self.others.pop();
        } else {
            self.others.retain(|other| *other != began);
        }
        let oldest = self.out.iter().chain(&self.others).min();
        self.landed
            .retain(|write| oldest.is_some_and(|began| *began < write.answered));
    }
}

/// One request of a cell to its store, from before it is made until its
/// answer is taken into the cache, or is dropped with this.
pub(super) struct Request<T, Codec: Clone> {
    cache: Cache<T, Codec>,
    began: u64,
    /// When it began by the order of the cache this one tells.
    told: Option<u64>,
}

impl<T, Codec: Clone> Request<T, Codec> {
    /// This request as the cache told of it counts it: a request of its
    /// own there, so the answers of all the cells that tell that cache are
    /// put in the order the store applied them in.
    fn told(&mut self) -> Option<Self> {
        let cache = self.cache.told.as_deref()?.clone();
        let began = self.told.take()?;
        Some(Self {
            cache,
            began,
            told: None,
        })
    }
}

impl<T: Clone, Codec: Clone> Request<T, Codec> {
    /// The store answered a read with `edition`, `None` for an empty cell.
    ///
    /// Not held when a write replaced it while the read was out, or when
    /// the cache holds the answer of a request begun after this one: what
    /// is held is then as new as anything this read is asked for.
    pub(super) fn read(mut self, edition: Option<Edition<T>>) {
        if let Some(told) = self.told() {
            told.read(edition.clone());
        }
        let mut order = self.cache.order.lock();
        let found = edition.as_ref().map(|edition| &edition.version);
        let replaced = (order.landed.iter())
            .any(|write| write.answered > self.began && write.replaced.as_ref() == found);
        if replaced || order.since > self.began {
            return;
        }
        order.since = self.began;
        *self.cache.state.write() = edition.map(Observed::now);
    }

    /// The store replaced the version `from` by `edition`, each `None` for
    /// an empty cell.
    ///
    /// Not held when a write begun after this one replaced what this one
    /// put, or put again what this one replaced, since that one came
    /// after. Nor when the cache holds what a request begun after this one
    /// found, unless that is the version this one replaced.
    pub(super) fn landed(mut self, from: Option<Version>, edition: Option<Edition<T>>) {
        if let Some(told) = self.told() {
            told.landed(from.clone(), edition.clone());
        }
        let mut order = self.cache.order.lock();
        let mut state = self.cache.state.write();
        let to = edition.as_ref().map(|edition| edition.version.clone());
        let followed = (order.landed.iter())
            .any(|write| write.began > self.began && (write.replaced == to || write.put == from));
        let held = state.as_ref().map(|held| &held.edition.version);
        let passed = followed || (order.since > self.began && held != from.as_ref());
        // Only a request still out asks what landed.
        if from != to && !order.others.is_empty() {
            let answered = order.tick();
            order.landed.push(Landed {
                replaced: from,
                put: to,
                began: self.began,
                answered,
            });
        }
        if !passed {
            order.since = order.since.max(self.began);
            *state = edition.map(Observed::now);
        }
    }
}

impl<T, Codec: Clone> Drop for Request<T, Codec> {
    fn drop(&mut self) {
        drop(self.told());
        self.cache.order.lock().end(self.began);
    }
}

impl<T, Codec: Clone> Cache<T, Codec> {
    /// A request about to be made of the store this caches a cell of.
    pub(super) fn request(&self) -> Request<T, Codec> {
        let began = self.order.lock().begin();
        let told = self.told.as_ref().map(|told| told.order.lock().begin());
        Request {
            began,
            told,
            cache: self.clone(),
        }
    }

    /// How long ago this cell's value was confirmed.
    ///
    /// Reads only the stamp, so it asks nothing of `T`: a caller
    /// weighing a refresh should not have to be able to clone the value
    /// to ask how old it is.
    pub fn age(&self) -> Age {
        self.state
            .read()
            .as_ref()
            .map_or(Age::Unobserved, |o| o.age())
    }
}

impl<T, Codec: Clone> Clone for Cache<T, Codec> {
    fn clone(&self) -> Self {
        Self {
            codec: self.codec.clone(),
            state: Arc::clone(&self.state),
            order: Arc::clone(&self.order),
            told: self.told.clone(),
        }
    }
}

impl<T> Default for Cache<T> {
    /// A cache holding nothing, that tells no other.
    fn default() -> Self {
        Self {
            codec: CborEncoder,
            state: SharedState::default(),
            order: Arc::default(),
            told: None,
        }
    }
}

impl<T: Clone, Codec: Clone> Cache<T, Codec> {
    /// Read the cached content.
    pub fn content(&self) -> Option<T> {
        self.state
            .read()
            .as_ref()
            .map(|o| o.edition.content.clone())
    }

    /// Read the full cached edition.
    pub fn edition(&self) -> Option<Edition<T>> {
        self.state.read().as_ref().map(|o| o.edition.clone())
    }

    /// Read just the cached version.
    pub fn version(&self) -> Option<Version> {
        self.state
            .read()
            .as_ref()
            .map(|o| o.edition.version.clone())
    }

    /// Whether the cached edition is at `version` (`None`: nothing cached),
    /// asked without cloning either.
    pub(crate) fn is_at(&self, version: Option<&Version>) -> bool {
        self.state.read().as_ref().map(|o| &o.edition.version) == version
    }

    /// Update the cache with a new edition, observed now.
    pub fn update(&self, edition: Edition<T>) {
        let mut order = self.order.lock();
        order.since = order.tick();
        *self.state.write() = Some(Observed::now(edition));
    }

    /// Clear the cache.
    pub fn clear(&self) {
        let mut order = self.order.lock();
        order.since = order.tick();
        *self.state.write() = None;
    }
}

impl<T, Codec> Cache<T, Codec>
where
    T: DeserializeOwned + ConditionalSync,
    Codec: Encoder + Clone,
{
    /// Decode bytes into a typed value.
    pub async fn decode(&self, bytes: &[u8]) -> Result<T, ResolveError> {
        self.codec.decode(bytes).await.map_err(|error| {
            let error: DialogStorageError = error.into();
            ResolveError::Decode(error.to_string())
        })
    }
}

impl<T, Codec> Cache<T, Codec>
where
    T: DeserializeOwned + Clone + ConditionalSync,
    Codec: Encoder + Clone,
{
    /// Take what `request`, a read, was answered with, decoding the
    /// content. An empty edition clears the cache.
    pub(super) async fn apply(
        &self,
        request: Request<T, Codec>,
        edition: Option<memory::Edition<Vec<u8>>>,
    ) -> Result<(), ResolveError> {
        self.apply_checked(request, edition, |_| Ok(())).await
    }

    /// [`apply`](Self::apply) an edition whose content `check` accepts.
    /// What it refuses never enters the cache, which every clone of the
    /// cell shares: the cache keeps what it held.
    pub(super) async fn apply_checked(
        &self,
        request: Request<T, Codec>,
        edition: Option<memory::Edition<Vec<u8>>>,
        check: fn(&T) -> Result<(), ResolveError>,
    ) -> Result<(), ResolveError> {
        request.read(self.accept(edition, check).await?);
        Ok(())
    }

    /// `edition` decoded, where `check` accepts its content.
    pub(super) async fn accept(
        &self,
        edition: Option<memory::Edition<Vec<u8>>>,
        check: fn(&T) -> Result<(), ResolveError>,
    ) -> Result<Option<Edition<T>>, ResolveError> {
        let Some(raw) = edition else {
            return Ok(None);
        };
        let content = self.decode(&raw.content).await?;
        check(&content)?;
        Ok(Some(memory::Edition {
            content,
            version: raw.version,
        }))
    }
}

impl<T, Codec> Cache<T, Codec>
where
    T: Serialize + ConditionalSync + Debug,
    Codec: Encoder<Bytes = Vec<u8>> + Clone,
{
    /// Encode a value into bytes.
    pub async fn encode(&self, value: &T) -> Result<Vec<u8>, PublishError> {
        let (_hash, content) = self.codec.encode(value).await.map_err(|error| {
            let error: DialogStorageError = error.into();
            PublishError::Encode(error.to_string())
        })?;
        Ok(content)
    }
}

/// A transactional memory cell that stores a typed value with edition tracking.
///
/// `Cell<T>` wraps a capability chain (`Subject -> Memory -> Space -> Cell`) and
/// manages its own cached value + edition internally. This eliminates the need
/// for callers to thread editions through publish/resolve calls.
///
/// The cached state is stored behind `Arc<RwLock<>>`, so clones share state
/// and writes propagate to all references.
///
/// - [`get`](Cell::get) reads the cache synchronously, returning a cloned `T`
/// - [`resolve`](Cell::resolve) returns a [`Resolve`] command to fetch from env
/// - [`publish`](Cell::publish) returns a [`Publish`] command to write a value
#[derive(Debug, Clone)]
pub struct Cell<T, Codec: Clone = CborEncoder> {
    capability: CellScope,
    cache: Cache<T, Codec>,
}

impl<T> Cell<T> {
    /// Returns the name of this cell.
    pub fn name(&self) -> &str {
        self.capability.cell_name()
    }

    /// Whether `other` is a handle of this very cell.
    pub(crate) fn is(&self, other: &Self) -> bool {
        let place = |cell: &Self| {
            let place = &cell.capability;
            (place.subject().clone(), place.space_name().to_string())
        };
        self.name() == other.name() && place(self) == place(other)
    }

    /// How long ago this replica confirmed this cell's value.
    ///
    /// For a cell read over the network, this is how stale the local
    /// answer is, which is what a caller weighing another round trip
    /// against acting on what it holds needs to know.
    pub fn age(&self) -> Age {
        self.cache.age()
    }
}

impl<T> From<CellScope> for Cell<T> {
    fn from(capability: CellScope) -> Self {
        Self {
            capability,
            cache: Cache::default(),
        }
    }
}

impl<T> Cell<T> {
    /// This cell, telling `cache` too what the store answers it.
    ///
    /// For what several cells of one name learn between them: each keeps
    /// what it was itself last answered, and `cache` holds the newest any
    /// of them was. A cell that is dropped, or was answered long ago,
    /// takes nothing from it.
    pub(crate) fn telling(mut self, cache: &Arc<Cache<T>>) -> Self {
        self.cache.told = Some(cache.clone());
        self
    }
}

impl<T, Codec: Clone> Cell<T, Codec>
where
    T: Clone,
{
    /// Read the cached value without hitting env.
    /// Returns `None` if the cell has not been resolved or published yet.
    pub fn content(&self) -> Option<T> {
        self.cache.content()
    }

    /// Read `read` off the cached value without cloning it.
    /// Returns `None` if the cell has not been resolved or published yet.
    pub(crate) fn read<R>(&self, read: impl FnOnce(&T) -> R) -> Option<R> {
        let state = self.cache.state.read();
        state
            .as_ref()
            .map(|observed| read(&observed.edition.content))
    }

    /// Read the cached edition (content + version) without hitting env.
    /// Returns `None` if the cell has not been resolved or published yet.
    pub fn edition(&self) -> Option<Edition<T>> {
        self.cache.edition()
    }

    /// Whether the cached edition is at `version` (`None`: nothing cached),
    /// asked without cloning either.
    pub fn is_at(&self, version: Option<&memory::Version>) -> bool {
        self.cache.is_at(version)
    }

    /// The version of the cached edition, without cloning its content.
    /// `None` if the cell has not been resolved or published yet.
    pub fn version(&self) -> Option<memory::Version> {
        self.cache.version()
    }

    /// Reset the in-memory cache to a known edition, without hitting the
    /// backend. Used to restore cache state across sessions.
    pub fn reset(&self, edition: Edition<T>) {
        self.cache.update(edition);
    }

    /// Ask `check` about the cached content in place, without cloning it.
    /// `None` if the cell has not been resolved or published yet.
    pub(crate) fn inspect<R>(&self, check: impl FnOnce(&T) -> R) -> Option<R> {
        self.cache
            .state
            .read()
            .as_ref()
            .map(|observed| check(&observed.edition.content))
    }

    /// Capture this cell's current version as a [`Checkpoint`] to publish
    /// against later.
    ///
    /// The read-modify-write guard. A caller that reads the cell, computes a
    /// new value over some `await`s, then writes it back, should `checkpoint()`
    /// up front and publish through the checkpoint. The checkpoint remembers
    /// the version current *now*; [`Checkpoint::publish`] CAS's against it, so
    /// if a concurrent write advanced the cell in the meantime the publish
    /// fails with
    /// [`VersionMismatch`](dialog_effects::memory::MemoryError::VersionMismatch)
    /// rather than reading the now-advanced version live and silently
    /// clobbering that write.
    ///
    /// Unlike a detached copy, a checkpoint shares this cell's cache: a
    /// successful publish through it advances this cell (and every clone), so
    /// there is nothing to copy back. See `Branch::pull`.
    pub fn checkpoint(&self) -> Checkpoint<T, Codec> {
        self.checkpoint_at(self.cache.version())
    }

    /// A [`Checkpoint`] at `expected`, a version this cell was read at
    /// earlier (see [`edition`](Self::edition)): for a writer that read
    /// the cell when it began and publishes against what it read, not
    /// against whatever the cell holds when it is ready to publish.
    pub(crate) fn checkpoint_at(&self, expected: Option<Version>) -> Checkpoint<T, Codec> {
        Checkpoint {
            cell: self.clone(),
            expected,
        }
    }

    /// Returns the subject DID from the capability chain.
    pub fn subject(&self) -> &Did {
        self.capability.subject()
    }
}

impl<T, Codec> Cell<T, Codec>
where
    T: DeserializeOwned + ConditionalSync,
    Codec: Encoder + Clone,
{
    /// Create a command to fetch the cell value from env.
    ///
    /// Call `.perform(&env)` for local, or `.fork(&address).perform(&env)`
    /// for remote.
    pub fn resolve(&self) -> Resolve<T, Codec> {
        Resolve {
            effect: self.capability.clone().resolve(),
            cache: self.cache.clone(),
        }
    }

    /// The capability to follow this cell as it changes: what it holds
    /// when the watch begins, then each state it takes.
    ///
    /// Perform it where the cell is held, `.fork(&address)` for a remote
    /// one, and read each state's content with [`decode`](Self::decode).
    pub fn watch(&self) -> Capability<memory::Watch> {
        self.capability.watch()
    }

    /// Read `bytes`, a state of this cell as a watch delivers it, as the
    /// cell's content.
    pub async fn decode(&self, bytes: &[u8]) -> Result<T, ResolveError> {
        self.cache.decode(bytes).await
    }
}

impl<T, Codec> Cell<T, Codec>
where
    T: Serialize + Clone,
    Codec: Clone,
{
    /// Create a command to publish a new value to this cell.
    ///
    /// The CAS precondition is the cache's *current* version at perform time:
    /// "overwrite whatever the cell holds now". For a write computed from a
    /// value read earlier, [`checkpoint`](Self::checkpoint) the cell first and
    /// publish through the checkpoint, so a concurrent write makes the CAS fail
    /// rather than silently win.
    ///
    /// Call `.perform(&env)` for local, or `.fork(&address).perform(&env)`
    /// for remote.
    pub fn publish(&self, content: T) -> Publish<T, Codec> {
        Publish {
            capability: self.capability.clone(),
            cache: self.cache.clone(),
            content,
        }
    }
}

impl<T, Codec> Cell<T, Codec>
where
    T: Clone,
    Codec: Clone,
{
    /// Create a command to empty this cell.
    ///
    /// The CAS precondition is the cache's current version, so a cell
    /// that has not been resolved has nothing to retract and says so
    /// rather than removing whatever the backend happens to hold.
    ///
    /// Call `.perform(&env)` to run it.
    pub fn retract(&self) -> Retract<T, Codec> {
        Retract {
            capability: self.capability.clone(),
            cache: self.cache.clone(),
        }
    }
}

/// A cell paired with the version it held when the checkpoint was taken.
///
/// Created by [`Cell::checkpoint`]. Publishing through it CAS's against the
/// checkpointed version rather than the cell's live version, so a write
/// computed from a value read at checkpoint time fails (rather than silently
/// clobbers) if a concurrent write advanced the cell in the meantime.
pub struct Checkpoint<T, Codec: Clone = CborEncoder> {
    cell: Cell<T, Codec>,
    expected: Option<Version>,
}

impl<T, Codec> Checkpoint<T, Codec>
where
    T: Serialize + Clone + ConditionalSync + Debug,
    Codec: Encoder<Bytes = Vec<u8>> + Clone,
{
    /// Publish `content`, CAS'd against the checkpointed version.
    ///
    /// Fails with
    /// [`VersionMismatch`](dialog_effects::memory::MemoryError::VersionMismatch)
    /// if the cell advanced past the checkpoint. On success the cell's shared
    /// cache is updated, so the originating [`Cell`] and its clones observe the
    /// new edition — there is nothing to copy back.
    pub async fn publish<Env>(self, content: T, env: &Env) -> Result<(), PublishError>
    where
        Env: dialog_capability::Provider<memory::Publish>,
    {
        self.publish_as(content, env, |landed| landed()).await
    }

    /// [`publish`](Self::publish), with `show` called once the store has
    /// taken the content, and not at all where it refuses it. What it is
    /// given moves the shared cache, and it must call that: it decides what
    /// else changes beside it, before any other reader looks.
    pub(crate) async fn publish_as<Env, R>(
        self,
        content: T,
        env: &Env,
        show: impl FnOnce(&mut dyn FnMut()) -> R,
    ) -> Result<R, PublishError>
    where
        Env: dialog_capability::Provider<memory::Publish>,
    {
        let bytes = self.cell.cache.encode(&content).await?;
        let request = self.cell.cache.request();
        let version = self
            .cell
            .capability
            .publish(bytes, self.expected.clone())
            .perform(env)
            .await?;
        let mut landed = Some((request, self.expected, Edition { content, version }));
        Ok(show(&mut || {
            if let Some((request, expected, edition)) = landed.take() {
                request.landed(expected, Some(edition));
            }
        }))
    }
}

/// A cell that always has a value.
///
/// Constructed with an initial value via [`Cell::retain`]. On resolve,
/// updates to the latest remote value, but if the remote is empty (deleted),
/// the last known value is retained. [`get()`](Retain::get) always returns `T`.
#[derive(Debug, Clone)]
pub struct Retain<T, Codec: Clone = CborEncoder> {
    cell: Cell<T, Codec>,
    value: Arc<RwLock<T>>,
}

impl<T: Clone> Retain<T> {
    /// Read the current value, syncing from the inner cell first.
    ///
    /// If the cell has a newer value, the sticky cache is updated.
    /// Returns a read guard that derefs to `&T`.
    pub fn get(&self) -> parking_lot::RwLockReadGuard<'_, T> {
        if let Some(value) = self.cell.content() {
            *self.value.write() = value;
        }
        self.value.read()
    }

    /// Returns the name of the underlying cell.
    pub fn name(&self) -> &str {
        self.cell.name()
    }

    /// Returns the subject DID from the capability chain.
    pub fn subject(&self) -> &Did {
        self.cell.subject()
    }
}

impl<T, Codec> Retain<T, Codec>
where
    T: DeserializeOwned + Clone + ConditionalSync,
    Codec: Encoder + Clone,
{
    /// Create a command to resolve from the environment.
    ///
    /// If the remote has a value, the local cache is updated.
    /// If the remote is empty (deleted), the current value is retained.
    pub fn resolve(&self) -> RetainResolve<'_, T, Codec> {
        RetainResolve {
            inner: self.cell.resolve(),
            value: &self.value,
        }
    }
}

impl<T, Codec> Retain<T, Codec>
where
    T: Serialize + Clone,
    Codec: Clone,
{
    /// Create a command to publish a new value.
    pub fn publish(&self, value: T) -> RetainPublish<'_, T, Codec> {
        RetainPublish {
            inner: self.cell.publish(value.clone()),
            sticky: &self.value,
            value,
        }
    }
}

impl<T> Cell<T> {
    /// Equip this cell with an initial value, creating a [`Retain`]
    /// that always has a value and never drops back to empty.
    pub fn retain(self, initial: T) -> Retain<T> {
        Retain {
            cell: self,
            value: Arc::new(RwLock::new(initial)),
        }
    }
}

#[cfg(test)]
mod tests {

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use anyhow::Result;
    use dialog_capability::Subject;
    use dialog_storage::provider::Volatile;
    use dialog_varsig::did;

    fn test_cell<T>(name: &str) -> Cell<T> {
        CellScope::new(Subject::from(did!("key:zCellTests")), "branch/test", name).into()
    }

    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct TestValue {
        count: u32,
        name: String,
    }

    impl Default for TestValue {
        fn default() -> Self {
            Self {
                count: 0,
                name: "default".into(),
            }
        }
    }

    #[dialog_common::test]
    async fn it_resolves_empty_cell() -> Result<()> {
        let provider = Volatile::new();
        let cell: Cell<TestValue> = test_cell("missing");

        cell.resolve().perform(&provider).await?;
        assert!(cell.content().is_none());

        Ok(())
    }

    /// Retraction empties the cell and clears what we knew about it.
    #[dialog_common::test]
    async fn it_retracts_a_published_cell() -> Result<()> {
        let provider = Volatile::new();
        let cell: Cell<TestValue> = test_cell("retract-me");

        let value = TestValue {
            count: 1,
            name: "doomed".into(),
        };
        cell.publish(value).perform(&provider).await?;
        assert!(cell.content().is_some());

        cell.retract().perform(&provider).await?;
        assert!(cell.content().is_none(), "the cache forgets the value");

        // And the backend really is empty, read through a fresh handle.
        let reader: Cell<TestValue> = test_cell("retract-me");
        reader.resolve().perform(&provider).await?;
        assert!(reader.content().is_none());

        Ok(())
    }

    /// A caller that never observed the cell has no version to name, so
    /// it is refused rather than deleting whatever is there.
    #[dialog_common::test]
    async fn it_refuses_to_retract_what_it_never_observed() -> Result<()> {
        let provider = Volatile::new();

        let writer: Cell<TestValue> = test_cell("unobserved");
        writer
            .publish(TestValue {
                count: 7,
                name: "safe".into(),
            })
            .perform(&provider)
            .await?;

        let blind: Cell<TestValue> = test_cell("unobserved");
        let result = blind.retract().perform(&provider).await;
        assert!(
            matches!(result, Err(crate::RetractError::Unobserved)),
            "a blind retract is refused, got {result:?}"
        );

        // The value it would have destroyed is still there.
        let reader: Cell<TestValue> = test_cell("unobserved");
        reader.resolve().perform(&provider).await?;
        assert_eq!(reader.content().map(|v| v.count), Some(7));

        Ok(())
    }

    /// Retracting against a stale version loses to the concurrent write
    /// rather than clobbering it.
    #[dialog_common::test]
    async fn it_refuses_to_retract_a_version_that_moved() -> Result<()> {
        let provider = Volatile::new();

        let first: Cell<TestValue> = test_cell("moved");
        first
            .publish(TestValue {
                count: 1,
                name: "first".into(),
            })
            .perform(&provider)
            .await?;

        // A second writer advances the cell past what `first` holds.
        let second: Cell<TestValue> = test_cell("moved");
        second.resolve().perform(&provider).await?;
        second
            .publish(TestValue {
                count: 2,
                name: "second".into(),
            })
            .perform(&provider)
            .await?;

        let result = first.retract().perform(&provider).await;
        assert!(
            matches!(result, Err(crate::RetractError::VersionMismatch { .. })),
            "a stale retract is refused, got {result:?}"
        );

        Ok(())
    }

    /// Retracting an already-empty cell succeeds: the caller asked for
    /// it to hold nothing, and it holds nothing.
    #[dialog_common::test]
    async fn it_retracts_idempotently() -> Result<()> {
        let provider = Volatile::new();
        let cell: Cell<TestValue> = test_cell("twice");

        cell.publish(TestValue {
            count: 1,
            name: "once".into(),
        })
        .perform(&provider)
        .await?;
        let version = cell
            .edition()
            .expect("a published cell has an edition")
            .version;

        cell.retract().perform(&provider).await?;
        // Retract the same version again, as a crashed caller retrying
        // would: the cell is already empty, so there is nothing to undo.
        cell.retract()
            .expecting(version, &provider)
            .await
            .expect("retracting an empty cell succeeds");

        Ok(())
    }

    #[dialog_common::test]
    async fn it_publishes_then_resolves() -> Result<()> {
        let provider = Volatile::new();
        let cell: Cell<TestValue> = test_cell("test");

        let value = TestValue {
            count: 42,
            name: "hello".into(),
        };

        cell.publish(value.clone()).perform(&provider).await?;
        assert_eq!(cell.content(), Some(value.clone()));

        cell.resolve().perform(&provider).await?;
        assert_eq!(cell.content(), Some(value));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_updates_with_automatic_edition() -> Result<()> {
        let provider = Volatile::new();
        let cell: Cell<TestValue> = test_cell("update");

        let v1 = TestValue {
            count: 1,
            name: "first".into(),
        };
        cell.publish(v1).perform(&provider).await?;

        let v2 = TestValue {
            count: 2,
            name: "second".into(),
        };
        cell.publish(v2.clone()).perform(&provider).await?;

        cell.resolve().perform(&provider).await?;
        assert_eq!(cell.content(), Some(v2));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_caches_on_resolve() -> Result<()> {
        let provider = Volatile::new();
        let cell: Cell<TestValue> = test_cell("cache");

        let value = TestValue {
            count: 7,
            name: "cached".into(),
        };

        let writer: Cell<TestValue> = test_cell("cache");
        writer.publish(value.clone()).perform(&provider).await?;

        assert!(cell.content().is_none());
        cell.resolve().perform(&provider).await?;
        assert_eq!(cell.content(), Some(value.clone()));

        cell.resolve().perform(&provider).await?;
        assert_eq!(cell.content(), Some(value));

        Ok(())
    }

    #[dialog_common::test]
    async fn clones_share_published_state() -> Result<()> {
        let provider = Volatile::new();
        let cell: Cell<TestValue> = test_cell("shared");
        let clone = cell.clone();

        let value = TestValue {
            count: 42,
            name: "shared".into(),
        };

        cell.publish(value.clone()).perform(&provider).await?;
        assert_eq!(clone.content(), Some(value));

        Ok(())
    }

    #[dialog_common::test]
    async fn publish_on_clone_visible_from_original() -> Result<()> {
        let provider = Volatile::new();
        let original: Cell<TestValue> = test_cell("shared-reverse");
        let clone = original.clone();

        let value = TestValue {
            count: 99,
            name: "from clone".into(),
        };

        clone.publish(value.clone()).perform(&provider).await?;
        assert_eq!(original.content(), Some(value));

        Ok(())
    }

    #[dialog_common::test]
    async fn equipped_publishes_and_reads() -> Result<()> {
        let provider = Volatile::new();
        let equipped = test_cell::<TestValue>("equipped-pub").retain(TestValue::default());

        assert_eq!(
            *equipped.get(),
            TestValue::default(),
            "empty before publish"
        );

        let value = TestValue {
            count: 42,
            name: "equipped".into(),
        };
        equipped.publish(value.clone()).perform(&provider).await?;
        assert_eq!(*equipped.get(), value.clone());

        equipped.resolve().perform(&provider).await?;
        assert_eq!(*equipped.get(), value);

        Ok(())
    }

    #[dialog_common::test]
    async fn equipped_updates_on_resolve() -> Result<()> {
        let provider = Volatile::new();

        let cell: Cell<TestValue> = test_cell("equipped-update");
        let v1 = TestValue {
            count: 1,
            name: "first".into(),
        };
        cell.publish(v1.clone()).perform(&provider).await?;

        let equipped = test_cell::<TestValue>("equipped-update").retain(TestValue::default());
        equipped.resolve().perform(&provider).await?;
        assert_eq!(*equipped.get(), v1);

        let v2 = TestValue {
            count: 2,
            name: "second".into(),
        };
        cell.publish(v2.clone()).perform(&provider).await?;

        equipped.resolve().perform(&provider).await?;
        assert_eq!(*equipped.get(), v2);

        Ok(())
    }

    #[dialog_common::test]
    async fn equipped_retains_value_when_remote_empty() -> Result<()> {
        let provider = Volatile::new();

        let cell: Cell<TestValue> = test_cell("equipped-retain");
        let value = TestValue {
            count: 42,
            name: "retained".into(),
        };
        cell.publish(value.clone()).perform(&provider).await?;

        let equipped = test_cell::<TestValue>("equipped-retain").retain(TestValue::default());
        equipped.resolve().perform(&provider).await?;
        assert_eq!(*equipped.get(), value.clone());

        let empty_equipped = test_cell::<TestValue>("nonexistent").retain(TestValue::default());
        empty_equipped.resolve().perform(&provider).await?;
        assert_eq!(
            *empty_equipped.get(),
            TestValue::default(),
            "equipped on nonexistent cell retains default"
        );

        assert_eq!(
            *equipped.get(),
            value,
            "equipped retains value independently"
        );

        Ok(())
    }

    #[dialog_common::test]
    fn equipped_returns_none_before_any_value() -> Result<()> {
        let equipped = test_cell::<TestValue>("equipped-empty").retain(TestValue::default());
        assert_eq!(*equipped.get(), TestValue::default());
        Ok(())
    }

    #[dialog_common::test]
    async fn publish_preserves_edition_for_subsequent_publish() -> Result<()> {
        let provider = Volatile::new();
        let cell: Cell<TestValue> = test_cell("edition");

        let v1 = TestValue {
            count: 1,
            name: "first".into(),
        };
        cell.publish(v1).perform(&provider).await?;

        // Second publish should use the edition from the first
        let v2 = TestValue {
            count: 2,
            name: "second".into(),
        };
        cell.publish(v2.clone()).perform(&provider).await?;

        // Resolve from a separate cell to verify the value was written
        let reader: Cell<TestValue> = test_cell("edition");
        reader.resolve().perform(&provider).await?;
        assert_eq!(
            reader.content(),
            Some(v2),
            "second publish should succeed with correct edition"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn edition_mismatch_fails_publish() -> Result<()> {
        let provider = Volatile::new();
        let cell_a: Cell<TestValue> = test_cell("conflict");
        let cell_b: Cell<TestValue> = test_cell("conflict");

        // Both resolve to get the same (empty) edition
        cell_a.resolve().perform(&provider).await?;
        cell_b.resolve().perform(&provider).await?;

        // A publishes successfully
        let v1 = TestValue {
            count: 1,
            name: "from A".into(),
        };
        cell_a.publish(v1).perform(&provider).await?;

        // B tries to publish with the stale edition -- should fail
        let v2 = TestValue {
            count: 2,
            name: "from B".into(),
        };
        let result = cell_b.publish(v2).perform(&provider).await;
        assert!(result.is_err(), "publish with stale edition should fail");

        Ok(())
    }

    /// A cached value carries how long ago this replica confirmed it,
    /// so a caller can weigh acting on what it holds against paying for
    /// a refresh. Nothing is cached until something is observed.
    #[dialog_common::test]
    fn it_reports_how_long_ago_a_value_was_observed() -> Result<()> {
        let cell: Cell<String> = test_cell("observed");
        assert_eq!(
            cell.cache.age(),
            Age::Unobserved,
            "a cell that has observed nothing says so"
        );
        assert!(
            !cell.cache.age().is_fresher_than(Duration::from_secs(60)),
            "an unobserved value is never fresh enough to act on"
        );

        // A value is observed at the moment it is cached, and the stamp
        // is compared against the cell's own clock, so the observation
        // is stale by construction once that clock has moved past it.
        let observed = Observed::now(Edition {
            content: "first".to_string(),
            version: Version::from("v1"),
        });
        let elapsed = Duration::from_millis(50);
        *cell.cache.state.write() = Some(Observed {
            at: observed.at - elapsed,
            ..observed
        });
        let first = cell
            .cache
            .age()
            .elapsed()
            .expect("an observed value has an elapsed age");
        assert!(
            first >= elapsed,
            "an observation made {elapsed:?} ago is at least that old, got {first:?}"
        );
        assert!(
            !cell.cache.age().is_fresher_than(Duration::from_millis(10)),
            "and is not fresher than a limit it has already outlived"
        );

        // Re-observing resets the clock: the age is of the observation,
        // not of the value, so a re-confirmed value reads as fresh even
        // when its content and version never changed.
        cell.cache.update(Edition {
            content: "first".to_string(),
            version: Version::from("v1"),
        });
        let second = cell
            .cache
            .age()
            .elapsed()
            .expect("an observed value has an elapsed age");
        assert!(
            second < first,
            "re-observing the same value makes it fresh again, {second:?} vs {first:?}"
        );
        assert!(
            cell.cache.age().is_fresher_than(Duration::from_secs(60)),
            "a value observed just now is fresh"
        );

        // Clearing forgets the observation along with the value.
        cell.cache.clear();
        assert_eq!(
            cell.cache.age(),
            Age::Unobserved,
            "a cleared cell forgets the observation with the value"
        );

        Ok(())
    }
}
