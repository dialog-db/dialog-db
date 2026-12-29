//! Resolve command for fetching a cell value.

use super::cell::Cache;
use crate::ResolveError;
use dialog_capability::{Capability, Fork, Provider, Site, SiteAddress};
use dialog_common::{Blake3Hash, ConditionalSync};
use dialog_effects::memory;
use dialog_effects::memory::prelude::ResolveExt as _;
use dialog_storage::Encoder;
use parking_lot::RwLock;
use serde::de::DeserializeOwned;

/// The cell `effect` resolves, as `space/cell`.
fn name(effect: &Capability<memory::Resolve>) -> String {
    format!("{}/{}", effect.space(), effect.cell())
}

/// `error`, met taking what the cell `name` holds here: damage, where its
/// content does not decode.
fn damaged(cell: String, error: ResolveError) -> ResolveError {
    match error {
        ResolveError::Decode(reason) => ResolveError::Damaged { cell, reason },
        error => error,
    }
}

/// Command to resolve (fetch) a cell value.
///
/// Created by [`Cell::resolve`](super::Cell::resolve). Invoke `.perform(&env)`
/// to run against the local environment, or `.fork(&address)` to build a
/// [`ForkResolve`] that runs against a remote site.
pub struct Resolve<T, Codec: Clone> {
    /// Capability chain resolving a cell's latest edition.
    pub effect: Capability<memory::Resolve>,
    /// Cache to populate with the resolved edition.
    pub cache: Cache<T, Codec>,
}

impl<T, Codec> Resolve<T, Codec>
where
    T: DeserializeOwned + Clone + ConditionalSync,
    Codec: Encoder + Clone,
{
    /// Perform the resolve against the local environment.
    pub async fn perform<Env>(self, env: &Env) -> Result<(), ResolveError>
    where
        Env: Provider<memory::Resolve>,
    {
        let request = self.cache.request();
        let said = name(&self.effect);
        let edition = self.effect.perform(env).await?;
        let applied = self.cache.apply(request, edition).await;
        applied.map_err(|error| damaged(said, error))
    }

    /// [`perform`](Self::perform), taking only content `check` accepts: what
    /// it refuses is the error, and the cell keeps what it held.
    ///
    /// `show` is called once the answer is accepted. What it is given moves
    /// the shared cache, and it must call that: it decides what else changes
    /// beside it, before any other reader looks.
    pub(crate) async fn perform_as<Env>(
        self,
        env: &Env,
        check: fn(&T) -> Result<(), ResolveError>,
        show: impl FnOnce(&mut dyn FnMut()),
    ) -> Result<(), ResolveError>
    where
        Env: Provider<memory::Resolve>,
    {
        let request = self.cache.request();
        let said = name(&self.effect);
        let edition = self.effect.perform(env).await?;
        let accepted = self.cache.accept(edition, check).await;
        let edition = accepted.map_err(|error| damaged(said, error))?;
        let mut answer = Some((request, edition));
        show(&mut || {
            if let Some((request, edition)) = answer.take() {
                request.read(edition);
            }
        });
        Ok(())
    }

    /// Build a remote-site version of this command.
    ///
    /// The returned [`ForkResolve`] can be executed against an environment
    /// that knows how to reach the remote site identified by `address`.
    pub fn fork<A: SiteAddress>(self, address: &A) -> ForkResolve<T, A::Site, Codec> {
        ForkResolve {
            fork: self.effect.fork(address),
            cache: self.cache,
        }
    }
}

/// A [`Resolve`] retargeted at a remote site. Execute via `.perform(&env)`
/// against an environment configured with the matching site provider.
pub struct ForkResolve<T, S: Site, Codec: Clone> {
    fork: Fork<S, memory::Resolve>,
    cache: Cache<T, Codec>,
}

impl<T, S, Codec> ForkResolve<T, S, Codec>
where
    T: DeserializeOwned + Clone + ConditionalSync,
    S: Site,
    Codec: Encoder + Clone,
{
    /// Perform the resolve against the remote site.
    pub async fn perform<Env>(self, env: &Env) -> Result<(), ResolveError>
    where
        Env: Provider<Fork<S, memory::Resolve>> + ConditionalSync,
    {
        let request = self.cache.request();
        let edition = self.fork.perform(env).await?;
        self.cache.apply(request, edition).await
    }
}

/// What a cell holds that its reader did not take.
pub(crate) struct Untaken<E> {
    /// The version of it, for a write that replaces it.
    pub(crate) version: memory::Version,
    /// The hash of its bytes as they were read, to tell one read from another.
    pub(crate) bytes: Blake3Hash,
    /// Why it was not taken.
    pub(crate) error: E,
}

impl<T: Clone, Codec: Clone> Resolve<T, Codec> {
    /// [`perform`](Resolve::perform), with `read` in place of the codec. What
    /// it refuses is answered with its version, and the cell keeps what it
    /// held.
    pub(crate) async fn perform_reading<Env, E>(
        self,
        env: &Env,
        read: fn(&[u8]) -> Result<T, E>,
    ) -> Result<Option<Untaken<E>>, ResolveError>
    where
        Env: Provider<memory::Resolve>,
    {
        let request = self.cache.request();
        let Some(edition) = self.effect.perform(env).await? else {
            request.read(None);
            return Ok(None);
        };
        let version = edition.version;
        match read(&edition.content) {
            Ok(content) => {
                request.read(Some(memory::Edition { content, version }));
                Ok(None)
            }
            Err(error) => Ok(Some(Untaken {
                version,
                bytes: Blake3Hash::hash(&edition.content),
                error,
            })),
        }
    }
}

/// Command to resolve a retained cell.
pub struct RetainResolve<'a, T, Codec: Clone> {
    /// Inner resolve command.
    pub inner: Resolve<T, Codec>,
    /// Sticky cache updated when the resolved edition is non-empty.
    pub value: &'a RwLock<T>,
}

impl<T, Codec> RetainResolve<'_, T, Codec>
where
    T: DeserializeOwned + Clone + ConditionalSync,
    Codec: Encoder + Clone,
{
    /// Perform the resolve against the local environment. On success the
    /// sticky cache is updated with the resolved value; an empty remote
    /// leaves the retained value untouched.
    pub async fn perform(
        self,
        env: &(impl Provider<memory::Resolve> + ConditionalSync),
    ) -> Result<(), ResolveError> {
        let cache = self.inner.cache.clone();
        self.inner.perform(env).await?;
        if let Some(value) = cache.content() {
            *self.value.write() = value;
        }
        Ok(())
    }
}
