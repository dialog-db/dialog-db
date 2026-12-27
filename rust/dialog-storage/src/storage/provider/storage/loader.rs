//! Space loading and creation.
//!
//! Handles `storage::Load` and `storage::Create` effects, managing
//! location-to-DID mappings and space provider lifecycle.

use dialog_capability::{Capability, Did, Policy, Provider, did};
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_credentials::Credential;
use dialog_effects::prelude::*;
use dialog_effects::{credential, storage};
use dialog_varsig::Principal;
use std::fmt::Display;
use std::sync::Arc;
use storage::{Location, StorageError};

use crate::provider::SpaceProvider;
use crate::resource::{Pool, Resource};

/// Handles storage::Load and storage::Create, mutating the shared table.
///
/// Keeps the store each location was opened as, so that everyone who asks
/// for a location goes on with one store: a second one would, in memory, be
/// an empty one beside the first.
///
/// Both tables are shared behind an `Arc`, so a clone of a loader
/// resolves locations through the same mapping and mounts into the same
/// pool. Cloning to get a second handle onto one set of spaces is the
/// point; a clone with its own table of stores would hand the same location
/// two DIDs.
pub struct Loader<S> {
    spaces: Arc<Pool<Did, S>>,
    stores: Arc<Pool<String, S>>,
}

impl<S> Clone for Loader<S> {
    fn clone(&self) -> Self {
        Self {
            spaces: Arc::clone(&self.spaces),
            stores: Arc::clone(&self.stores),
        }
    }
}

impl<S> Loader<S> {
    pub fn new(spaces: Arc<Pool<Did, S>>) -> Self {
        Self {
            spaces,
            stores: Arc::new(Pool::new()),
        }
    }

    /// The provider mounted for the space `did`, if any.
    #[cfg(any(test, feature = "helpers"))]
    pub(super) fn space(&self, did: &Did) -> Option<S>
    where
        S: Clone,
    {
        self.spaces.get(did)
    }
}

fn location_key(location: &Location) -> String {
    format!("{:?}/{}", location.directory, location.name)
}

fn credential_load_error(error: credential::CredentialError) -> StorageError {
    match error {
        credential::CredentialError::NotFound(detail) => StorageError::NotFound(detail),
        error => StorageError::Storage(error.to_string()),
    }
}

#[dialog_capability::provider]
impl<S> Provider<storage::Load> for Loader<S>
where
    S: SpaceProvider + Resource<Location> + ConditionalSend,
    S::Error: Display,
    Self: ConditionalSend + ConditionalSync,
{
    async fn execute(&self, input: Capability<storage::Load>) -> Result<Credential, StorageError> {
        let location = Location::of(&input);
        let key = location_key(location);

        // `load`, not `open`: a `storage::Load` of a space that was never
        // created must fail without materializing its backing store (an
        // `open` here would, on IndexedDB, create the database into being).
        let store = match self.stores.get(&key) {
            Some(store) => store,
            None => S::load(location).await.map_err(|error| {
                if S::is_not_found(&error) {
                    StorageError::NotFound(error.to_string())
                } else {
                    StorageError::Storage(error.to_string())
                }
            })?,
        };

        let cred: Credential = did!("local:storage")
            .credential()
            .key(credential::SELF)
            .load()
            .perform(&store)
            .await
            .map_err(credential_load_error)?;

        // Another caller may have been quicker to open it.
        let store = self.stores.get_or_insert(key, store);
        self.spaces.insert(cred.did(), store);
        Ok(cred)
    }
}

#[dialog_capability::provider]
impl<S> Provider<storage::Create> for Loader<S>
where
    S: SpaceProvider + Resource<Location> + ConditionalSend,
    S::Error: Display,
    Self: ConditionalSend + ConditionalSync,
{
    async fn execute(
        &self,
        input: Capability<storage::Create>,
    ) -> Result<Credential, StorageError> {
        let location = Location::of(&input);
        let cred = storage::Create::of(&input).credential.clone();
        let key = location_key(location);

        // Check if this DID is already mounted
        let did = cred.did();
        if self.spaces.contains(&did) {
            return Err(StorageError::AlreadyExists(format!("{did}")));
        }

        let store = match self.stores.get(&key) {
            Some(store) => store,
            None => {
                let store = S::open(location)
                    .await
                    .map_err(|e| StorageError::Storage(e.to_string()))?;
                self.stores.get_or_insert(key.clone(), store)
            }
        };

        // The one step that says whose space this is: a location that has an
        // identity keeps it, whoever gave it one, this process or another.
        let identity = did!("local:storage").credential().key(credential::SELF);
        match identity.clone().create(cred.clone()).perform(&store).await {
            Ok(()) => {
                self.spaces.insert(did, store);
                Ok(cred)
            }
            // Whoever creates after any failed load learns here why the load
            // failed.
            Err(credential::CredentialError::AlreadyExists(_)) => Err(StorageError::AlreadyExists(
                match identity.load().perform(&store).await {
                    Ok(_) => key,
                    Err(error) => format!("{key}, whose identity cannot be read: {error}"),
                },
            )),
            Err(error) => Err(StorageError::Storage(error.to_string())),
        }
    }
}
