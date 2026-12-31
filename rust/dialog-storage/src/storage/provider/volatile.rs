//! Volatile in-memory storage provider.
//!
//! This provider implements the capability-based storage API using in-memory
//! hash maps. Data is not persisted and will be lost when the provider is dropped.
//! Primary use case for this provider is testing.
//!
//!
//! # Structure
//!
//! Each subject DID maps to a `Session` containing:
//! - `archive` - HashMap keyed by (catalog, digest) for content-addressed storage
//! - `memory` - HashMap keyed by (space, cell) for transactional memory
//!
//! # Example
//!
//! ```no_run
//! use dialog_storage::provider::Volatile;
//! use dialog_capability::{did, Did, Subject};
//! use dialog_effects::prelude::*;
//! use dialog_common::Blake3Hash;
//!
//! # async fn example() -> anyhow::Result<()> {
//! let provider = Volatile::new();
//! let digest = Blake3Hash::hash(b"hello");
//!
//! let effect = Subject::from(did!("key:z6Mk..."))
//!     .reader()
//!     .archive()
//!     .catalog("index")
//!     .get(digest);
//!
//! let result = effect.perform(&provider).await?;
//! # Ok(())
//! # }
//! ```

mod archive;
mod blob;
mod certificate;
mod credential;
mod memory;

use dialog_capability::Did;
use dialog_common::{Held, Holds};
use dialog_credentials::credential::CredentialExport;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;

/// Archive key: (catalog, digest_base58)
type ArchiveKey = (String, String);

/// Memory key: (space, cell)
type MemoryKey = (String, String);

/// Certificate key: "{audience}/{subject_or_wildcard}/{issuer}.{hash}"
type CertificateKey = String;

/// A session holds the in-memory storage for a single subject.
#[derive(Default, Debug)]
struct Session {
    /// Content-addressed blob storage keyed by (catalog, digest).
    archive: HashMap<ArchiveKey, Vec<u8>>,
    /// Whole hash-addressable binary objects keyed by base58 digest,
    /// parallel to the block archive (mirrors the filesystem layout
    /// `{space_root}/blob/{base58(digest)}`).
    blobs: HashMap<String, Vec<u8>>,
    /// The outboard of each blob of more than one group, by the key of the
    /// blob (mirrors `{space_root}/blob/{base58(digest)}.outboard`).
    outboards: HashMap<String, Vec<u8>>,
    /// Each blob that the session holds in part, by its key.
    partials: HashMap<String, blob::Partial>,
    /// Transactional memory storage keyed by (space, cell).
    memory: HashMap<MemoryKey, Vec<u8>>,
    /// Credential storage keyed by address.
    credentials: HashMap<String, CredentialExport>,
    /// Secret storage keyed by site address.
    secrets: HashMap<String, Vec<u8>>,
    /// Certificate storage keyed by "{audience}/{subject}/{issuer}.{hash}".
    certificates: HashMap<CertificateKey, Vec<u8>>,
}

/// Volatile in-memory storage provider.
///
/// A simple provider that stores all data in memory. Each subject DID gets its
/// own session with separate archive and memory storage. Data is not persisted.
///
/// Uses `parking_lot::RwLock` for interior mutability so that
/// `Provider::execute` can take `&self`. All lock guards are dropped before
/// any `.await` points. Unlike `std::sync::RwLock`, `parking_lot` locks are
/// infallible (no poisoning).
#[derive(Debug, Clone)]
pub struct Volatile {
    /// Prefix for scoping this provider to a location.
    mount: String,
    sessions: Arc<RwLock<HashMap<Did, Session>>>,
}

/// A storage provider keeps data, not handles: code running directly
/// against it is handed nothing it held before. A branch opened on it
/// starts with fresh caches every time; an environment built over it (a
/// peer) is what keeps them.
///
/// Holding nothing also keeps the provider `Sync` on wasm, where a held
/// handle need not be: it is placed in statics.
impl Holds for Volatile {
    fn held(&self, _key: &str) -> Option<Held> {
        None
    }

    fn hold(&self, _key: String, _handle: Held) {}
}

impl Default for Volatile {
    fn default() -> Self {
        Self {
            mount: String::new(),
            sessions: Arc::new(RwLock::new(HashMap::new())),
        }
    }
}

impl Volatile {
    /// Creates a new volatile provider with no prefix.
    pub fn new() -> Self {
        Self::default()
    }

    /// Keep only the blocks of `catalog` under `subject` whose base58
    /// digest `keep` accepts, and answer with how many blocks and bytes
    /// went. A test harness's aid: content addressing never collects, so
    /// a harness that rewrites a root thousands of times would otherwise
    /// measure its own garbage. Dropping a block something still reads
    /// surfaces as a missing block on that read, never as wrong data.
    #[cfg(any(test, feature = "helpers"))]
    pub fn retain_blocks(
        &self,
        subject: &Did,
        catalog: &str,
        mut keep: impl FnMut(&str) -> bool,
    ) -> (usize, usize) {
        let mut sessions = self.sessions.write();
        let Some(session) = sessions.get_mut(subject) else {
            return (0, 0);
        };
        let (mut blocks, mut bytes) = (0, 0);
        session.archive.retain(|(of, digest), block| {
            if of != catalog || keep(digest) {
                return true;
            }
            blocks += 1;
            bytes += block.len();
            false
        });
        (blocks, bytes)
    }

    /// Keep only the blobs under `subject` whose base58 digest `keep`
    /// accepts, and answer with how many blobs and bytes went: the blob
    /// store's [`retain_blocks`](Self::retain_blocks). A `keep` that
    /// accepts every digest lists the blobs held and drops none. A test
    /// harness's aid, as that one is: a test that loses a blob a replica
    /// wrote reaches the store through it.
    #[cfg(any(test, feature = "helpers"))]
    pub fn retain_blobs(
        &self,
        subject: &Did,
        mut keep: impl FnMut(&str) -> bool,
    ) -> (usize, usize) {
        let mut sessions = self.sessions.write();
        let Some(session) = sessions.get_mut(subject) else {
            return (0, 0);
        };
        let (mut blobs, mut bytes) = (0, 0);
        session.blobs.retain(|digest, blob| {
            if keep(digest) {
                return true;
            }
            blobs += 1;
            bytes += blob.len();
            false
        });
        (blobs, bytes)
    }

    /// Returns a scoped key by prepending the mount prefix.
    fn scoped_key(&self, key: &str) -> String {
        if self.mount.is_empty() {
            key.to_string()
        } else {
            format!("{}/{}", self.mount, key)
        }
    }
}

use crate::resource::Resource;
use dialog_effects::storage::{Directory, Location};

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl Resource<Location> for Volatile {
    type Error = std::convert::Infallible;

    /// Open a volatile provider scoped to the given location.
    ///
    /// The prefix is derived from the directory and name to match
    /// the naming convention used by persistent backends:
    /// - `Directory::Profile` with name "alice" -> prefix "alice.profile"
    /// - `Directory::Current` with name "contacts" -> prefix "contacts"
    /// - `Directory::Temp` with name "scratch" -> prefix "temp.scratch"
    async fn open(location: &Location) -> Result<Self, Self::Error> {
        let prefix = match &location.directory {
            Directory::Profile => format!("{}.profile", location.name),
            Directory::Current => location.name.clone(),
            Directory::Temp => format!("temp.{}", location.name),
            Directory::At(path) => format!("{}/{}", path, location.name),
        };

        Ok(Self {
            mount: prefix,
            sessions: Arc::new(RwLock::new(HashMap::new())),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base58::ToBase58;
    use dialog_capability::did;
    use dialog_common::{Blake3Hash, Buffer};
    use dialog_effects::prelude::*;

    #[dialog_common::test]
    fn it_creates_new_provider() {
        let provider = Volatile::new();
        assert!(provider.sessions.read().is_empty());
    }

    #[dialog_common::test]
    fn it_creates_session_on_demand() {
        let provider = Volatile::new();
        let subject = did!("test:subject1");

        provider
            .sessions
            .write()
            .entry(subject.clone())
            .or_default();
        assert!(provider.sessions.read().contains_key(&subject));
    }

    #[dialog_common::test]
    fn it_reuses_existing_session() {
        let provider = Volatile::new();
        let subject = did!("test:subject2");

        // First access creates session
        let digest = Blake3Hash::hash(b"test").as_bytes().to_base58();
        provider
            .sessions
            .write()
            .entry(subject.clone())
            .or_default()
            .archive
            .insert(("catalog".to_string(), digest), b"value".to_vec());

        // Second access should see the same data
        let sessions = provider.sessions.read();
        let session = sessions.get(&subject).unwrap();
        assert_eq!(session.archive.len(), 1);
    }

    #[dialog_common::test]
    fn it_isolates_sessions_by_subject() {
        let provider = Volatile::new();
        let subject1 = did!("test:subject-a");
        let subject2 = did!("test:subject-b");

        let digest = Blake3Hash::hash(b"test").as_bytes().to_base58();
        provider
            .sessions
            .write()
            .entry(subject1.clone())
            .or_default()
            .archive
            .insert(("catalog".to_string(), digest.clone()), b"value1".to_vec());

        provider
            .sessions
            .write()
            .entry(subject2.clone())
            .or_default()
            .archive
            .insert(("catalog".to_string(), digest), b"value2".to_vec());

        let sessions = provider.sessions.read();
        assert_eq!(sessions.get(&subject1).unwrap().archive.len(), 1);
        assert_eq!(sessions.get(&subject2).unwrap().archive.len(), 1);
    }

    /// Demonstrates that a provider can be shared across concurrent tasks,
    /// which is the key motivation for `Provider::execute` taking `&self`
    /// instead of `&mut self`.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn it_supports_concurrent_access() -> anyhow::Result<()> {
        use dialog_capability::Subject;

        use std::sync::Arc;

        let provider = Arc::new(Volatile::new());

        // Spawn multiple tasks that write to the same provider concurrently.
        let mut handles = Vec::new();
        for i in 0..10u8 {
            let provider = provider.clone();
            let handle = tokio::spawn(async move {
                let subject = Subject::from(did!("test:concurrent"));
                let content = vec![i; 64];
                let digest = Blake3Hash::hash(&content);

                subject
                    .clone()
                    .writer()
                    .archive()
                    .catalog("index")
                    .put(Buffer::from(content))
                    .perform(provider.as_ref())
                    .await
                    .unwrap();

                let result = subject
                    .reader()
                    .archive()
                    .catalog("index")
                    .get(digest)
                    .perform(provider.as_ref())
                    .await
                    .unwrap();

                assert!(result.is_some());
            });
            handles.push(handle);
        }

        for handle in handles {
            handle.await?;
        }

        Ok(())
    }
}
