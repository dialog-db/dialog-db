//! Archive capability hierarchy.
//!
//! Archive provides content-addressed blob storage organized into catalogs.
//!
//! # Capability Hierarchy
//!
//! ```text
//! Subject (repository DID)
//!   └── Archive (ability: /archive)
//!         └── Catalog { catalog: String }
//!               ├── Get { digest } → Effect → Result<Option<Bytes>, ArchiveError>
//!               ├── Put { digest, content } → Effect → Result<(), ArchiveError>
//!               └── Import { blocks } → Effect → Result<(), ArchiveError>
//! ```
//!
//! [`Load`] is the command a reader performs to have the block itself:
//! answered as `Get` by a store, and hydrated from where the subject's
//! blocks live by an environment that knows.

use crate::Method;
use crate::method;
use std::error::Error;
use std::marker::PhantomData;

use crate::Rejection;
pub use dialog_capability::Constraint;
use dialog_capability::access::AuthorizationFailure;
pub use dialog_capability::{
    Attenuate, Attenuation, Capability, DialogCapabilityPerformError, Effect, Policy, StorageError,
    Subject, access::AuthorizeError,
};
pub use dialog_common::Blake3Hash;
pub use dialog_common::Buffer;
use dialog_common::Checksum;
use serde::de::Error as DeserializationError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use thiserror::Error;

/// The archive namespace, under a verb: `/use/get/archive/...`.
///
/// Generic over the verb above it, because the same namespace is
/// reached by reading and by writing.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Archive<V = method::Get>(#[serde(skip)] PhantomData<V>);

impl<V> Archive<V> {
    /// The archive namespace under `V`.
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<V> Default for Archive<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M: Method> Attenuation for Archive<M>
where
    M::Of: Constraint,
{
    type Of = M;

    fn attenuation() -> &'static str {
        "archive"
    }
}

/// Catalog policy that scopes operations to a named catalog.
///
/// Does not add to ability path but constrains invocation arguments.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Catalog<V = method::Get> {
    /// The catalog name (e.g., "index", "blobs").
    pub catalog: String,
    /// The verb this policy hangs from. A type-level marker: it holds
    /// no data and never reaches the wire.
    #[serde(skip)]
    pub verb: PhantomData<V>,
}

impl<V> Catalog<V> {
    /// Create a new Catalog policy.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            catalog: name.into(),
            verb: PhantomData,
        }
    }
}

impl<M: Method> Policy for Catalog<M>
where
    M::Of: Constraint,
{
    type Of = Archive<M>;
}

/// The block resource: the unit an archive stores, named by content
/// hash. Completes the command `/use/get/archive/block`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Block<V = method::Get>(#[serde(skip)] PhantomData<V>);

impl<V> Block<V> {
    /// The block resource under `V`.
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<V> Default for Block<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<M: Method> Attenuation for Block<M>
where
    M::Of: Constraint,
{
    type Of = Catalog<M>;

    fn attenuation() -> &'static str {
        "block"
    }
}

/// Get operation - retrieves content by digest.
///
/// Requires `Capability<Catalog>` access level.
#[derive(Debug, Clone, Serialize, Deserialize, Attenuate)]
pub struct Get {
    /// The blake3 digest of the content to retrieve.
    #[serde(with = "dialog_common::as_bytes")]
    pub digest: Blake3Hash,
}

impl Get {
    /// Create a new Get effect.
    pub fn new(digest: impl Into<Blake3Hash>) -> Self {
        Self {
            digest: digest.into(),
        }
    }
}

impl Policy for Get {
    type Of = Block<method::Get>;
}

impl Effect for Get {
    type Output = Result<Option<Vec<u8>>, ArchiveError>;
}

/// Put operation - stores a single content-addressed block.
///
/// Requires `Capability<Catalog>` access level.
///
/// The block is a plain [`Buffer`]: its digest is derived from the bytes
/// (and memoized), so no digest travels in the payload and providers don't
/// re-verify. The attenuation projects the block into the same `digest` /
/// `checksum` parameters the previous shape carried, so signed chains and
/// the S3 authorizer wire format are unchanged.
#[derive(Debug, Clone, Attenuate)]
pub struct Put {
    /// The block to store.
    #[attenuate(into = Blake3Hash, with = digest_of, rename = digest, serde_with = "dialog_common::as_bytes")]
    #[attenuate(into = Checksum, with = checksum_of, rename = checksum)]
    pub block: Buffer,
}

/// Serializes in the legacy `{ digest, content }` wire shape (the
/// invocation arguments deployed authorizers parse), deriving the digest
/// from the block.
impl Serialize for Put {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Wire<'a> {
            #[serde(with = "dialog_common::as_bytes")]
            digest: Blake3Hash,
            #[serde(with = "serde_bytes")]
            content: &'a [u8],
        }

        Wire {
            digest: self.block.blake3_hash().clone(),
            content: self.block.as_ref(),
        }
        .serialize(serializer)
    }
}

/// Deserializes the legacy `{ digest, content }` wire shape, re-deriving
/// the digest from the content and rejecting a mismatch, so a held `Put`
/// is always digest-consistent.
impl<'de> Deserialize<'de> for Put {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct Wire {
            #[serde(with = "dialog_common::as_bytes")]
            digest: Blake3Hash,
            #[serde(with = "serde_bytes")]
            content: Vec<u8>,
        }

        let wire = Wire::deserialize(deserializer)?;
        let put = Put::new(Buffer::from(wire.content));
        if put.block.blake3_hash() != &wire.digest {
            return Err(DeserializationError::custom(format!(
                "put digest mismatch: declared {}, computed {}",
                wire.digest,
                put.block.blake3_hash()
            )));
        }
        Ok(put)
    }
}

/// Projects a block to its blake3 digest for the attenuation shape.
fn digest_of(block: Buffer) -> Blake3Hash {
    block.blake3_hash().clone()
}

/// Projects a block to its content checksum for the attenuation shape.
fn checksum_of(block: Buffer) -> Checksum {
    Checksum::sha256(block.as_ref())
}

impl Put {
    /// Create a new Put effect.
    pub fn new(block: impl Into<Buffer>) -> Self {
        Self {
            block: block.into(),
        }
    }
}

impl Policy for Put {
    type Of = Block<method::Put>;
}

impl Effect for Put {
    type Output = Result<(), ArchiveError>;
}

/// Import operation - stores a batch of content-addressed blocks.
///
/// Requires `Capability<Catalog>` access level.
///
/// Blocks are plain [`Buffer`]s: content addressing means their identity
/// is derived from the bytes (and the buffer memoizes its hash), so no
/// digest travels in the payload. Integrity across a wire boundary is a
/// capability concern: the attenuation embedded in the signed invocation
/// carries the per-block checksums.
///
/// # Semantics
///
/// On success every block is durable. On failure the whole import can be
/// retried: puts of content-addressed blocks are idempotent (same digest,
/// same content), and blocks are unobservable until something references
/// them, so a partial failure leaves only harmless unreferenced blocks.
/// No atomicity is promised — in this architecture the atomic boundary is
/// the revision publish (a compare-and-swap on a memory cell), not block
/// persistence. Providers are free to persist the batch in a single
/// round trip where the platform allows (e.g. one IndexedDB read-write
/// transaction) purely as an optimization.
#[derive(Debug, Clone, Serialize, Deserialize, Attenuate)]
pub struct Import {
    /// The blocks to store.
    ///
    /// Projected to both hashes, in the same order, for the same reason
    /// [`Put`] carries both: the checksum is how a block is addressed in
    /// transit, and the digest is what it *is* — the key the archive
    /// files it under. A peer receiving an import must be able to prove
    /// the bytes it was handed are the blocks that were signed for, and
    /// the checksum alone cannot say that, because a sender signs its
    /// own invocation and so chooses every commitment in it.
    #[attenuate(into = Vec<Blake3Hash>, with = block_digests, rename = digests)]
    #[attenuate(into = Vec<Checksum>, with = block_checksums, rename = checksums)]
    pub blocks: Vec<Buffer>,
}

/// Projects an [`Import`]'s blocks to their content checksums for the
/// attenuation shape embedded in delegations and invocations.
fn block_checksums(blocks: Vec<Buffer>) -> Vec<Checksum> {
    blocks
        .iter()
        .map(|buffer| Checksum::sha256(buffer.as_ref()))
        .collect()
}

/// Projects an [`Import`]'s blocks to their content digests, in the
/// same order as [`block_checksums`] — the two lists are read as pairs.
fn block_digests(blocks: Vec<Buffer>) -> Vec<Blake3Hash> {
    blocks
        .iter()
        .map(|buffer| buffer.blake3_hash().clone())
        .collect()
}

impl Import {
    /// Create a new Import effect.
    pub fn new(blocks: impl IntoIterator<Item = impl Into<Buffer>>) -> Self {
        Self {
            blocks: blocks.into_iter().map(Into::into).collect(),
        }
    }
}

impl Policy for Import {
    type Of = Block<method::Put>;
}

impl Effect for Import {
    type Output = Result<(), ArchiveError>;
}

pub mod prelude;

mod load;
pub use load::Load;

/// Errors that can occur during archive operations.
#[derive(Clone, Debug, Error, serde::Serialize, serde::Deserialize)]
pub enum ArchiveError {
    /// The request was not authorized.
    ///
    /// Carries the decision itself rather than its rendering: a caller
    /// can tell a withdrawn authority from a lapsed one, and act
    /// differently, without parsing a message.
    #[error(transparent)]
    Authorization(#[from] AuthorizeError),

    /// The request was not carried out, for a reason that is not an
    /// access decision.
    #[error(transparent)]
    Rejected(#[from] Rejection),

    /// Storage backend error.
    #[error("Storage error: {0}")]
    Storage(String),

    /// The replica set this value aside: no remote it can ask holds it (see
    /// [`Load`]). Only a replica says so, of what it set aside itself, and
    /// never a store or a remote.
    #[error("{0} is held nowhere this replica can ask")]
    Unheld(Blake3Hash),
}

impl AuthorizationFailure for ArchiveError {
    fn authorization_failure(&self) -> Option<&AuthorizeError> {
        match self {
            Self::Authorization(reason) => Some(reason),
            _ => None,
        }
    }
}

impl From<StorageError> for ArchiveError {
    fn from(e: StorageError) -> Self {
        Self::Storage(e.to_string())
    }
}

impl<E: Error> From<DialogCapabilityPerformError<E>> for ArchiveError {
    fn from(value: DialogCapabilityPerformError<E>) -> Self {
        match value {
            DialogCapabilityPerformError::Authorization(error) => error.into(),
            DialogCapabilityPerformError::Execution(error) => {
                ArchiveError::Storage(error.to_string())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::prelude::*;
    use dialog_capability::did;

    #[dialog_common::test]
    fn it_builds_get_claim_path() {
        let claim = Subject::from(did!("key:zSpace"))
            .reader()
            .archive()
            .catalog("index")
            .get([0u8; 32]);

        assert_eq!(claim.subject(), &did!("key:zSpace"));
        assert_eq!(claim.ability(), "/use/get/archive/block");
    }

    #[dialog_common::test]
    fn it_builds_put_claim_path() {
        let claim = Subject::from(did!("key:zSpace"))
            .writer()
            .archive()
            .catalog("index")
            .put(Buffer::from(Vec::new()));

        assert_eq!(claim.ability(), "/use/put/archive/block");
    }

    /// The catalog name scopes the capability without appearing in the
    /// path.
    #[dialog_common::test]
    fn it_scopes_by_catalog_without_changing_the_path() {
        let subject = Subject::from(did!("key:zSpace"));
        let index = subject
            .clone()
            .reader()
            .archive()
            .catalog("index")
            .get([0u8; 32]);
        let other = subject.reader().archive().catalog("other").get([0u8; 32]);

        assert_eq!(index.ability(), other.ability());
    }

    #[dialog_common::test]
    fn it_roundtrips_import_payloads() {
        // Buffers serialize as bare bytes and deserialize realigned; the
        // memoized hash is rederived on the receiving side.
        let import = Import::new([Buffer::from(vec![1u8, 2, 3])]);
        let bytes = serde_ipld_dagcbor::to_vec(&import).unwrap();
        let restored: Import = serde_ipld_dagcbor::from_slice(&bytes).unwrap();
        assert_eq!(restored.blocks, import.blocks);
        assert_eq!(
            restored.blocks[0].blake3_hash(),
            &Blake3Hash::hash(&[1u8, 2, 3][..])
        );
    }

    #[dialog_common::test]
    fn it_attenuates_imports_to_block_checksums() {
        let import = Import::new([Buffer::from(vec![1u8]), Buffer::from(vec![2u8, 2])]);
        let attenuation = import.clone().into_attenuation();
        assert_eq!(
            attenuation.checksums,
            vec![
                Checksum::sha256(&[1u8][..]),
                Checksum::sha256(&[2u8, 2][..]),
            ]
        );
        assert_eq!(import.blocks.len(), 2);
    }
}
