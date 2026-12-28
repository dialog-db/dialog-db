//! Credential capability hierarchy.
//!
//! # Capability Hierarchy
//!
//! ```text
//! Subject (profile or repository DID)
//!   └── Credential (ability: /credential)
//!         ├── Key { address: String }
//!         │   ├── Save<Credential> → Result<(), CredentialError>
//!         │   ├── Create<Credential> → Result<(), CreateError>
//!         │   └── Load<Credential> → Result<Credential, CredentialError>
//!         └── Site { address: String }
//!             ├── Save<Secret> → Result<(), CredentialError>
//!             ├── Load<Secret> → Result<Secret, CredentialError>
//!             └── Retract<Secret> → Result<(), CredentialError>
//! ```

pub mod prelude;

pub use dialog_capability::{
    Attenuate, Attenuation, AuthorizeError, Capability, Effect, Policy, SiteId, StorageError,
    Subject,
};
pub use dialog_credentials;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::marker::PhantomData;
use thiserror::Error;

/// Opaque secret bytes for site credentials.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Secret(Vec<u8>);

impl Secret {
    /// View the secret bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// Consume the secret and return the raw bytes.
    pub fn into_bytes(self) -> Vec<u8> {
        self.0
    }
}

impl From<Vec<u8>> for Secret {
    fn from(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl From<Secret> for Vec<u8> {
    fn from(secret: Secret) -> Self {
        secret.into_bytes()
    }
}

/// Root attenuation for credential operations.
///
/// Attaches to Subject and provides the `/credential` ability path segment.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Credential;

impl Attenuation for Credential {
    type Of = Subject;
}

/// Key credential address (e.g., signing keypair).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Key {
    /// The credential address (e.g., "self").
    pub address: String,
}

/// The default key address for a space's own identity.
pub const SELF: &str = "self";

impl Key {
    /// Create a new key credential address.
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
        }
    }
}

impl Attenuation for Key {
    type Of = Credential;
}

/// Site credential address.
///
/// Keyed by [`SiteId`](dialog_capability::SiteId) which uniquely identifies
/// the remote site the credentials are for.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Site {
    /// The site identifier.
    pub address: SiteId,
}

impl Site {
    /// Create a new site credential address.
    pub fn new(id: impl Into<SiteId>) -> Self {
        Self { address: id.into() }
    }
}

impl Attenuation for Site {
    type Of = Credential;
}

/// Save a credential or secret to storage.
#[derive(Debug, Clone, Serialize, Deserialize, Attenuate)]
pub struct Save<T> {
    /// The value to save.
    pub credential: T,
}

impl<T> Save<T> {
    /// Create a new save effect.
    pub fn new(value: T) -> Self {
        Self { credential: value }
    }
}

impl Attenuation for Save<dialog_credentials::Credential> {
    type Of = Key;
}

impl Effect for Save<dialog_credentials::Credential> {
    type Output = Result<(), CredentialError>;
}

impl Attenuation for Save<Secret> {
    type Of = Site;
}

impl Effect for Save<Secret> {
    type Output = Result<(), CredentialError>;
}

/// Save a credential where none is kept yet.
///
/// Looking and saving are one step: of any number of creates of one address,
/// in whatever processes or tabs, one succeeds. Every other one is refused
/// with [`CreateError::AlreadyExists`] and changes nothing, where a
/// [`Save`] would have replaced what is there.
#[derive(Debug, Clone, Serialize, Deserialize, Attenuate)]
pub struct Create<T> {
    /// The value to save.
    pub credential: T,
}

impl<T> Create<T> {
    /// Create a new create effect.
    pub fn new(value: T) -> Self {
        Self { credential: value }
    }
}

impl Attenuation for Create<dialog_credentials::Credential> {
    type Of = Key;
}

impl Effect for Create<dialog_credentials::Credential> {
    type Output = Result<(), CreateError>;
}

/// Load a credential or secret from storage.
#[derive(Debug, Clone, Serialize, Deserialize, Attenuate)]
pub struct Load<T> {
    #[serde(skip)]
    _marker: PhantomData<T>,
}

impl<T> Load<T> {
    /// Create a new load effect.
    pub fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<T> Default for Load<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl Attenuation for Load<dialog_credentials::Credential> {
    type Of = Key;
}

impl Effect for Load<dialog_credentials::Credential> {
    type Output = Result<dialog_credentials::Credential, CredentialError>;
}

impl Attenuation for Load<Secret> {
    type Of = Site;
}

impl Effect for Load<Secret> {
    type Output = Result<Secret, CredentialError>;
}

/// Remove a stored value from storage.
///
/// Idempotent: retracting an address that holds nothing succeeds. Callers
/// that need to distinguish "was present" from "was absent" should
/// [`Load`] first.
#[derive(Debug, Clone, Serialize, Deserialize, Attenuate)]
pub struct Retract<T> {
    #[serde(skip)]
    _marker: PhantomData<T>,
}

impl<T> Retract<T> {
    /// Create a new retract effect.
    pub fn new() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<T> Default for Retract<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl Attenuation for Retract<dialog_credentials::Credential> {
    type Of = Key;
}

impl Effect for Retract<dialog_credentials::Credential> {
    type Output = Result<(), CredentialError>;
}

impl Attenuation for Retract<Secret> {
    type Of = Site;
}

impl Effect for Retract<Secret> {
    type Output = Result<(), CredentialError>;
}

/// Errors that can occur during credential operations.
#[derive(Debug, Error)]
pub enum CredentialError {
    /// Credential not found at the given address.
    #[error("Credential not found: {0}")]
    NotFound(String),

    /// Storage error while reading or writing a credential.
    #[error("Storage error: {0}")]
    Storage(String),

    /// Credential data is corrupted or unreadable.
    #[error("Corrupted credential: {0}")]
    Corrupted(String),

    /// The credential is not handed to whoever asked: a key is held only
    /// by its owner.
    #[error("Credential withheld: {0}")]
    Withheld(String),
}

/// Why a [`Create`] did not save its credential.
///
/// A type of its own, so that a `match` over every [`CredentialError`] goes
/// on compiling: no other operation meets a credential that is in its way.
#[derive(Debug, Error)]
pub enum CreateError {
    /// A credential is kept at the given address already, and a create
    /// does not replace it.
    #[error("Credential already exists: {0}")]
    AlreadyExists(String),

    /// The store could not be asked, or could not save it.
    #[error(transparent)]
    Credential(#[from] CredentialError),
}

impl From<StorageError> for CredentialError {
    fn from(e: StorageError) -> Self {
        Self::Storage(e.to_string())
    }
}

/// A credential that could not be loaded is not an access decision: nothing
/// was weighed and refused, the material needed to decide was unavailable.
impl From<CredentialError> for AuthorizeError {
    fn from(e: CredentialError) -> Self {
        Self::Unavailable {
            detail: e.to_string(),
        }
    }
}

impl From<Infallible> for CredentialError {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}
