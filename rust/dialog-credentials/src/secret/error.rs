//! Errors from sealing and revealing secrets.

use crate::ed25519::{Ed25519KeyError, Ed25519SignerError};

/// Errors from sealing, revealing and deriving.
///
/// [`Seal::conceal`]: super::Seal::conceal
/// [`Secret::reveal`]: super::Secret::reveal
/// [`Secret::derive`]: super::Secret::derive
#[derive(Debug, Clone)]
#[allow(missing_copy_implementations)] // Crypto carries a String
pub enum SecretError {
    /// A sealed secret could not be revealed.
    ///
    /// The message was sealed to a different identity or context, or it has
    /// been tampered with. These are deliberately not distinguished: telling
    /// them apart would let an attacker probe which part of a forged message
    /// was wrong.
    Failed,

    /// A sealed secret is malformed or truncated.
    Malformed,

    /// No X25519 agreement key is available for this identity.
    ///
    /// Only reachable on the browser, for a key restored from an archive
    /// written before agreement keys were stored.
    AgreementKeyUnavailable,

    /// The bytes given as the label of a [`Context`](super::Context) hold one
    /// that ends a label, `0x00` or `0x01`.
    InvalidContext,

    /// The recipient's DID does not yield a usable agreement key.
    InvalidRecipient,

    /// A platform crypto operation failed: agreement, HKDF, AEAD, or
    /// importing a derived seed as a signer.
    Crypto(String),
}

impl std::fmt::Display for SecretError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Failed => write!(f, "could not reveal secret"),
            Self::Malformed => write!(f, "malformed sealed secret"),
            Self::AgreementKeyUnavailable => {
                write!(f, "no agreement key available for this identity")
            }
            Self::InvalidContext => {
                write!(f, "a context holds no byte 0x00 and no byte 0x01")
            }
            Self::InvalidRecipient => write!(f, "recipient has no usable agreement key"),
            Self::Crypto(e) => write!(f, "crypto operation failed: {e}"),
        }
    }
}

impl std::error::Error for SecretError {}

impl From<Ed25519KeyError> for SecretError {
    fn from(e: Ed25519KeyError) -> Self {
        match e {
            Ed25519KeyError::AgreementKeyUnavailable => Self::AgreementKeyUnavailable,
            other => Self::Crypto(other.to_string()),
        }
    }
}

impl From<Ed25519SignerError> for SecretError {
    fn from(e: Ed25519SignerError) -> Self {
        match e {
            Ed25519SignerError::Key(key) => key.into(),
            other => Self::Crypto(other.to_string()),
        }
    }
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
impl From<crate::key::WebCryptoError> for SecretError {
    fn from(e: crate::key::WebCryptoError) -> Self {
        Self::Crypto(e.to_string())
    }
}
