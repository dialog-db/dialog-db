//! Web credential identity for the FS provider.
//!
//! A web signer credential is a non-extractable WebCrypto key, so its *private*
//! material can't be written to or recovered from the byte-compatible on-disk
//! form. But a directory's **identity** — its public key, hence its
//! [`Did`](dialog_varsig::Did) — is byte-serializable on every target. These
//! providers persist and read just that identity at `credential/key/{address}`,
//! which is all a subject check (and space mounting) needs:
//!
//! - [`Save<Credential>`] writes the credential's public identity via
//!   [`Credential::to_identity_bytes`]. Saving a signer on the web therefore
//!   stores only its verifier — the private key is not persisted (it can't be).
//! - [`Load<Credential>`] reads those bytes back as a DID-only verifier via
//!   [`Credential::identity`].
//!
//! `Secret` storage remains the IndexedDb provider's job on the web.

use super::{FileSystem, FileSystemError, Swap};
use dialog_capability::{Capability, Provider};
use dialog_credentials::Credential;
use dialog_effects::credential::prelude::{
    CreateCredentialExt, LoadCredentialExt, RetractCredentialExt, SaveCredentialExt,
};
use dialog_effects::credential::{Create, CredentialError, Load, Retract, Save};

const CREDENTIAL: &str = "credential";
const KEY: &str = "key";

impl FileSystem {
    /// Handle for the credential key at `credential/key/{address}`.
    fn credential_key(&self, address: &str) -> Result<super::FileSystemHandle, CredentialError> {
        Ok(self.resolve(CREDENTIAL)?.resolve(KEY)?.resolve(address)?)
    }
}

#[dialog_capability::provider]
impl Provider<Load<Credential>> for FileSystem {
    async fn execute(
        &self,
        input: Capability<Load<Credential>>,
    ) -> Result<Credential, CredentialError> {
        let bytes = self.credential_key(input.address())?.read().await?;
        // A file is there before its contents are: an empty one is a write
        // that has not finished, or never will, and keeps nothing.
        if bytes.is_empty() {
            return Err(CredentialError::NotFound(input.address().to_string()));
        }
        Credential::identity(&bytes).map_err(|e| CredentialError::Corrupted(e.to_string()))
    }
}

#[dialog_capability::provider]
impl Provider<Create<Credential>> for FileSystem {
    async fn execute(&self, input: Capability<Create<Credential>>) -> Result<(), CredentialError> {
        let handle = self.credential_key(input.address())?;
        let bytes = input.credential().to_identity_bytes();
        if !handle.create_atomic(&bytes).await? {
            return Err(CredentialError::AlreadyExists(input.address().to_string()));
        }
        Ok(())
    }
}

#[dialog_capability::provider]
impl Provider<Save<Credential>> for FileSystem {
    async fn execute(&self, input: Capability<Save<Credential>>) -> Result<(), CredentialError> {
        // Only the public identity is persisted; a non-extractable web signer
        // cannot be stored, and the identity is all the FS layout needs.
        let bytes = input.credential().to_identity_bytes();
        // As one step, and a retract too: neither lands over a later one that
        // succeeded where its caller gives up.
        self.credential_key(input.address())?
            .swap(move |_| Ok::<_, FileSystemError>((Swap::Put(bytes), ())))
            .await?;
        Ok(())
    }
}

#[dialog_capability::provider]
impl Provider<Retract<Credential>> for FileSystem {
    async fn execute(&self, input: Capability<Retract<Credential>>) -> Result<(), CredentialError> {
        self.credential_key(input.address())?
            .swap(|_| Ok::<_, FileSystemError>((Swap::Remove, ())))
            .await?;
        Ok(())
    }
}
