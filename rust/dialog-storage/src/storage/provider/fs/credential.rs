//! Credential Load/Save for filesystem storage.
//!
//! Layout: `{space_root}/credential/{address}`

use super::{FileSystem, FileSystemError, FileSystemHandle};
use base58::ToBase58;
use dialog_capability::{Capability, Provider};
use dialog_credentials::{Credential, CredentialExport};
use dialog_effects::credential::prelude::{
    CreateCredentialExt, LoadCredentialExt, LoadSecretExt, RetractCredentialExt, RetractSecretExt,
    SaveCredentialExt, SaveSecretExt,
};
use dialog_effects::credential::{Create, CredentialError, Load, Retract, Save, Secret};

const CREDENTIAL: &str = "credential";
const KEY: &str = "key";
const SITE: &str = "site";

impl FileSystem {
    /// Returns the handle for a key credential at the given address.
    /// Layout: `{space_root}/credential/key/{address}`
    pub fn credential_key(&self, address: &str) -> Result<FileSystemHandle, FileSystemError> {
        self.resolve(CREDENTIAL)?.resolve(KEY)?.resolve(address)
    }

    /// Returns the handle for a site secret at the given address.
    /// Layout: `{space_root}/credential/site/{hash(address)}`
    pub fn credential_site(&self, address: &str) -> Result<FileSystemHandle, FileSystemError> {
        let key = blake3::hash(address.as_bytes()).as_bytes().to_base58();
        self.resolve(CREDENTIAL)?.resolve(SITE)?.resolve(&key)
    }
}

#[dialog_capability::provider]
impl Provider<Load<Credential>> for FileSystem {
    async fn execute(
        &self,
        input: Capability<Load<Credential>>,
    ) -> Result<Credential, CredentialError> {
        let handle = self.credential_key(input.address())?;
        let data = handle.read().await?;
        let export = CredentialExport::try_from(data)
            .map_err(|e| CredentialError::Corrupted(e.to_string()))?;
        if matches!(export, CredentialExport::Signer(_)) {
            handle.narrow_secret().await;
        }

        Credential::import(export)
            .await
            .map_err(|e| CredentialError::Corrupted(e.to_string()))
    }
}

#[dialog_capability::provider]
impl Provider<Create<Credential>> for FileSystem {
    async fn execute(&self, input: Capability<Create<Credential>>) -> Result<(), CredentialError> {
        let handle = self.credential_key(input.address())?;
        let export = input
            .credential()
            .export()
            .await
            .map_err(|e| CredentialError::Storage(e.to_string()))?;

        let created = match &export {
            CredentialExport::Signer(_) => handle.create_secret(export.as_bytes()).await?,
            CredentialExport::Verifier(_) => handle.create_atomic(export.as_bytes()).await?,
        };
        if !created {
            return Err(CredentialError::AlreadyExists(input.address().to_string()));
        }
        Ok(())
    }
}

#[dialog_capability::provider]
impl Provider<Save<Credential>> for FileSystem {
    async fn execute(&self, input: Capability<Save<Credential>>) -> Result<(), CredentialError> {
        let handle = self.credential_key(input.address())?;
        let export = input
            .credential()
            .export()
            .await
            .map_err(|e| CredentialError::Storage(e.to_string()))?;

        match &export {
            CredentialExport::Signer(_) => handle.write_secret(export.as_bytes()).await?,
            CredentialExport::Verifier(_) => handle.replace(export.as_bytes()).await?,
        }
        Ok(())
    }
}

#[dialog_capability::provider]
impl Provider<Retract<Credential>> for FileSystem {
    async fn execute(&self, input: Capability<Retract<Credential>>) -> Result<(), CredentialError> {
        let handle = self.credential_key(input.address())?;
        handle.remove().await?;
        Ok(())
    }
}

#[dialog_capability::provider]
impl Provider<Load<Secret>> for FileSystem {
    async fn execute(&self, input: Capability<Load<Secret>>) -> Result<Secret, CredentialError> {
        let handle = self.credential_site(input.address().as_str())?;
        let data = handle.read().await?;
        handle.narrow_secret().await;
        Ok(Secret::from(data))
    }
}

#[dialog_capability::provider]
impl Provider<Save<Secret>> for FileSystem {
    async fn execute(&self, input: Capability<Save<Secret>>) -> Result<(), CredentialError> {
        let handle = self.credential_site(input.address().as_str())?;
        handle.write_secret(input.secret().as_bytes()).await?;
        Ok(())
    }
}

#[dialog_capability::provider]
impl Provider<Retract<Secret>> for FileSystem {
    async fn execute(&self, input: Capability<Retract<Secret>>) -> Result<(), CredentialError> {
        let handle = self.credential_site(input.address().as_str())?;
        handle.remove().await?;
        Ok(())
    }
}

#[cfg(test)]
mod concurrent_tests;

#[cfg(test)]
mod given_up_tests;

#[cfg(all(test, unix))]
mod permission_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::helpers::{test_credential, unique_did, unique_name};
    use crate::resource::Resource;
    use dialog_effects::prelude::*;
    use dialog_effects::storage::{Directory, Location as StorageLocation};
    use dialog_varsig::Principal;

    #[dialog_common::test]
    async fn it_retracts_a_stored_site_secret() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-cred-retract"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        did.clone()
            .credential()
            .site("example.com")
            .save(Secret::from(vec![1u8, 2, 3]))
            .perform(&provider)
            .await?;

        did.clone()
            .credential()
            .site("example.com")
            .retract()
            .perform(&provider)
            .await?;

        let result = did
            .credential()
            .site("example.com")
            .load()
            .perform(&provider)
            .await;

        assert!(matches!(result, Err(CredentialError::NotFound(_))));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_retracts_a_missing_site_secret_without_error() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-cred-retract-absent"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        did.credential()
            .site("never-saved.example")
            .retract()
            .perform(&provider)
            .await?;

        Ok(())
    }

    #[dialog_common::test]
    async fn it_leaves_other_site_secrets_intact() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-cred-retract-other"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        did.clone()
            .credential()
            .site("first.example")
            .save(Secret::from(vec![1u8]))
            .perform(&provider)
            .await?;
        did.clone()
            .credential()
            .site("second.example")
            .save(Secret::from(vec![2u8]))
            .perform(&provider)
            .await?;

        did.clone()
            .credential()
            .site("first.example")
            .retract()
            .perform(&provider)
            .await?;

        let survivor = did
            .credential()
            .site("second.example")
            .load()
            .perform(&provider)
            .await?;

        assert_eq!(survivor.as_bytes(), &[2u8]);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_not_found_for_missing_credential() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-cred-not-found"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        let result = did.credential().key("self").load().perform(&provider).await;

        assert!(matches!(result, Err(CredentialError::NotFound(_))));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_returns_not_found_for_a_missing_site_secret() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-site-not-found"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        let result = did
            .credential()
            .site("never-saved.example")
            .load()
            .perform(&provider)
            .await;

        assert!(matches!(result, Err(CredentialError::NotFound(_))));
        Ok(())
    }

    #[dialog_common::test]
    async fn it_saves_and_loads_credential() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-cred-save-load"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let cred = test_credential().await;
        let expected_did = cred.did();

        // Save
        did.clone()
            .credential()
            .key("self")
            .save(cred)
            .perform(&provider)
            .await?;

        // Load
        let loaded = did
            .credential()
            .key("self")
            .load()
            .perform(&provider)
            .await?;

        assert_eq!(loaded.did(), expected_did);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_overwrites_credential_at_same_address() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-cred-overwrite"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        let cred1 = test_credential().await;
        let cred2 = test_credential().await;
        let expected_did = cred2.did();

        // Save first credential
        did.clone()
            .credential()
            .key("self")
            .save(cred1)
            .perform(&provider)
            .await?;

        // Save second credential at same address
        did.clone()
            .credential()
            .key("self")
            .save(cred2)
            .perform(&provider)
            .await?;

        // Load should return second credential
        let loaded = did
            .credential()
            .key("self")
            .load()
            .perform(&provider)
            .await?;

        assert_eq!(loaded.did(), expected_did);
        Ok(())
    }

    #[dialog_common::test]
    async fn it_isolates_credentials_by_address() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-cred-isolate"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        let cred1 = test_credential().await;
        let cred2 = test_credential().await;
        let expected_did1 = cred1.did();
        let expected_did2 = cred2.did();

        // Save to different addresses
        did.clone()
            .credential()
            .key("addr1")
            .save(cred1)
            .perform(&provider)
            .await?;

        did.clone()
            .credential()
            .key("addr2")
            .save(cred2)
            .perform(&provider)
            .await?;

        // Load from each address
        let loaded1 = did
            .clone()
            .credential()
            .key("addr1")
            .load()
            .perform(&provider)
            .await?;

        let loaded2 = did
            .credential()
            .key("addr2")
            .load()
            .perform(&provider)
            .await?;

        assert_eq!(loaded1.did(), expected_did1);
        assert_eq!(loaded2.did(), expected_did2);
        Ok(())
    }
}
