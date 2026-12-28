//! Of the openers that create a key, or a space, at one location at once, one
//! succeeds. Every other is refused as [`StorageError::AlreadyExists`], loads
//! what the first one kept, and leaves nothing of its own.
//!
//! Each runs on the provider a build keeps its keys in, natively and in the
//! browser, and in memory, where the openers share one store.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_capability::{Capability, Provider, Subject, did};
use dialog_common::ConditionalSync;
use dialog_credentials::Credential;
use dialog_effects::credential::CredentialError;
use dialog_effects::storage::{
    Create, Directory, Load, Location, LocationExt as _, Storage as StorageFx, StorageError,
};
use dialog_varsig::Principal as _;
use futures_util::future::join_all;

use super::{CredentialStore, Storage, VolatileSpace};
use crate::helpers::{test_credential, unique_name};

#[cfg(not(target_arch = "wasm32"))]
use super::NativeSpace as KeptSpace;
#[cfg(target_arch = "wasm32")]
use super::WebSpace as KeptSpace;

const ROUNDS: usize = 20;
const OPENERS: usize = 4;

fn at(location: &Location) -> Capability<Location> {
    Subject::from(did!("local:storage"))
        .attenuate(StorageFx)
        .attenuate(location.clone())
}

/// `openers` each create at one new location at once, round after round.
async fn one_creates<Env>(openers: &[Env]) -> anyhow::Result<()>
where
    Env: Provider<Load> + Provider<Create> + ConditionalSync,
{
    for round in 0..ROUNDS {
        let location = Location::new(Directory::Temp, unique_name("first-create"));
        let mut keys = Vec::new();
        for _ in openers {
            keys.push(test_credential().await);
        }
        let creates = openers.iter().zip(&keys).map(|(opener, key)| {
            let create = at(&location).create(key.clone());
            async move { create.perform(opener).await }
        });
        let created = join_all(creates).await;

        let mut kept = Vec::new();
        for result in &created {
            match result {
                Ok(credential) => kept.push(credential.did()),
                Err(error) => assert!(
                    matches!(error, StorageError::AlreadyExists(_)),
                    "round {round}: {error}"
                ),
            }
        }
        assert_eq!(kept.len(), 1, "round {round}: {created:?}");
        for opener in openers {
            let loaded: Credential = at(&location).load().perform(opener).await?;
            assert_eq!(loaded.did(), kept[0], "round {round}");
        }
        // One that comes later is refused too, and replaces nothing.
        let late = at(&location)
            .create(test_credential().await)
            .perform(&openers[0])
            .await;
        assert!(matches!(late, Err(StorageError::AlreadyExists(_))));
        let loaded = at(&location).load().perform(&openers[0]).await?;
        assert_eq!(loaded.did(), kept[0], "round {round}");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_one_key_of_openers_with_a_store_each() -> anyhow::Result<()> {
    one_creates(&[(); OPENERS].map(|()| CredentialStore::<KeptSpace>::new())).await
}

#[dialog_common::test]
async fn it_keeps_one_key_of_openers_that_share_a_volatile_store() -> anyhow::Result<()> {
    let store = CredentialStore::<VolatileSpace>::new();
    one_creates(&[(); OPENERS].map(|()| store.clone())).await
}

#[dialog_common::test]
async fn it_gives_a_space_one_identity_of_openers_with_a_storage_each() -> anyhow::Result<()> {
    one_creates(&[(); OPENERS].map(|()| Storage::<KeptSpace>::default())).await
}

#[dialog_common::test]
async fn it_gives_a_space_one_identity_of_openers_that_share_a_volatile_storage()
-> anyhow::Result<()> {
    let storage = Storage::<VolatileSpace>::volatile();
    one_creates(&[(); OPENERS].map(|()| storage.clone())).await
}

/// A space whose identity cannot be read is not replaced, and a create there
/// says why it cannot be read. Native only: a test puts bytes that are no
/// identity on disk by hand, and IndexedDB keeps no bytes for one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_says_why_the_identity_it_does_not_replace_cannot_be_read() -> anyhow::Result<()> {
    let root = tempfile::tempdir()?;
    let directory = Directory::At(root.path().to_string_lossy().into_owned());
    let location = Location::new(directory, "space");
    let identity = root.path().join("space/credential/key/self");
    std::fs::create_dir_all(identity.parent().expect("a directory"))?;
    std::fs::write(&identity, b"no identity")?;

    let storage = Storage::<KeptSpace>::default();
    let create = at(&location).create(test_credential().await);
    let refused = create.perform(&storage).await;
    assert!(
        matches!(&refused, Err(StorageError::AlreadyExists(why)) if why.contains("cannot be read")),
        "{refused:?}"
    );
    assert_eq!(std::fs::read(&identity)?, b"no identity");
    Ok(())
}

/// A program that names every credential error 0.5.0 had goes on compiling:
/// this stops compiling when [`CredentialError`] gets a variant.
#[dialog_common::test]
async fn it_has_the_credential_errors_of_0_5_0() {
    let is_missing = |error: CredentialError| match error {
        CredentialError::NotFound(_) => true,
        CredentialError::Storage(_)
        | CredentialError::Corrupted(_)
        | CredentialError::Withheld(_) => false,
    };
    assert!(is_missing(CredentialError::NotFound("app".into())));
    assert!(!is_missing(CredentialError::Storage("app".into())));
}
