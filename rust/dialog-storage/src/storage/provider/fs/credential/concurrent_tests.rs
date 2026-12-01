//! A credential or site secret read while another opener of the same
//! directory saves it is either absent or whole: a reader never sees an
//! empty or partial file, and during an overwrite it sees the old value or
//! the new, never a mix.
//!
//! Two providers open the same directory, as two processes of one
//! profile would, and run on two threads. The window a non-atomic save
//! leaves is a race, so each case runs many rounds and fails on the first
//! read that is neither absent nor one of the values written.
//!
//! Native only, as the race needs two threads over one directory. On wasm
//! both web spaces keep credentials and site secrets in IndexedDB, where a
//! save is one `put` in a `readwrite` transaction that no reader sees
//! half-applied. There `indexeddb::credential::tests`
//! `it_saves_and_loads_credential` pins a credential's save and load, and
//! `it_retracts_a_stored_site_secret` a site secret's save and retract,
//! each with one reader. No test there loads a saved site secret, and none
//! covers a concurrent reader on the web.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use dialog_credentials::Credential;
use dialog_effects::credential::{CredentialError, Secret};
use dialog_effects::prelude::*;
use dialog_effects::storage::{Directory, Location as StorageLocation};
use dialog_varsig::{Did, Principal};

use super::super::FileSystem;
use crate::helpers::{test_credential, unique_did, unique_name};
use crate::resource::Resource as _;

/// Rounds of writes each case makes.
const ROUNDS: usize = 2000;

/// How the writer saves each round.
#[derive(Clone, Copy, Debug)]
enum Saving {
    /// Retract, then save: every save is a first save.
    First,
    /// Save the two values in turn over one another.
    Over,
}

/// What a read found that it must not have.
type Torn = Vec<String>;

/// Runs `writer` and `reader` on two threads, each with a provider of its
/// own on `location`, until the writer has made its rounds.
fn race<W, R>(location: StorageLocation, writer: W, reader: R) -> Torn
where
    // bare-send-ok: native-only, each closure moves to its own OS thread through thread::spawn
    W: Fn(FileSystem, usize) -> futures_util::future::BoxFuture<'static, ()> + Send + 'static,
    R: Fn(FileSystem) -> futures_util::future::BoxFuture<'static, Option<String>> + Send + 'static,
{
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime")
    };
    let done = Arc::new(AtomicBool::new(false));
    let writing = {
        let done = Arc::clone(&done);
        let location = location.clone();
        thread::spawn(move || {
            runtime().block_on(async move {
                let provider = FileSystem::open(&location).await.expect("opens");
                for round in 0..ROUNDS {
                    writer(provider.clone(), round).await;
                }
            });
            done.store(true, Ordering::Release);
        })
    };
    let reading = {
        let done = Arc::clone(&done);
        thread::spawn(move || {
            runtime().block_on(async move {
                let provider = FileSystem::open(&location).await.expect("opens");
                let mut torn = Torn::new();
                while !done.load(Ordering::Acquire) {
                    if let Some(read) = reader(provider.clone()).await
                        && torn.len() < 5
                    {
                        torn.push(read);
                    }
                }
                torn
            })
        })
    };
    writing.join().expect("the writer finishes");
    reading.join().expect("the reader finishes")
}

/// A key credential read during `saving` is absent or one of the saved.
async fn credential_case(saving: Saving) -> Torn {
    let location = StorageLocation::new(Directory::Temp, unique_name("fs-cred-race"));
    let did: Did = unique_did().await;
    let values: [Credential; 2] = [test_credential().await, test_credential().await];
    let dids = [values[0].did(), values[1].did()];
    let writer_did = did.clone();
    race(
        location,
        move |provider, round| {
            let did = writer_did.clone();
            let value = values[round % 2].clone();
            Box::pin(async move {
                if let Saving::First = saving {
                    did.clone()
                        .credential()
                        .key("self")
                        .retract()
                        .perform(&provider)
                        .await
                        .expect("retracts");
                }
                did.credential()
                    .key("self")
                    .save(value)
                    .perform(&provider)
                    .await
                    .expect("saves");
            })
        },
        move |provider| {
            let did = did.clone();
            let dids = dids.clone();
            Box::pin(async move {
                match did.credential().key("self").load().perform(&provider).await {
                    Ok(loaded) if dids.contains(&loaded.did()) => None,
                    Err(CredentialError::NotFound(_)) => None,
                    other => Some(format!("{other:?}")),
                }
            })
        },
    )
}

/// A site secret read during `saving` is absent or one of the saved.
async fn secret_case(saving: Saving) -> Torn {
    let location = StorageLocation::new(Directory::Temp, unique_name("fs-secret-race"));
    let did: Did = unique_did().await;
    let values: [Vec<u8>; 2] = [vec![0xA1; 4096], vec![0xB2; 4096]];
    let writer_did = did.clone();
    let written = values.clone();
    race(
        location,
        move |provider, round| {
            let did = writer_did.clone();
            let value = written[round % 2].clone();
            Box::pin(async move {
                if let Saving::First = saving {
                    did.clone()
                        .credential()
                        .site("example.com")
                        .retract()
                        .perform(&provider)
                        .await
                        .expect("retracts");
                }
                did.credential()
                    .site("example.com")
                    .save(Secret::from(value))
                    .perform(&provider)
                    .await
                    .expect("saves");
            })
        },
        move |provider| {
            let did = did.clone();
            let values = values.clone();
            Box::pin(async move {
                match did
                    .credential()
                    .site("example.com")
                    .load()
                    .perform(&provider)
                    .await
                {
                    Ok(loaded) if values.iter().any(|value| loaded.as_bytes() == value) => None,
                    Err(CredentialError::NotFound(_)) => None,
                    Ok(loaded) => Some(format!("a secret of {} bytes", loaded.as_bytes().len())),
                    Err(error) => Some(format!("{error:?}")),
                }
            })
        },
    )
}

/// A key credential read during its first saves is absent or whole.
#[dialog_common::test]
async fn a_credential_read_during_its_first_save_is_absent_or_whole() {
    let torn = credential_case(Saving::First).await;
    assert!(torn.is_empty(), "reads during a first save: {torn:?}");
}

/// A key credential read while it is overwritten is the old or the new.
#[dialog_common::test]
async fn a_credential_read_during_an_overwrite_is_the_old_or_the_new() {
    let torn = credential_case(Saving::Over).await;
    assert!(torn.is_empty(), "reads during an overwrite: {torn:?}");
}

/// A site secret read during its first saves is absent or whole.
#[dialog_common::test]
async fn a_secret_read_during_its_first_save_is_absent_or_whole() {
    let torn = secret_case(Saving::First).await;
    assert!(torn.is_empty(), "reads during a first save: {torn:?}");
}

/// A site secret read while it is overwritten is the old or the new.
#[dialog_common::test]
async fn a_secret_read_during_an_overwrite_is_the_old_or_the_new() {
    let torn = secret_case(Saving::Over).await;
    assert!(torn.is_empty(), "reads during an overwrite: {torn:?}");
}
