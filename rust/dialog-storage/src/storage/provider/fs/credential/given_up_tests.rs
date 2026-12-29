//! What is saved, created or removed after a change of the same file that its
//! caller gave up is not taken back when that one ends.
//!
//! Native only, as each change is given up over a file system made slow. On
//! the web a credential's identity is written by
//! [`swap`](super::super::FileSystemHandle::swap), which
//! `it_keeps_a_publish_that_follows_one_given_up` of `web.rs` tests; everything
//! else about a credential is in IndexedDB, where a change is one transaction.

use std::path::PathBuf;
use std::time::Duration;

use dialog_credentials::Credential;
use dialog_effects::credential::{CredentialError, Secret};
use dialog_effects::prelude::*;
use dialog_effects::storage::{Directory, Location as StorageLocation};
use dialog_varsig::{Did, Principal as _};
use tokio::time::sleep;

use super::super::native::slow::{self, give_up};
use super::super::{FileSystem, FileSystemHandle};
use crate::helpers::{test_credential, unique_did, unique_name};
use crate::resource::Resource as _;

/// How long the change that is given up takes over its last step.
const SLOW: Duration = Duration::from_millis(40);

/// A change of what is kept, to the value of a number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Change {
    Save(usize),
    Create(usize),
    Remove,
}

/// What is kept in the file.
enum Kept {
    /// A site's secret.
    Secret,
    /// One of these credentials.
    Credential(Vec<Credential>),
    /// What a certificate is kept by, with its own number for its contents.
    File,
}

struct Case {
    provider: FileSystem,
    did: Did,
    kept: Kept,
}

impl Case {
    async fn new(name: &str, kept: Kept) -> anyhow::Result<Self> {
        let name = unique_name(&format!("fs-given-up-{name}"));
        let location = StorageLocation::new(Directory::Temp, name);
        Ok(Self {
            provider: FileSystem::open(&location).await?,
            did: unique_did().await,
            kept,
        })
    }

    fn handle(&self) -> anyhow::Result<FileSystemHandle> {
        Ok(match self.kept {
            Kept::Secret => self.provider.credential_site("example.com")?,
            Kept::Credential(_) => self.provider.credential_key("self")?,
            Kept::File => self.provider.certificate()?.resolve("some")?,
        })
    }

    /// Make `change`, and say whether it was made: a create is not where
    /// something is kept already.
    async fn make(&self, change: Change) -> anyhow::Result<bool> {
        let (provider, credential) = (&self.provider, || self.did.clone().credential());
        match (&self.kept, change) {
            (Kept::Secret, Change::Save(value)) => {
                let secret = Secret::from(vec![value as u8]);
                let site = credential().site("example.com");
                site.save(secret).perform(provider).await?;
            }
            (Kept::Secret, Change::Remove) => {
                let site = credential().site("example.com");
                site.retract().perform(provider).await?;
            }
            (Kept::Credential(values), Change::Save(value)) => {
                let key = credential().key("self");
                key.save(values[value].clone()).perform(provider).await?;
            }
            (Kept::Credential(_), Change::Remove) => {
                let key = credential().key("self");
                key.retract().perform(provider).await?;
            }
            (Kept::Credential(values), Change::Create(value)) => {
                let key = credential().key("self");
                match key.create(values[value].clone()).perform(provider).await {
                    Err(CredentialError::AlreadyExists(_)) => return Ok(false),
                    made => made?,
                }
            }
            (Kept::File, Change::Save(value)) => self.handle()?.keep(&[value as u8]).await?,
            (Kept::File, Change::Remove) => self.handle()?.remove().await?,
            (Kept::Secret | Kept::File, Change::Create(_)) => unreachable!("neither is created"),
        }
        Ok(true)
    }

    /// The number of what is kept.
    async fn held(&self) -> anyhow::Result<Option<usize>> {
        let credential = || self.did.clone().credential();
        let loaded = match &self.kept {
            Kept::Secret => {
                let site = credential().site("example.com");
                let loaded = site.load().perform(&self.provider).await;
                loaded.map(|secret| usize::from(secret.as_bytes()[0]))
            }
            Kept::Credential(values) => {
                let loaded = credential().key("self").load().perform(&self.provider);
                loaded.await.map(|loaded| {
                    let same = |value: &Credential| value.did() == loaded.did();
                    values.iter().position(same).expect("one of the three")
                })
            }
            Kept::File => {
                let held = self.handle()?.read_optional().await?;
                return Ok(held.map(|held| usize::from(held[0])));
            }
        };
        match loaded {
            Ok(value) => Ok(Some(value)),
            Err(CredentialError::NotFound(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// Give up each of the changes at each of its steps, make each after it,
    /// and see that the second stands.
    async fn run(self) -> anyhow::Result<()> {
        let path = PathBuf::try_from(&self.handle()?)?;
        let changes = |value| {
            let create = matches!(self.kept, Kept::Credential(_)).then_some(Change::Create(value));
            [Change::Save(value), Change::Remove]
                .into_iter()
                .chain(create)
        };
        for first in changes(1) {
            for second in changes(2) {
                let mut stopped = 0;
                for polls in 1..=5 {
                    self.make(match first {
                        Change::Create(_) => Change::Remove,
                        _ => Change::Save(0),
                    })
                    .await?;
                    slow::next(&path, SLOW);
                    let ended = give_up(self.make(first), polls).await;
                    stopped += usize::from(ended.is_none());

                    let made = self.make(second).await?;
                    let held = self.held().await?;
                    let said = format!("{second:?} after {first:?}, given up after {polls} polls");
                    match (second, made) {
                        (Change::Remove, _) => assert_eq!(held, None, "{said}"),
                        (_, true) => assert_eq!(held, Some(2), "{said}"),
                        (_, false) => assert!(matches!(held, Some(0 | 1)), "{said}: {held:?}"),
                    }
                    sleep(SLOW * 2).await;
                    assert_eq!(self.held().await?, held, "{said}, later");
                }
                assert!(stopped > 0, "{first:?} was given up before its end");
            }
        }
        Ok(())
    }
}

/// Three credentials that hold a signing key.
async fn signers() -> Vec<Credential> {
    vec![
        test_credential().await,
        test_credential().await,
        test_credential().await,
    ]
}

#[tokio::test]
async fn it_keeps_what_follows_a_change_of_a_secret_given_up() -> anyhow::Result<()> {
    Case::new("secret", Kept::Secret).await?.run().await
}

#[tokio::test]
async fn it_keeps_what_follows_a_change_of_a_signer_given_up() -> anyhow::Result<()> {
    let kept = Kept::Credential(signers().await);
    Case::new("signer", kept).await?.run().await
}

#[tokio::test]
async fn it_keeps_what_follows_a_change_of_a_verifier_given_up() -> anyhow::Result<()> {
    let public = |signer: Credential| Credential::identity(&signer.to_identity_bytes());
    let signers = signers().await.into_iter();
    let kept = Kept::Credential(signers.map(public).collect::<Result<_, _>>()?);
    Case::new("verifier", kept).await?.run().await
}

/// A delegation is saved by `keep` and forgotten by `remove`. Its file is named
/// by what it holds, so a forget that lands late would remove what was saved
/// again since, and a save that lands late would bring back what was forgotten.
#[tokio::test]
async fn it_keeps_what_follows_a_change_of_a_certificate_given_up() -> anyhow::Result<()> {
    Case::new("certificate", Kept::File).await?.run().await
}
