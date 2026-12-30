//! A branch deleted and made again under its name loses no write, on the
//! device or at a remote, and goes on syncing (#2402).
//!
//! Native only: a device here is a directory. In the browser
//! `made_again_tests` of `dialog-repository` runs the same on the volatile
//! provider, without a remote.
#![cfg(not(target_arch = "wasm32"))]
// Exercises the one-shot `.commit().publish().perform(..)`, as `e2e.rs` does:
// a lost race has to fail here, and `Branch::transact` would try again.
#![allow(deprecated)]

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Update as _, Value};
use dialog_credentials::{Credential, Ed25519Signer, SignerCredential};
use dialog_effects::MethodExt as _;
use dialog_effects::branch::prelude::*;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{open_peer_as, test_owned};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    Branch, ConnectedReplica, Download, Repository, RepositoryExt as _, Revision, SiteAddress,
    contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_storage::resource::Resource;
use dialog_varsig::Principal;
use futures_util::TryStreamExt as _;
use std::collections::BTreeSet;
use std::path::Path;

struct Device {
    env: Peer<NativeSpace, Session>,
    space: Repository,
    origin: ConnectedReplica,
}

async fn device(out: &Path, name: &str, seed: u8, signer: &Ed25519Signer) -> Result<Device> {
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let base = Directory::At(out.join(name).to_string_lossy().into_owned());
    let key = SignerCredential::from(Ed25519Signer::import(&[seed; 32]).await?);
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer_as(storage, Location::new(base, "home"), key).await?;
    let env = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    let chain = owned
        .access()
        .claim(&owned)
        .delegate(peer.did())
        .perform(&env)
        .await?;
    peer.access().save(chain).perform(&env).await?;
    let vault = Location::at(out.join("vault").to_string_lossy().to_string());
    let host = Principal::did(&Ed25519Signer::import(&[9u8; 32]).await?);
    contact(&host)
        .add_address(SiteAddress::Fs(FsAddress::new(vault)))
        .name("origin")
        .perform(&env)
        .await?;
    let space = peer.space("replica").open().perform(&env).await?;
    let origin = contact("origin")
        .connect()
        .repository(Principal::did(signer))
        .open()
        .perform(&env)
        .await?;
    Ok(Device { env, space, origin })
}

impl Device {
    async fn branch(&self, name: &str) -> Result<Branch> {
        Ok(self.space.branch(name).open().perform(&self.env).await?)
    }
    async fn track(&self, branch: &Branch) -> Result<()> {
        let there = self
            .origin
            .branch(branch.name())
            .open()
            .perform(&self.env)
            .await?;
        branch.set_upstream(there).perform(&self.env).await?;
        Ok(())
    }
    async fn create(&self, name: &str, at: Option<Revision>) -> Result<Branch> {
        let subject = Subject::from(self.space.did());
        let make = subject.writer().branches().branch(name).create();
        match at {
            Some(head) => make.revision(head).perform(&self.env).await?,
            None => make.perform(&self.env).await?,
        };
        self.branch(name).await
    }
    async fn delete(&self, name: &str) -> Result<()> {
        let head = self.branch(name).await?.revision();
        let subject = Subject::from(self.space.did());
        subject
            .voider()
            .branches()
            .branch(name)
            .delete(head)
            .perform(&self.env)
            .await?;
        Ok(())
    }
    async fn write(&self, branch: &Branch, of: &str) -> Result<()> {
        let mut batch = Changes::new();
        batch.associate(
            "user/name".parse()?,
            of.parse::<Entity>()?,
            Value::String(of.into()),
            Cardinality::One,
        );
        branch
            .transaction()
            .integrate(batch)
            .commit()
            .publish()
            .perform(&self.env)
            .await?;
        branch.refresh(&self.env).await?;
        Ok(())
    }
    async fn read(&self, branch: &Branch) -> Result<BTreeSet<String>> {
        branch.refresh(&self.env).await?;
        let found: Vec<_> = branch
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&self.env)
            .await?
            .try_collect()
            .await?;
        Ok(found
            .into_iter()
            .map(|claim| claim.of.to_string())
            .collect())
    }
    async fn pull(&self, branch: &Branch) -> Result<()> {
        let pull = branch.pull(Download::MinimalRanges);
        pull.perform(&self.env).await?;
        Ok(())
    }
}

/// What of `all` is not in `held`.
fn missing(all: &BTreeSet<String>, held: &BTreeSet<String>) -> Vec<String> {
    all.difference(held).cloned().collect()
}

/// How the branch deleted left the device, or `main` of it.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    Merged,
    Pushed,
    /// Pushed, and pulled by another device.
    Seen,
}

/// Where the branch made again begins.
#[derive(Clone, Copy, Debug)]
enum From {
    /// Where the one deleted began.
    Start,
    /// At the head of `main` now.
    Main,
    Nothing,
}

/// Make a branch of `first` commits, let it leave as `way` says, delete it,
/// make it again at `from` with `second` commits, and sync.
async fn play(way: Way, from: From, first: usize, second: usize) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let signer = Ed25519Signer::import(&[7; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let vault = Location::at(dir.path().join("vault").to_string_lossy().to_string());
    let credential = Credential::Signer(owned.credential().clone());
    let save = owned.did().credential().key("self").save(credential);
    save.perform(&FileSystem::open(&vault).await?).await?;
    let one = device(dir.path(), "one", 21, &signer).await?;
    let two = device(dir.path(), "two", 22, &signer).await?;

    let main = one.create("main", None).await?;
    one.track(&main).await?;
    one.write(&main, "doc:start").await?;
    let start = main.revision().context("a head")?;
    let side = one.create("side", Some(start.clone())).await?;
    let mut all = BTreeSet::from(["doc:start".to_string()]);
    for at in 0..first {
        let doc = format!("doc:first/{at}");
        one.write(&side, &doc).await?;
        all.insert(doc);
    }
    let away = two.branch("side").await?;
    if way == Way::Merged {
        one.write(&main, "doc:main").await?;
        all.insert("doc:main".into());
        let pull = main.pull(Download::MinimalRanges).from(&side);
        pull.perform(&one.env).await?;
        main.refresh(&one.env).await?;
    } else {
        one.track(&side).await?;
        side.push().perform(&one.env).await?;
        two.track(&away).await?;
        if way == Way::Seen {
            two.pull(&away).await?;
        }
    }

    one.delete("side").await?;
    let at = match from {
        From::Start => Some(start),
        From::Main => main.revision(),
        From::Nothing => None,
    };
    let side = one.create("side", at).await?;
    for at in 0..second {
        let doc = format!("doc:second/{at}");
        one.write(&side, &doc).await?;
        all.insert(doc);
    }
    if way == Way::Merged {
        let pull = main.pull(Download::MinimalRanges).from(&side);
        pull.perform(&one.env).await?;
        assert_eq!(missing(&all, &one.read(&main).await?), [""; 0]);
        return Ok(());
    }

    one.track(&side).await?;
    let push = side.push().perform(&one.env).await;
    assert!(push.is_err(), "the remote holds the branch deleted");
    one.pull(&side).await?;
    side.push().perform(&one.env).await?;
    assert_eq!(missing(&all, &one.read(&side).await?), [""; 0]);
    two.pull(&away).await?;
    assert_eq!(missing(&all, &two.read(&away).await?), [""; 0]);

    two.write(&away, "doc:two").await?;
    away.push().perform(&two.env).await?;
    all.insert("doc:two".into());
    one.pull(&side).await?;
    assert_eq!(missing(&all, &one.read(&side).await?), [""; 0]);
    Ok(())
}

async fn plays(way: Way) -> Result<()> {
    for from in [From::Start, From::Main, From::Nothing] {
        for (first, second) in [(1, 1), (1, 2), (2, 1), (2, 2), (3, 1)] {
            let played = play(way, from, first, second).await;
            played.with_context(|| format!("{way:?} {from:?} {first} {second}"))?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_merges_a_branch_made_again() -> Result<()> {
    plays(Way::Merged).await
}

#[dialog_common::test]
async fn it_syncs_a_branch_made_again_that_was_pushed() -> Result<()> {
    plays(Way::Pushed).await
}

#[dialog_common::test]
async fn it_syncs_a_branch_made_again_that_another_device_holds() -> Result<()> {
    plays(Way::Seen).await
}
