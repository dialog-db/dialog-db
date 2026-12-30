//! The registry of a space that v0.5.1 and this release write in turn
//! (#2401).
//!
//! v0.5.1 opens no branch of a space whose registry is past format level 0,
//! so this release writes that level there, and so may write nothing there
//! that v0.5.1 reads otherwise. No test here can run v0.5.1. So the stores
//! under `fixtures` are the bytes the two releases left in turn, and beside
//! each stands the tree this release made of the registry in its next step.
//! v0.5.1 read every fact of that tree as it reads its own.
//!
//! A step that makes another tree than that writes something v0.5.1 was never
//! shown. Run it on that before the trees here are changed: the program is on
//! `wip/tools-2401`, in `tools/registry-two-releases`.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use std::io;
use std::path::Path;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_common::Blake3Hash;
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::MethodExt as _;
use dialog_effects::branch::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{open_peer_as, test_owned};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    Branch, ConnectedReplica, Repository, RepositoryExt as _, RepositoryMemoryExt as _,
    SiteAddress, branch_of, contact,
};
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_varsig::Principal;
use ruzstd::decoding::StreamingDecoder;
use serde::Deserialize;

/// The stores, with each file once.
#[derive(Deserialize)]
struct Turns {
    /// The bytes of a file, by the name the steps have for them.
    files: BTreeMap<String, String>,
    steps: Vec<Step>,
}

/// A step this release takes, after the ones before it.
#[derive(Deserialize)]
struct Step {
    step: String,
    /// The files of the replica before it.
    before: BTreeMap<String, String>,
    /// The tree of the registry after it.
    after: String,
}

/// The device that wrote the stores.
struct Device {
    env: Peer<NativeSpace, Session>,
    space: Repository,
    origin: ConnectedReplica,
}

impl Device {
    /// Open the replica `step` found, beside a home of its own.
    async fn at(root: &Path, step: &Step, files: &BTreeMap<String, String>) -> Result<Self> {
        for (path, name) in &step.before {
            let held = &files[name];
            let bytes = (0..held.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
                .collect::<Result<Vec<u8>, _>>()?;
            let path = root.join("replica").join(path);
            std::fs::create_dir_all(path.parent().context("a file is in a directory")?)?;
            std::fs::write(path, bytes)?;
        }
        let signer = Ed25519Signer::import(&[7; 32]).await?;
        let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
        let base = Directory::At(root.to_string_lossy().into_owned());
        let storage = test_owned(Storage::<NativeSpace>::new()).await;
        let peer = open_peer_as(storage, Location::new(base, "home"), key().await?).await?;
        let session = peer.session(b"zz").space(peer.state());
        let env = session.allow(Subject::any()).await?;
        let access = owned.access().claim(&owned).delegate(peer.did());
        let chain = access.perform(&env).await?;
        peer.access().save(chain).perform(&env).await?;

        let vault = Location::at(root.join("vault").to_string_lossy().to_string());
        let host = Principal::did(&Ed25519Signer::import(&[9; 32]).await?);
        let origin = contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault)));
        origin.name("origin").perform(&env).await?;
        let space = peer.space("replica").open().perform(&env).await?;
        let there = contact("origin").connect().repository(signer.did());
        let origin = there.open().perform(&env).await?;
        Ok(Self { env, space, origin })
    }

    async fn branch(&self, name: &str) -> Result<Branch> {
        Ok(self.space.branch(name).open().perform(&self.env).await?)
    }

    /// Have `name` follow the branch `upstream` of this replica.
    async fn follow(&self, name: &str, upstream: &str) -> Result<()> {
        let upstream = self.branch(upstream).await?;
        let branch = self.branch(name).await?;
        branch.set_upstream(&upstream).perform(&self.env).await?;
        Ok(())
    }

    async fn take(&self, step: &str) -> Result<()> {
        let subject = Subject::from(self.space.did());
        let create = |name: &str| subject.clone().writer().branches().branch(name).create();
        match step {
            "create" => {
                let head = self.branch("main").await?.revision().context("a head")?;
                for name in ["a", "b"] {
                    create(name)
                        .revision(head.clone())
                        .perform(&self.env)
                        .await?;
                }
            }
            "again" => {
                create("a").perform(&self.env).await?;
            }
            "up" => {
                self.follow("a", "main").await?;
                let there = self.origin.branch("main").open().perform(&self.env).await?;
                let branch = self.branch("b").await?;
                branch.set_upstream(there).perform(&self.env).await?;
            }
            "up2" => {
                self.follow("a", "b").await?;
                self.follow("b", "main").await?;
            }
            "switch-a" | "switch-b" => {
                let name = step.trim_start_matches("switch-");
                let branch = branch_of(&self.space.did(), &key().await?.did(), name);
                let branches = subject.writer().branches();
                branches.switch(branch).perform(&self.env).await?;
            }
            "delete" => {
                let head = self.branch("a").await?.revision();
                let branch = subject.voider().branches().branch("a");
                branch.delete(head).perform(&self.env).await?;
            }
            other => anyhow::bail!("no step {other}"),
        }
        Ok(())
    }
}

/// The key of the device's home.
async fn key() -> Result<SignerCredential> {
    Ok(Ed25519Signer::import(&[21; 32]).await?.into())
}

/// What this release writes into the registry, on what v0.5.1 left there, is
/// what v0.5.1 was shown, and at the level v0.5.1 reads.
#[dialog_common::test]
async fn it_writes_the_registry_the_release_before_was_shown() -> Result<()> {
    let packed = include_bytes!("fixtures/registry-in-turn.json.zst");
    let mut unpacked = Vec::new();
    io::copy(&mut StreamingDecoder::new(&packed[..])?, &mut unpacked)?;
    let turns: Turns = serde_json::from_slice(&unpacked)?;
    let mut wrong = Vec::new();
    for (at, step) in turns.steps.iter().enumerate() {
        let root = tempfile::tempdir()?;
        let device = Device::at(root.path(), step, &turns.files).await?;
        device.take(&step.step).await?;
        let subject = Subject::from(device.space.did());
        let registry = subject.registry().open().perform(&device.env).await?;
        let head = registry.revision().context("a head of the registry")?;
        assert_eq!(head.format.level()?, 0, "step {at}, {}", step.step);
        let tree = Blake3Hash::from(*head.tree.hash()).to_string();
        if tree != step.after {
            wrong.push(format!("step {at}, {}: {tree}", step.step));
        }
    }
    assert_eq!(turns.steps.len(), 11);
    assert!(wrong.is_empty(), "v0.5.1 was not shown {wrong:#?}");
    Ok(())
}
