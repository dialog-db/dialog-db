//! A branch deleted and made again under its name (#2402): what is lost?
//! One program for both releases: for v0.5.1 write `Pick::Last` for `Cardinality::One`.
//! `cargo test -p dialog-remote-fs --test zz_again -- --nocapture`. Prints; asserts nothing.
#![cfg(not(target_arch = "wasm32"))]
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
use dialog_repository::{Branch, ConnectedReplica, Download, Repository, RepositoryExt as _, Revision, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_storage::resource::Resource;
use dialog_varsig::Principal;
use futures_util::TryStreamExt as _;
use std::collections::BTreeSet;
use std::path::Path;

type W = Peer<NativeSpace, Session>;

struct Device {
    env: W,
    space: Repository,
    origin: ConnectedReplica,
}

async fn device(out: &Path, name: &str, seed: u8, signer: &Ed25519Signer) -> Result<Device> {
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let base = Directory::At(out.join(name).to_string_lossy().into_owned());
    let key = SignerCredential::from(Ed25519Signer::import(&[seed; 32]).await?);
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer_as(storage, Location::new(base, "home"), key).await?;
    let env = peer.session(b"zz").space(peer.state()).allow(Subject::any()).await?;
    let chain = owned.access().claim(&owned).delegate(peer.did()).perform(&env).await?;
    peer.access().save(chain).perform(&env).await?;
    let vault = Location::at(out.join("vault").to_string_lossy().to_string());
    let host = Principal::did(&Ed25519Signer::import(&[9u8; 32]).await?);
    contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault))).name("origin").perform(&env).await?;
    let space = peer.space("replica").open().perform(&env).await?;
    let origin = contact("origin").connect().repository(Principal::did(signer)).open().perform(&env).await?;
    Ok(Device { env, space, origin })
}

impl Device {
    async fn branch(&self, name: &str) -> Result<Branch> {
        Ok(self.space.branch(name).open().perform(&self.env).await?)
    }
    async fn track(&self, branch: &Branch) -> Result<()> {
        let there = self.origin.branch(branch.name()).open().perform(&self.env).await?;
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
        subject.voider().branches().branch(name).delete(head).perform(&self.env).await?;
        Ok(())
    }
    async fn write(&self, branch: &Branch, of: &str) -> Result<()> {
        let mut batch = Changes::new();
        batch.associate("zz.user/name".parse()?, of.parse::<Entity>()?, Value::String(of.into()), Cardinality::One);
        branch.transaction().integrate(batch).commit().publish().perform(&self.env).await?;
        branch.refresh(&self.env).await?;
        Ok(())
    }
    async fn read(&self, branch: &Branch) -> Result<BTreeSet<String>> {
        branch.refresh(&self.env).await?;
        let found: Vec<_> = branch.claims().select(Selector::new().the("zz.user/name".parse()?)).to_owned().perform(&self.env).await?.try_collect().await?;
        Ok(found.into_iter().map(|claim| claim.of.to_string()).collect())
    }
    async fn pull(&self, branch: &Branch) -> String {
        said(branch.pull(Download::MinimalRanges).perform(&self.env).await.map(|it| it.is_some()))
    }
    async fn push(&self, branch: &Branch) -> String {
        said(branch.push().perform(&self.env).await.map(|it| it.is_some()))
    }
}

fn said<E: std::fmt::Display>(it: std::result::Result<bool, E>) -> String {
    match it {
        Ok(true) => "moved".into(),
        Ok(false) => "nothing".into(),
        Err(error) => format!("ERR {}", error.to_string().chars().take(110).collect::<String>()),
    }
}

fn missing(want: &[String], have: &BTreeSet<String>) -> String {
    let lost: Vec<_> = want.iter().filter(|it| !have.contains(*it)).cloned().collect();
    if lost.is_empty() { "all".into() } else { format!("LOST {lost:?}") }
}

/// `from`: where the second begins: at the head the first began at, at main's
/// head now, or empty. `way`: how the first left: into main, or to the remote.
async fn play(way: &str, from: &str, first: usize, second: usize) -> Result<String> {
    let dir = tempfile::tempdir()?;
    let out = dir.path();
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let vault = Location::at(out.join("vault").to_string_lossy().to_string());
    owned.did().credential().key("self").save(Credential::Signer(owned.credential().clone())).perform(&FileSystem::open(&vault).await?).await?;
    let one = device(out, "one", 21, &signer).await?;
    let two = device(out, "two", 22, &signer).await?;

    let main = one.create("main", None).await?;
    one.track(&main).await?;
    one.write(&main, "m:0").await?;
    let base = main.revision().context("a head")?;
    let side = one.create("side", Some(base.clone())).await?;
    let mut x = vec!["m:0".to_string()];
    for at in 0..first {
        x.push(format!("x:{at}"));
        one.write(&side, &format!("x:{at}")).await?;
    }
    let mut log = Vec::new();
    let away = two.branch("side").await?;
    match way {
        "merged" => {
            one.write(&main, "m:1").await?;
            x.push("m:1".into());
            log.push(said(main.pull(Download::MinimalRanges).from(&side).perform(&one.env).await.map(|it| it.is_some())));
            main.refresh(&one.env).await?;
        }
        _ => {
            one.track(&side).await?;
            log.push(one.push(&side).await);
            if way == "seen" {
                two.track(&away).await?;
                log.push(two.pull(&away).await);
            }
        }
    }
    one.delete("side").await?;
    let at = match from {
        "base" => Some(base),
        "main" => main.revision(),
        _ => None,
    };
    let side = one.create("side", at).await?;
    let mut y = Vec::new();
    for at in 0..second {
        y.push(format!("y:{at}"));
        one.write(&side, &format!("y:{at}")).await?;
    }
    let all: Vec<_> = x.iter().chain(&y).cloned().collect();
    if way == "merged" {
        log.push(said(main.pull(Download::MinimalRanges).from(&side).perform(&one.env).await.map(|it| it.is_some())));
        let have = one.read(&main).await?;
        return Ok(format!("{log:?} main {}", missing(&all, &have)));
    }
    one.track(&side).await?;
    // As a program syncs: push; where that is refused, pull and push again.
    log.push(format!("push {}", one.push(&side).await));
    log.push(format!("pull {}", one.pull(&side).await));
    log.push(format!("push {}", one.push(&side).await));
    let here = one.read(&side).await?;
    if way != "seen" {
        two.track(&away).await?;
    }
    log.push(format!("other pulls {}", two.pull(&away).await));
    let there = two.read(&away).await?;
    two.write(&away, "z:0").await?;
    log.push(format!("other push {}", two.push(&away).await));
    Ok(format!("{log:?} here {} other {}", missing(&all, &here), missing(&all, &there)))
}

#[tokio::test(flavor = "multi_thread")]
async fn again() -> Result<()> {
    for way in ["merged", "pushed", "seen"] {
        for from in ["base", "main", "empty"] {
            for (first, second) in [(1, 1), (1, 2), (2, 1), (2, 2), (3, 1)] {
                let got = match play(way, from, first, second).await {
                    Ok(got) => got,
                    Err(error) => format!("FAILED {error:#}"),
                };
                println!("EACH {way} from {from} {first}/{second}: {got}");
            }
        }
    }
    Ok(())
}
