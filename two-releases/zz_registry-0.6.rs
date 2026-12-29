//! The branch registry of one store, written by two releases in turn (#2401).
//! STEP is `name` or `name,name`; OUT is where the store lies.
//! One program for both releases. Prints; asserts nothing.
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
use dialog_repository::{
    Branch, ConnectedReplica, Download, Repository, RepositoryExt as _, RepositoryMemoryExt as _,
    SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_storage::resource::Resource;
use dialog_varsig::Principal;
use futures_util::TryStreamExt as _;
use std::path::{Path, PathBuf};

type W = Peer<NativeSpace, Session>;

struct Device {
    env: W,
    space: Repository,
    origin: ConnectedReplica,
}

async fn device(
    out: &Path,
    name: &str,
    seed: u8,
    signer: &Ed25519Signer,
    first: bool,
) -> Result<Device> {
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let base = Directory::At(out.join(name).to_string_lossy().into_owned());
    let key = SignerCredential::from(Ed25519Signer::import(&[seed; 32]).await?);
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer_as(storage, Location::new(base, "home"), key).await?;
    let env = peer
        .session(b"zz")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    if first {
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
    }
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
    fn subject(&self) -> Subject {
        Subject::from(self.space.did())
    }
    async fn write(&self, branch: &Branch, of: &str) -> Result<()> {
        let mut batch = Changes::new();
        batch.associate(
            "zz.user/name".parse()?,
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
    /// Every fact of the registry, and what each release makes of it.
    async fn dump(&self) -> Result<Vec<String>> {
        let registry = self.subject().registry().open().perform(&self.env).await?;
        let mut all = Vec::new();
        for the in [
            "dialog.branch/name",
            "dialog.branch/replica",
            "dialog.branch/pull",
            "dialog.branch/push",
            "dialog.replica/active-branch",
            "dialog.replica/peer",
            "dialog.replica/subject",
        ] {
            let found: Vec<_> = registry
                .claims()
                .select(Selector::new().the(the.parse()?))
                .to_owned()
                .perform(&self.env)
                .await?
                .try_collect()
                .await?;
            for claim in found {
                all.push(format!("{} {the} {:?}", claim.of, claim.is));
            }
        }
        all.sort();
        for record in self
            .subject()
            .reader()
            .branches()
            .list()
            .perform(&self.env)
            .await?
        {
            let state = match self.branch(&record.name).await {
                Ok(branch) if branch.revision().is_some() => "opens".to_string(),
                Ok(_) => "empty".to_string(),
                Err(error) => format!("refused: {error:#}").chars().take(90).collect(),
            };
            all.push(format!("listed {}: {state}", record.name));
        }
        Ok(all)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn step() -> Result<()> {
    let Ok(steps) = std::env::var("STEP") else {
        return Ok(());
    };
    let out = PathBuf::from(std::env::var("OUT")?);
    for step in steps.split(',') {
        if let Err(error) = one(&out, step).await {
            println!("{step}: ERROR {error:#}");
        }
    }
    Ok(())
}

/// What still works, each on its own; the contact last.
async fn look(out: &Path) -> Result<()> {
    let base = Directory::At(out.join("one").to_string_lossy().into_owned());
    let key = SignerCredential::from(Ed25519Signer::import(&[21u8; 32]).await?);
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer_as(storage, Location::new(base, "home"), key).await?;
    let env = peer.session(b"zz").space(peer.state()).allow(Subject::any()).await?;
    let said = |what: &str, result: Result<String>| match result {
        Ok(it) => println!("LOOK {what}: {it}"),
        Err(error) => println!("LOOK {what}: ERROR {error:#}"),
    };
    let space = peer.space("replica").open().perform(&env).await?;
    let subject = Subject::from(space.did());
    let listed = async { Ok(subject.clone().reader().branches().list().perform(&env).await?.len().to_string()) };
    said("branches listed", listed.await);
    let active = async {
        let registry = subject.clone().registry().open().perform(&env).await?;
        let found: Vec<_> = registry.claims().select(Selector::new().the("dialog.replica/active-branch".parse()?)).to_owned().perform(&env).await?.try_collect().await?;
        Ok(format!("{:?}", found.iter().map(|it| it.is.clone()).collect::<Vec<_>>()))
    };
    said("active branch", active.await);
    for name in ["main", "a"] {
        said(name, async { Ok(format!("{}", space.branch(name).open().perform(&env).await?.revision().is_some())) }.await);
    }
    said("a new branch", async { subject.clone().writer().branches().branch("fresh").create().perform(&env).await?; Ok("made".into()) }.await);
    said("a upstream", async { let a = space.branch("a").open().perform(&env).await?; let main = space.branch("main").open().perform(&env).await?; a.set_upstream(&main).perform(&env).await?; Ok("set".into()) }.await);
    said("the contact", async { contact("origin").connect().repository(Principal::did(&Ed25519Signer::import(&[7u8; 32]).await?)).open().perform(&env).await?; Ok("connects".into()) }.await);
    Ok(())
}

/// What an application does of its peer, beside its branches.
async fn peers(out: &Path, step: &str) -> Result<()> {
    let base = Directory::At(out.join("one").to_string_lossy().into_owned());
    let key = SignerCredential::from(Ed25519Signer::import(&[21u8; 32]).await?);
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer_as(storage, Location::new(base, "home"), key).await?;
    let env = peer.session(b"zz").space(peer.state()).allow(Subject::any()).await?;
    match step {
        "peer-open" => {}
        "peer-space" => {
            peer.space("second").open().perform(&env).await?;
        }
        "peer-again" => {
            peer.space("replica").open().perform(&env).await?;
        }
        "peer-save" => {
            let owned: Repository<SignerCredential> = SignerCredential::from(Ed25519Signer::import(&[5u8; 32]).await?).into();
            let chain = owned.access().claim(&owned).delegate(peer.did()).perform(&env).await?;
            peer.access().save(chain).perform(&env).await?;
        }
        "peer-connect" => {
            contact("origin").connect().repository(Principal::did(&Ed25519Signer::import(&[7u8; 32]).await?)).open().perform(&env).await?;
        }
        other => anyhow::bail!("no step {other}"),
    }
    println!("{step}: done");
    Ok(())
}

async fn one(out: &Path, step: &str) -> Result<()> {
    if step.starts_with("peer-") {
        return peers(out, step).await;
    }
    if step == "look" {
        return look(out).await;
    }
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let first = step.starts_with("make");
    if first {
        let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
        let vault = Location::at(out.join("vault").to_string_lossy().to_string());
        owned
            .did()
            .credential()
            .key("self")
            .save(Credential::Signer(owned.credential().clone()))
            .perform(&FileSystem::open(&vault).await?)
            .await?;
    }
    let on = device(out, "one", 21, &signer, first).await?;
    let subject = on.subject();
    let make = |name: &str| subject.clone().writer().branches().branch(name).create();
    match step {
        // `main` is only opened and written, as a program does that creates none.
        "make-bare" | "make" | "make-tracking" => {
            if step == "make" {
                make("main").perform(&on.env).await?;
            }
            let main = on.branch("main").await?;
            on.write(&main, "m:0").await?;
            if step == "make-tracking" {
                let there = on.origin.branch("main").open().perform(&on.env).await?;
                main.set_upstream(there).perform(&on.env).await?;
            }
        }
        "create" => {
            let head = on.branch("main").await?.revision().context("a head")?;
            make("a").revision(head.clone()).perform(&on.env).await?;
            make("b").revision(head).perform(&on.env).await?;
        }
        "up" => {
            on.branch("a")
                .await?
                .set_upstream(&on.branch("main").await?)
                .perform(&on.env)
                .await?;
            let there = on.origin.branch("main").open().perform(&on.env).await?;
            on.branch("b")
                .await?
                .set_upstream(there)
                .perform(&on.env)
                .await?;
        }
        "up2" => {
            on.branch("a")
                .await?
                .set_upstream(&on.branch("b").await?)
                .perform(&on.env)
                .await?;
            on.branch("b")
                .await?
                .set_upstream(&on.branch("main").await?)
                .perform(&on.env)
                .await?;
        }
        "switch-a" | "switch-b" | "switch-main" => {
            let name = step.trim_start_matches("switch-");
            let entity = dialog_repository::branch_of(
                &on.space.did(),
                &Principal::did(&SignerCredential::from(
                    Ed25519Signer::import(&[21; 32]).await?,
                )),
                name,
            );
            subject
                .clone()
                .writer()
                .branches()
                .switch(entity)
                .perform(&on.env)
                .await?;
        }
        "delete" => {
            let a = on.branch("a").await?.revision();
            subject
                .clone()
                .voider()
                .branches()
                .branch("a")
                .delete(a)
                .perform(&on.env)
                .await?;
        }
        "again" => {
            make("a").perform(&on.env).await?;
        }
        "write" => {
            for name in ["a", "b"] {
                let branch = on.branch(name).await?;
                on.write(
                    &branch,
                    &format!(
                        "{name}:{}",
                        branch.revision().map_or(0, |head| head.edition.value())
                    ),
                )
                .await?;
            }
        }
        // What a 0.5.1 goes on doing with `main`.
        "use" => {
            let main = on.branch("main").await?;
            on.write(
                &main,
                &format!(
                    "m:{}",
                    main.revision().map_or(0, |head| head.edition.value())
                ),
            )
            .await?;
            main.pull(Download::MinimalRanges).perform(&on.env).await?;
        }
        "dump" => {
            for line in on.dump().await? {
                println!("DUMP {line}");
            }
        }
        other if other.starts_with("remote-") => {
            let name = &names()[other[7..].parse::<usize>()?];
            let there = on.origin.branch(name.as_str()).open().perform(&on.env).await?;
            on.branch("a").await?.set_upstream(there).perform(&on.env).await?;
        }
        "web" => {
            let host: dialog_varsig::Did = "did:web:example.com".parse()?;
            let vault = Location::at(out.join("web").to_string_lossy().to_string());
            contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault))).name("web").perform(&on.env).await?;
            let there = contact("web").connect().repository(Principal::did(&signer)).open().perform(&on.env).await?;
            let there = there.branch("main").open().perform(&on.env).await?;
            on.branch("a").await?.set_upstream(there).perform(&on.env).await?;
        }
        other if other.starts_with("name-") => {
            let name = &names()[other[5..].parse::<usize>()?];
            make(name).perform(&on.env).await?;
        }
        other if other.starts_with("follow-") => {
            let name = &names()[other[7..].parse::<usize>()?];
            on.branch("main").await?.set_upstream(&on.branch(name).await?).perform(&on.env).await?;
        }
        other if other.starts_with("point-") => {
            let text = &entities()[other[6..].parse::<usize>()?];
            let entity: Entity = text.parse().map_err(|error| anyhow::anyhow!("{text:?}: {error}"))?;
            subject.clone().writer().branches().switch(entity).perform(&on.env).await?;
        }
        "contact" => {
            let host = Principal::did(&Ed25519Signer::import(&[8u8; 32]).await?);
            let vault = Location::at(out.join("other").to_string_lossy().to_string());
            contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault))).name("second").perform(&on.env).await?;
        }
        "meta-user" => {
            let meta = on.branch("meta").await?;
            on.write(&meta, "meta:user").await?;
        }
        "meta-pull" => {
            let meta = on.branch("meta").await?;
            let main = on.branch("main").await?;
            let pulled = meta.pull(Download::MinimalRanges).from(&main).perform(&on.env).await?;
            println!("pulled {}", pulled.is_some());
        }
        "push" => {
            let main = on.branch("main").await?;
            println!("pushed {}", main.push().perform(&on.env).await?.is_some());
        }
        "migrate" => {
            let registry = on.subject().registry().open().perform(&on.env).await?;
            println!("migrated {:?}", registry.migrate().perform(&on.env).await.map(|_| ()));
        }
        "head" => {
            let registry = on.subject().registry().open().perform(&on.env).await?;
            let text = format!("{:?}", registry.revision().map(|head| head.format.clone()));
            println!("HEAD {text}");
        }
        other => anyhow::bail!("no step {other}"),
    }
    println!("{step}: done");
    Ok(())
}

fn names() -> Vec<String> {
    let mut all: Vec<String> = ["on/click", "\u{e9}t\u{e9}", "\u{1f600} x", "with space", "a\u{0}b", "line\nbreak", "..", "a/../b", "UPPER", "1", "true", "id:x", "x:", "\"q\""].iter().map(|it| it.to_string()).collect();
    all.push(String::new());
    all.extend([31, 32, 63, 64, 65, 200, 255, 1000, 5000, 100_000].iter().map(|n| "n".repeat(*n)));
    all
}

fn entities() -> Vec<String> {
    let mut all: Vec<String> = ["id:x", "on:", "on/click:", "on-click:", "a.b/c:", "a_b:", "*x*:", "x?:", "A:", "+:", "a'b:", "=:", "main:", "did:web:example.com", "id:\u{e9}", "id:a b", "id:%20", "http://example.com/a?b#c", "x-y.z+1:q", "urn:uuid:1", "id:"].iter().map(|it| it.to_string()).collect();
    all.extend([60, 64, 128, 500, 5000].iter().map(|n| format!("id:{}", "e".repeat(*n))));
    all
}
