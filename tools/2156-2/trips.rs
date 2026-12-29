//! The round trips of a device that joins a space which release 0.5.0 wrote
//! (or, with `NEW=1`, one this checkout writes itself): its pull, its first
//! commit, its migration, and the commit and push after it. One source for
//! three checkouts: v0.5.0, integration without #2156, and #2156.
//!
//!     SPACES=/made/by/the/player/1,/…/20 cargo test -p dialog-remote-fs \
//!         --test trips -- --nocapture
//!
//! A trip is a round of the transport's lockstep: requests issued together
//! are one, `longest_chain` counts those issued one after another.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::path::{Path, PathBuf};

use anyhow::Result;
use dialog_capability::Subject;
use dialog_corpus::{Changes, Pick, Update as _, Value};
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::storage::{Directory, Location};
use dialog_peer::Peer;
use dialog_peer::helpers::{onboard, test_grant, test_state, test_system};
use dialog_remote_fs::{FsAddress, simulation, simulation::longest_chain};
use dialog_repository::{Download, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::Principal;

macro_rules! counted {
    ($said:ident, $name:literal, $work:expr) => {{
        simulation::reset_tally();
        let done = $work;
        let gets = simulation::tally().total().0;
        let end = match &done { Ok(_) => String::new(), Err(error) => format!(" ERROR {}", format!("{error:?}").chars().take(60).collect::<String>()) };
        $said.push(format!("{} {} trips/{gets} requests{end}", $name, longest_chain()));
        done.ok()
    }};
}

fn note(is: &str) -> Changes {
    let mut batch = Changes::new();
    batch.associate("plain/note".parse().unwrap(), "id:mine".parse().unwrap(), Value::String(is.into()), Pick::Last);
    batch
}

async fn joins(out: &Path, first: &str) -> Result<Vec<String>> {
    let home = tempfile::tempdir()?;
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let base = Directory::At(home.path().to_string_lossy().into_owned());
    let storage = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
    let credential = dialog_peer::OpenCredential::open("peer".to_string())
        .at(base.clone())
        .perform(&CredentialStore::<NativeSpace>::default())
        .await?;
    let peer = Peer::new(credential.clone())
        .at(Location::new(base.clone(), "peer"))
        .with(storage)
        .space(test_state(&credential.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    onboard(&peer).await?;
    let session = peer.session(b"test").space(peer.state()).allow(Subject::any()).await?;
    let chain = owned.access().claim(&owned).delegate(peer.did()).perform(&session).await?;
    peer.access().save(chain).perform(&session).await?;
    let host = Principal::did(&Ed25519Signer::import(&[9u8; 32]).await?);
    let vault = Location::at(out.join("vault").to_string_lossy().to_string());
    contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault))).name("origin").perform(&session).await?;
    let mine = peer.space("replica").open().perform(&session).await?;
    let branch = mine.branch("main").open().perform(&session).await?;
    let origin = contact("origin").connect().repository(Principal::did(&signer)).open().perform(&session).await?;
    let upstream = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(upstream).perform(&session).await?;
    let mut said = Vec::new();
    counted!(said, "pull", branch.pull(Download::MinimalRanges).perform(&session).await);
    branch.refresh(&session).await?;
    if first == "migrate" {
        counted!(said, "migrate", branch.MIGRATE().perform(&session).await);
        branch.refresh(&session).await?;
    }
    if first == "read" {
        use futures_util::TryStreamExt as _;
        let of = dialog_corpus::Selector::new().of("id:one".parse()?).the("plain/note".parse()?);
        counted!(said, "read", async { branch.claims().select(of).to_owned().perform(&session).await?.try_collect::<Vec<_>>().await.map_err(anyhow::Error::from) }.await);
    }
    for turn in ["commit", "second commit"] {
        let write = branch.transaction().integrate(note(turn)).commit().publish().perform(&session);
        match turn {
            "commit" => drop(counted!(said, "commit", write.await)),
            _ => drop(counted!(said, "second commit", write.await)),
        }
        branch.refresh(&session).await?;
    }
    if std::env::var("PUSH").is_ok() {
        counted!(said, "push", branch.push().perform(&session).await);
    }
    Ok(said)
}

/// Copies the shared directory, so that a push does not change it.
fn copy(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let into = to.join(entry.file_name());
        if entry.file_type()?.is_dir() { copy(&entry.path(), &into)? } else { std::fs::copy(entry.path(), into)?; }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn trips() -> Result<()> {
    let Ok(spaces) = std::env::var("SPACES") else { return Ok(()) };
    simulation::configure(None);
    simulation::lockstep(true);
    for space in spaces.split(',') {
        let space = PathBuf::from(space);
        for first in ["commit", "read", "migrate"] {
            let shared = tempfile::tempdir()?;
            copy(&space.join("vault"), &shared.path().join("vault"))?;
            println!("TRIPS {} rules, {first} first: {}", space.file_name().unwrap().to_string_lossy(), joins(shared.path(), first).await?.join("; "));
            // `KEEP=<dir>`: what the last run pushed, for another device to join.
            if let Ok(keep) = std::env::var("KEEP") {
                let keep = Path::new(&keep).join(space.file_name().unwrap());
                let _ = std::fs::remove_dir_all(&keep);
                copy(shared.path(), &keep)?;
            }
        }
    }
    Ok(())
}
