//! One replica of the space in `CROSS_DIR`, playing the steps in
//! `CROSS_STEPS` in order. Two releases run it at once and wait for one
//! another through marker files.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use dialog_corpus::{Fact, Instruction, Selector, Value};
use dialog_credentials::{Credential, Ed25519Signer, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::Location;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_remote_fs::FsAddress;
use dialog_repository::{Download, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource;
use dialog_varsig::Principal;
use futures_util::StreamExt;

macro_rules! names {
    ($branch:expr, $operator:expr) => {{
        let mut names: Vec<String> = $branch
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform($operator)
            .await?
            .map(|fact| fact.map(|fact| format!("{:?}", fact.is)))
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<_, _>>()?;
        names.sort();
        names
    }};
}

#[tokio::test(flavor = "multi_thread")]
async fn cross() -> Result<()> {
    let dir = PathBuf::from(std::env::var("CROSS_DIR")?);
    let me = std::env::var("CROSS_NAME")?;
    let (operator, profile) = test_session_with_peer().await;
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer).into();
    let chain = owned
        .access()
        .claim(&owned)
        .delegate(profile.did())
        .perform(&operator)
        .await?;
    profile.access().save(chain).perform(&operator).await?;

    let vault = Location::at(dir.join("vault").to_string_lossy().to_string());
    if !dir.join("vault").exists() {
        owned
            .did()
            .credential()
            .key("self")
            .save(Credential::Signer(owned.credential().clone()))
            .perform(&FileSystem::open(&vault).await?)
            .await?;
    }
    let host = Principal::did(&Ed25519Signer::generate().await?);
    contact(&host)
        .add_address(SiteAddress::Fs(FsAddress::new(vault)))
        .name("origin")
        .perform(&operator)
        .await?;
    let origin = contact("origin")
        .connect()
        .repository(owned.did())
        .open()
        .perform(&operator)
        .await?;
    let mine = profile
        .space(unique_name("replica"))
        .open()
        .perform(&operator)
        .await?;
    let branch = mine.branch("main").open().perform(&operator).await?;
    let upstream = origin.branch("main").open().perform(&operator).await?;
    branch.set_upstream(upstream).perform(&operator).await?;

    for step in std::env::var("CROSS_STEPS")?.split(' ') {
        let (step, argument) = step.split_once(':').unwrap_or((step, ""));
        let outcome = match step {
            "write" => {
                let fact = Fact {
                    the: "user/name".parse()?,
                    of: format!("user:{argument}").parse()?,
                    is: Value::String(argument.into()),
                };
                let done = branch
                    .transaction()
                    .integrate(vec![Instruction::Assert(fact, MANY)].into_iter().collect())
                    .commit()
                    .publish()
                    .perform(&operator)
                    .await;
                format!("{:?}", done.map(|_| "ok"))
            }
            "push" => format!(
                "{:?}",
                branch.push().perform(&operator).await.map(|head| head.is_some())
            ),
            "pull" => format!(
                "{:?}",
                branch
                    .pull(Download::MinimalRanges)
                    .perform(&operator)
                    .await
                    .map(|head| head.is_some())
            ),
            "mark" => {
                std::fs::write(dir.join(argument), b"")?;
                continue;
            }
            "wait" => {
                let mut tries = 0;
                while !dir.join(argument).exists() {
                    tries += 1;
                    assert!(tries < 600, "{me} waited for {argument}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                continue;
            }
            other => panic!("no step {other}"),
        };
        let head = branch.revision();
        println!(
            "{me} {step} {argument} -> {outcome}\n      holds {:?}, head {} level {}",
            names!(branch, &operator),
            head.as_ref()
                .map_or("none".into(), |head| head.entity().to_string()[..24].to_string()),
            head.map_or("-".into(), |head| level(&head)),
        );
    }
    Ok(())
}
const MANY: dialog_corpus::Cardinality = dialog_corpus::Cardinality::Many;
fn level(head: &dialog_repository::Revision) -> String { format!("{:?}", head.format.level()) }
