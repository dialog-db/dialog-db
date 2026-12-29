//! A space tonk made on dialog 0.5, opened with this release (#2401).
//! DIR is tonk's `~/.local/share/dialog`, SITE the space's directory, STEP as below.
#![cfg(not(target_arch = "wasm32"))]
use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_effects::MethodExt as _;
use dialog_effects::branch::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{open_peer_as, test_owned};
use dialog_peer::OpenCredential;
use dialog_repository::RepositoryExt as _;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::Principal as _;

#[tokio::test(flavor = "multi_thread")]
async fn step() -> Result<()> {
    let Ok(steps) = std::env::var("STEP") else { return Ok(()) };
    let dir = Directory::At(std::env::var("DIR")?);
    let key = OpenCredential::load("tonk").at(dir.clone()).perform(&CredentialStore::<NativeSpace>::new()).await?;
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer_as(storage, Location::new(dir, key.did().to_string()), key.clone()).await?;
    let env = peer.session(b"zz").space(peer.state()).base(Directory::At(std::env::var("SITE")?)).allow(peer.access().claim(Subject::any())).await?;
    let space = env.space("main").load().perform(&env).await?;
    let subject = Subject::from(space.did());
    for step in steps.split(',') {
        let done: Result<()> = async {
            match step.split_once('=').unwrap_or((step, "")) {
                ("make", name) => {
                    let main = space.branch("main").open().perform(&env).await?;
                    let head = main.revision().context("a head")?;
                    println!("main at level {:?}", head.format.level());
                    subject.clone().writer().branches().branch(name).create().revision(head).perform(&env).await?;
                }
                ("write", name) => {
                    let branch = space.branch(name).open().perform(&env).await?;
                    let mut batch = Changes::new();
                    batch.associate("zz.user/name".parse()?, "zz:a".parse::<Entity>()?, Value::String("6".into()), Cardinality::One);
                    let head = branch.transaction().integrate(batch).commit().publish().perform(&env).await?;
                    println!("{name} at level {:?}", head.format.level());
                }
                ("switch", name) => {
                    let entity = dialog_repository::branch_of(&space.did(), &key.did(), name);
                    subject.clone().writer().branches().switch(entity).perform(&env).await?;
                }
                ("up", name) => {
                    let main = space.branch("main").open().perform(&env).await?;
                    space.branch(name).open().perform(&env).await?.set_upstream(&main).perform(&env).await?;
                }
                ("delete", name) => {
                    let head = space.branch(name).open().perform(&env).await?.revision();
                    subject.clone().voider().branches().branch(name).delete(head).perform(&env).await?;
                }
                ("list", _) => {
                    for record in subject.clone().reader().branches().list().perform(&env).await? {
                        println!("listed {}", record.name);
                    }
                }
                other => anyhow::bail!("no step {other:?}"),
            }
            Ok(())
        }.await;
        println!("{step}: {done:?}");
    }
    Ok(())
}
