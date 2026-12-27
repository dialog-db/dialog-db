//! measuring only
use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::{Value as Json, json};

use crate::helpers::{Counting, connect};
use crate::{Download, RepositoryExt as _, SiteAddress};

fn name_at(the: &str) -> Json {
    json!({ "with": { "name": { "the": the, "as": "text:" } } })
}
fn when(at: usize) -> Json {
    json!([{ "assert": name_at(&format!("source-{at}/name")),
        "where": { "this": { "?": { "name": "this" } }, "name": { "?": { "name": "name" } } } }])
}
fn deduces(at: usize) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(
        json!({ "deduce": name_at(&format!("unrelated-{at}/name")), "when": when(at) }),
    )?)
}
fn induces(at: usize) -> Result<InductiveRule> {
    Ok(serde_json::from_value(
        json!({ "assert!": name_at(&format!("unrelated-{at}/name")), "when": when(at) }),
    )?)
}

async fn run(size: usize, brings: &str, merges: bool) -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let seed = Seed::new(1313);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-merge"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("cold-merge"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let mut held = upstream.transaction();
    for at in 0..size {
        held = match at % 2 {
            0 => held.assert(deduces(at)?),
            _ => held.assert(induces(at)?),
        };
    }
    held.commit().publish().perform(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;
    peer.access()
        .save(
            repository
                .access()
                .claim(&repository)
                .delegate(peer.did())
                .perform(&operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(unique_name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Counting::new(session).in_rounds();
    branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?
        .context("the replica adopts the head")?;
    let note = |n: usize| {
        dialog_query::the!("plain/note")
            .of(format!("id:note-{n}")
                .parse::<dialog_corpus::Entity>()
                .unwrap())
            .is(format!("{n}"))
    };
    branch
        .transaction()
        .assert(note(0))
        .commit()
        .publish()
        .perform(&env)
        .await?;
    for turn in 1..=2usize {
        if merges {
            branch
                .transaction()
                .assert(note(100 + turn))
                .commit()
                .publish()
                .perform(&env)
                .await?;
        }
        let held = upstream.transaction();
        let held = match brings {
            "deduces" => held.assert(deduces(size + turn)?),
            "induces" => held.assert(induces(size + turn)?),
            _ => held.assert(note(200 + turn)),
        };
        held.commit().publish().perform(&operator).await?;
        upstream.push().perform(&operator).await?.context("push")?;
        env.reset();
        branch
            .pull(Download::MinimalRanges)
            .perform(&env)
            .await?
            .context("pull")?;
        let (p, pb) = (env.round_trips(), env.fetched_blocks());
        env.reset();
        branch
            .transaction()
            .assert(note(turn))
            .commit()
            .publish()
            .perform(&env)
            .await?;
        println!(
            "ZR {size} {brings} merges={merges} turn={turn} pull {p} trips {pb:?} commit {} trips {:?}",
            env.round_trips(),
            env.fetched_blocks()
        );
        if merges {
            upstream
                .pull(Download::MinimalRanges)
                .perform(&operator)
                .await?;
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_rule_trips() -> Result<()> {
    for size in [100, 1000] {
        for brings in ["fact", "deduces", "induces"] {
            for merges in [false, true] {
                run(size, brings, merges).await?;
            }
        }
    }
    Ok(())
}
