//! How many round trips the commit takes that runs the rules an upgrade moved,
//! on a replica that pulled them and holds none of the tree.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_query::InductiveRule;
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use serde_json::json;

use crate::helpers::{Counting, arrive, connect};
use crate::rules::source_attr;
use crate::{Download, RepositoryExt as _, SiteAddress};

fn rule(at: usize) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": format!("out/label{at}"), "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": format!("user/name{at}"), "as": "text:" } } },
            "where": { "this": var("this"), "name": var("label") }
        }]
    }))?)
}

/// The round trips and the blocks of the commit after the pull that brings
/// `rules` moved rules, beside `size` facts.
async fn takes(rules: usize, size: usize, installs: usize, noted: bool) -> Result<(u64, usize)> {
    let (session, peer) = test_session_with_peer().await;
    let seed = Seed::new(1684);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("cold-upgrade"))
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
    let mut held = Changes::new();
    for at in 0..size {
        let is = Value::String(format!("{at:0>400}"));
        held.associate(
            "plain/name".parse()?,
            format!("id:{at}").parse()?,
            is,
            Cardinality::One,
        );
    }
    for at in 0..rules {
        let of: Entity =
            format!("rule:{}", format!("{at:04}").replace('0', "z").repeat(8)).parse()?;
        held.associate(
            source_attr(),
            of,
            Value::Bytes(rule(at)?.encode()),
            Cardinality::One,
        );
    }
    arrive(&upstream, &operator, held).await?;
    upstream.refresh(&operator).await?;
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

    let note = |is: &str| {
        dialog_query::the!("plain/note")
            .of("id:note".parse::<Entity>().expect("an entity"))
            .is(is.to_string())
    };
    if noted {
        branch
            .transaction()
            .assert(note("mine"))
            .commit()
            .publish()
            .perform(&env)
            .await?;
    }
    branch.refresh(&env).await?;
    env.reset();
    branch
        .transaction()
        .assert(rule(installs)?)
        .commit()
        .publish()
        .perform(&env)
        .await?;
    let first = (env.round_trips(), env.fetched().len());
    let mut at = Vec::new();
    for size in 1..3 {
        branch.refresh(&env).await?;
        env.reset();
        branch
            .transaction()
            .assert(rule(3000 + size)?)
            .commit()
            .publish()
            .perform(&env)
            .await?;
        at.push(env.round_trips());
    }
    // A handle that knows nothing, as after a restart.
    let again = replica.branch("main").open().perform(&env).await?;
    env.reset();
    again
        .transaction()
        .assert(rule(4000)?)
        .commit()
        .publish()
        .perform(&env)
        .await?;
    at.push(env.round_trips());
    println!("ZT   later {at:?}");
    Ok(first)
}

#[dialog_common::test]
async fn zz_count_installs() -> Result<()> {
    for (rules, size) in [
        (20, 5000),
        (100, 5000),
        (200, 5000),
        (500, 5000),
        (1000, 5000),
        (500, 20000),
    ] {
        for (what, installs) in [("held", 0), ("new", 2900)] {
            for noted in [true, false] {
                println!(
                    "ZT {rules} rules {size} facts, {what}, noted {noted}: {:?}",
                    takes(rules, size, installs, noted).await?
                );
            }
        }
    }
    Ok(())
}
