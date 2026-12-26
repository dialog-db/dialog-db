//! What an effect that waited for a layer costs the commit that fires it: no
//! round trip for where the commit writes, which is read beside the firing (dialog-db/dialog-db#1598).
//!
//! Native only, as the whole harness is. One test, since the count is of the
//! process.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::fs::{read_dir, rename};
use std::path::PathBuf;

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, FetchBudget, Speculation, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::Seed;
use dialog_peer::{Peer, Session};
use dialog_query::InductiveRule;
use dialog_query::rule::canonical::Label;
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, CommitError, ConnectedReplica, Download, LayerDeclaration, LayerType,
    RepositoryExt as _, SiteAddress, TreeReference, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};

/// The documents upstream holds, each with a body in the primary and a note in
/// the layer.
const DOCUMENTS: usize = 1_500;

const LAYER: &str = "memory:notes";

type Operator = Peer<VolatileSpace, Session>;

/// The replica of `subject` served at `address`, as `operator` reaches it
/// through a contact, the peer `vault`.
async fn connect(
    address: SiteAddress,
    vault: &Did,
    subject: Did,
    operator: &Operator,
) -> Result<ConnectedReplica> {
    contact(vault)
        .add_address(address)
        .name("origin")
        .perform(operator)
        .await?;
    Ok(contact("origin")
        .connect()
        .repository(subject)
        .open()
        .perform(operator)
        .await?)
}

async fn write(branch: &Branch, operator: &Operator, changes: Changes) -> Result<(), CommitError> {
    let stack = branch.stack().perform(operator).await?;
    stack
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(())
}

async fn sync(branch: &Branch, operator: &Operator) -> Result<()> {
    branch
        .stack()
        .perform(operator)
        .await?
        .sync(Download::MinimalRanges)
        .perform(operator)
        .await?;
    Ok(())
}

/// `is` under `the` of `of`, in `layer` or the primary.
fn text(layer: Option<&str>, the: &str, of: &str, is: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    let (the, of) = (the.parse()?, of.parse()?);
    let is = Value::String(is.into());
    match layer {
        Some(layer) => changes.associate_in(layer.parse()?, the, of, is, Cardinality::Many),
        None => changes.associate(the, of, is, Cardinality::Many),
    }
    Ok(changes)
}

/// The body of a document, copied to `log/seen` when `cmd/done` is written of
/// it. It names no layer, so it reads all of them.
fn effect() -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let read = |field: &str, the: &str, is: &str| {
        serde_json::json!({
            "assert": { "with": { field: { "the": the, "as": "text:" } } },
            "where": { "this": var("this"), field: var(is) }
        })
    };
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } },
        "when": [read("done", "cmd/done", "done"), read("body", "doc/body", "seen")]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?)
}

/// Where `site` holds the block of `tree`.
fn stored(site: PathBuf, tree: &TreeReference) -> Result<Vec<PathBuf>> {
    let hex: String = tree
        .hash()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let base58 = tree.to_string();
    let base58 = base58.trim_start_matches('#');
    let mut found = Vec::new();
    let mut within = vec![site];
    while let Some(directory) = within.pop() {
        for entry in read_dir(directory)? {
            let path = entry?.path();
            let name = path.to_string_lossy();
            if path.is_dir() {
                within.push(path);
            } else if name.contains(&hex) || name.contains(base58) {
                found.push(path);
            }
        }
    }
    Ok(found)
}

/// The round trips of the first commit once the layer is back, on a replica
/// that held none of the database when it saved without it, and whether the
/// save left an effect waiting.
async fn cost(wakes: bool, ahead: bool) -> Result<(u64, usize)> {
    let seed = Seed::new(1_348);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("layers"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let site = tempfile::tempdir()?;
    let at = site.path().to_string_lossy().into_owned();
    let location = Location::new(Directory::At(at), "site");
    let files = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&files)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    let remote = connect(address.clone(), &vault, repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    upstream
        .transaction()
        .assert(LayerDeclaration::new(LAYER.parse()?, LayerType::Branch))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let mut documents = Changes::new();
    for at in 0..DOCUMENTS {
        let (of, is) = (format!("doc:{at}"), format!("{at:0>200}"));
        documents.merge(text(None, "doc/body", &of, &is)?);
        documents.merge(text(Some(LAYER), "doc/note", &of, &is)?);
    }
    write(&upstream, &operator, documents).await?;
    let stack = upstream.stack().perform(&operator).await?;
    stack.assert(effect()?).perform(&operator).await?;
    sync(&upstream, &operator).await?;
    let stack = upstream.stack().perform(&operator).await?;
    let layer = stack.layer(&LAYER.parse()?).context("the layer")?;
    let layer = layer.durable().context("a durable one")?;
    let tree = layer.revision().context("it stands")?.tree.clone();
    let blocks = stored(site.path().to_path_buf(), &tree)?;
    assert!(!blocks.is_empty(), "the site holds the layer's root");
    for block in &blocks {
        rename(block, block.with_extension("away"))?;
    }

    let joiner = Seed::new(9_419);
    let (session, peer) = joiner.session_with_peer().await;
    if !ahead {
        Provider::<Speculation>::execute(&session, ())
            .await
            .set_budget(FetchBudget::ZERO);
    }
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
        .space(joiner.name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = connect(address, &vault, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("adopts")?;

    let the = if wakes { "cmd/done" } else { "other/note" };
    for of in ["doc:1", "doc:900"] {
        branch.refresh(&session).await?;
        write(&branch, &session, text(None, the, of, "a")?).await?;
    }
    branch.refresh(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    let waiting = stack.waiting().perform(&session).await?;
    let waiting = waiting.iter().filter(|waiting| waiting.effect.is_some());
    let waiting = waiting.count();
    for block in &blocks {
        rename(block.with_extension("away"), block)?;
    }

    simulation::lockstep(true);
    let at = simulation::longest_chain();
    write(&branch, &session, text(None, "other/note", "doc:7", "a")?).await?;
    let trips = simulation::longest_chain() - at;
    simulation::lockstep(false);
    branch.refresh(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    assert_eq!(stack.waiting().perform(&session).await?, [], "it fired");
    Ok((trips, waiting))
}

#[tokio::test(start_paused = true)]
async fn it_fires_an_effect_that_waited_beside_the_commits_own_reads() -> Result<()> {
    for ahead in [true, false] {
        // Opening the layer takes two, and the write one. The firing reads
        // the rules and then its rows, and the write is read beside them: one
        // after the other, they took five.
        for (wakes, waits, most) in [(false, 0, 3), (true, 1, 4)] {
            let (trips, waiting) = cost(wakes, ahead).await?;
            let case = format!("woken {wakes}, read-ahead {ahead}");
            assert_eq!(waiting, waits, "{case}");
            assert!(trips <= most, "{case}: {trips} round trips, at most {most}");
        }
    }
    Ok(())
}
