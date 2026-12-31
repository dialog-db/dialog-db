//! What an effect that waited for a layer costs the commit that fires it: no
//! round trip for where the commit writes, which is read beside the firing (dialog-db/dialog-db#1598).
//!
//! Native only, as the whole harness is. One test, since the count is of the
//! process.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::fs::{create_dir, read_dir, remove_dir, remove_file, rename, write as write_file};
use std::future::Future;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result};
use dialog_capability::Provider;
use dialog_common::Blake3Hash;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, FetchBudget, Selector, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::Seed;
use dialog_peer::{Peer, Session};
use dialog_query::concept::descriptor::ConceptConclusion;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_query::rule::statement::{RuleFact, index_attrs, on_attr};
use dialog_query::{InductiveRule, Parameters, Term};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Branch, CommitError, ConnectedReplica, Download, LayerDeclaration, LayerType,
    RepositoryExt as _, SiteAddress, TreeReference, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use futures_util::stream::iter;
use futures_util::{StreamExt as _, TryStreamExt as _};
use tempfile::TempDir;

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
        "when": [read("done", "cmd/done", "done"), read("body", "doc/body", "seen")],
        "unless": [{
            "assert": { "with": { "seen": { "the": "log/seen", "as": "text:", "in": "memory:" } } },
            "where": { "this": var("this"), "seen": var("seen") }
        }]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?)
}

/// Every file under `site`.
fn files(site: PathBuf) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    let mut within = vec![site];
    while let Some(directory) = within.pop() {
        for entry in read_dir(directory)? {
            let path = entry?.path();
            match path.is_dir() {
                true => within.push(path),
                false => found.push(path),
            }
        }
    }
    Ok(found)
}

/// Where a file is while it is out of reach: its whole name with `.away` after
/// it, since a blob and its `.outboard` differ in the extension alone.
fn aside(file: &Path) -> PathBuf {
    let mut name = file.as_os_str().to_owned();
    name.push(".away");
    name.into()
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
    let mut found = files(site)?;
    found.retain(|path| {
        let name = path.to_string_lossy();
        name.contains(&hex) || name.contains(base58)
    });
    Ok(found)
}

/// A database shared through files, and a replica that tracks it and holds none
/// of it yet.
struct Shared {
    site: TempDir,
    operator: Operator,
    upstream: Branch,
    session: Operator,
    branch: Branch,
    _entropy: entropy::Seeded,
}

/// Share [`DOCUMENTS`] documents, each as `document` writes it, and the
/// [`effect`]. The replica reads ahead where `ahead` says so.
async fn share(ahead: bool, document: impl Fn(usize) -> Result<Changes>) -> Result<Shared> {
    let seed = Seed::new(1_348);
    let entropy: entropy::Seeded = seed.entropy();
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
        documents.merge(document(at)?);
    }
    write(&upstream, &operator, documents).await?;
    let stack = upstream.stack().perform(&operator).await?;
    stack.assert(effect()?).perform(&operator).await?;
    sync(&upstream, &operator).await?;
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
    Ok(Shared {
        site,
        operator,
        upstream,
        session,
        branch,
        _entropy: entropy,
    })
}

/// The round trips of the first commit once the layer is back, on a replica
/// that held none of the database when it saved without it, and whether the
/// save left an effect waiting.
async fn cost(wakes: bool, ahead: bool) -> Result<(u64, usize)> {
    let document = |at: usize| {
        let (of, is) = (format!("doc:{at}"), format!("{at:0>200}"));
        let mut changes = text(None, "doc/body", &of, &is)?;
        changes.merge(text(Some(LAYER), "doc/note", &of, &is)?);
        Ok(changes)
    };
    let shared = share(ahead, document).await?;
    let Shared {
        site,
        operator,
        upstream,
        session,
        branch,
        ..
    } = &shared;
    let stack = upstream.stack().perform(operator).await?;
    let layer = stack.layer(&LAYER.parse()?).context("the layer")?;
    let layer = layer.durable().context("a durable one")?;
    let tree = layer.revision().context("it stands")?.tree.clone();
    let blocks = stored(site.path().to_path_buf(), &tree)?;
    assert!(!blocks.is_empty(), "the site holds the layer's root");
    for block in &blocks {
        rename(block, aside(block))?;
    }
    branch
        .pull(Download::MinimalRanges)
        .perform(session)
        .await?
        .context("adopts")?;

    let the = if wakes { "cmd/done" } else { "other/note" };
    for of in ["doc:1", "doc:900"] {
        branch.refresh(session).await?;
        write(branch, session, text(None, the, of, "a")?).await?;
    }
    branch.refresh(session).await?;
    let stack = branch.stack().perform(session).await?;
    let waiting = stack.waiting().perform(session).await?;
    let waiting = waiting.iter().filter(|waiting| waiting.effect.is_some());
    let waiting = waiting.count();
    for block in &blocks {
        rename(aside(block), block)?;
    }

    simulation::lockstep(true);
    let at = simulation::longest_chain();
    write(branch, session, text(None, "other/note", "doc:7", "a")?).await?;
    let trips = simulation::longest_chain() - at;
    simulation::lockstep(false);
    branch.refresh(session).await?;
    let stack = branch.stack().perform(session).await?;
    assert_eq!(stack.waiting().perform(session).await?, [], "it fired");
    Ok((trips, waiting))
}

/// What the first commit after a pull asks the remote for, where an effect
/// waits for a layer and a peer took the facts it is found by: all of them, as
/// an uninstall does, all but one, or none. And whether it waits on.
async fn unfiled(takes: Takes, ahead: bool) -> Result<(Asked, usize)> {
    let document = |at: usize| {
        let (of, is) = (format!("doc:{at}"), format!("{at:0>200}"));
        let mut changes = text(None, "doc/body", &of, &is)?;
        changes.merge(text(Some(LAYER), "doc/note", &of, &is)?);
        Ok(changes)
    };
    let shared = share(ahead, document).await?;
    let Shared {
        site,
        operator,
        upstream,
        session,
        branch,
        ..
    } = &shared;
    let stack = upstream.stack().perform(operator).await?;
    let layer = stack.layer(&LAYER.parse()?).context("the layer")?;
    let layer = layer.durable().context("a durable one")?;
    let tree = layer.revision().context("it stands")?.tree.clone();
    for block in stored(site.path().to_path_buf(), &tree)? {
        rename(&block, aside(&block))?;
    }
    let pull = || branch.pull(Download::MinimalRanges).perform(session);
    pull().await?.context("adopts")?;
    let waiting = async || -> Result<usize> {
        branch.refresh(session).await?;
        let stack = branch.stack().perform(session).await?;
        let waiting = stack.waiting().perform(session).await?;
        Ok(waiting.iter().filter(|it| it.effect.is_some()).count())
    };
    branch.refresh(session).await?;
    write(branch, session, text(None, "cmd/done", "doc:1", "a")?).await?;
    assert_eq!(waiting().await?, 1, "it waits");

    // Beside them the peer writes a document, so there is something to pull.
    let mut changes = text(None, "other/note", "doc:900", "theirs")?;
    let mut held = Changes::new();
    effect()?.assert(&mut held);
    let found_by = index_attrs();
    let kept = Value::Entity("on:cmd/done".parse()?);
    for (of, the, change) in held.iter().filter(|(_, the, _)| found_by.contains(the)) {
        let is = change.value().clone();
        let takes = match takes {
            Takes::None => false,
            Takes::AllButOne => *the == on_attr() && is != kept,
            Takes::All => true,
        };
        if takes {
            let fact = RuleFact {
                the: the.clone(),
                of: of.clone(),
                is,
            };
            fact.retract(&mut changes);
        }
    }
    let retracted = upstream.transaction().assert(changes);
    retracted.commit().publish().perform(operator).await?;
    upstream.refresh(operator).await?;
    let push = upstream.push().perform(operator);
    push.await?.context("pushes")?;
    pull().await?.context("merges")?;
    branch.refresh(session).await?;
    let note = text(None, "other/note", "doc:7", "a")?;
    let (_, took) = asked(async { Ok(write(branch, session, note).await?) }).await?;
    Ok((took, waiting().await?))
}

/// The facts a peer takes of those an effect is found by.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Takes {
    None,
    AllButOne,
    All,
}

/// What a waiting effect lacks.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Away {
    /// A value too large for its row.
    Value,
    /// The blocks of the layer's tree that hold the row.
    Leaf,
}

/// What a step asked the remote for: how many requests, one asked for again
/// counted again, and how many of them waited for one another.
type Asked = (u64, u64);

/// Do `step`, and count what it asks the remote for.
async fn asked<T>(step: impl Future<Output = Result<T>>) -> Result<(T, Asked)> {
    simulation::lockstep(true);
    let (at, before) = (simulation::longest_chain(), simulation::tally());
    let done = step.await;
    let trips = simulation::longest_chain() - at;
    let (requests, _) = simulation::tally().since(&before).total();
    simulation::lockstep(false);
    Ok((done?, (requests, trips)))
}

/// How a waiting effect gets what it lacks, once the remote has it again.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Back {
    /// A sync asks for it.
    Synced,
    /// The stack replicates, and checks on its upstream once.
    Replicated,
    /// A read of the application's fetches it.
    Read,
    /// It never comes: what woke the effect for it is retracted.
    Retracted,
}

/// Save through stacks opened anew while an effect waits for what it `lacks`,
/// or, where none `waits`, beside no effect that does. Answers what
/// each step asked the remote for.
async fn beside(
    lacks: Away,
    waits: bool,
    back: Back,
    ahead: bool,
) -> Result<Vec<(&'static str, Asked)>> {
    let case = format!("{lacks:?}, waits {waits}, {back:?}, read-ahead {ahead}");
    let away = waits.then_some(lacks);
    let (here, gone) = ("doc:1005", "doc:500");
    let large = "Z".repeat(40_000);
    let body = |at: usize| match (at, away) {
        (500, Some(Away::Value)) => large.clone(),
        // Of nothing that repeats, so that few share a block.
        _ => (0..10)
            .map(|part| Blake3Hash::hash(format!("{at}/{part}").as_bytes()).to_string())
            .collect(),
    };
    let shared = share(ahead, |at| {
        text(Some(LAYER), "doc/body", &format!("doc:{at}"), &body(at))
    })
    .await?;
    let Shared {
        site,
        session,
        branch,
        ..
    } = &shared;
    let before = simulation::get_ledger();
    branch
        .pull(Download::MinimalRanges)
        .perform(session)
        .await?
        .context("adopts")?;
    let waiting = async || -> Result<usize> {
        let stack = branch.stack().perform(session).await?;
        Ok(stack.waiting().perform(session).await?.len())
    };
    let seen = async |of: &str| -> Result<usize> {
        branch.refresh(session).await?;
        let selector = Selector::new().the("log/seen".parse()?).of(of.parse()?);
        let rows = branch.claims().select(selector).to_owned();
        let rows: Vec<_> = rows.perform(session).await?.try_collect().await?;
        Ok(rows.len())
    };
    let save = async |changes: Changes| -> Result<()> {
        branch.refresh(session).await?;
        write(branch, session, changes).await?;
        Ok(branch.refresh(session).await?)
    };
    // The blocks a save needs, and one document's, are held from here.
    save(text(None, "cmd/done", "doc:1004", "a")?).await?;
    save(text(None, "other/note", "doc:7", "a")?).await?;
    // The value alone, or every block this replica has not asked for so far.
    let asked_for = simulation::get_ledger().since(&before);
    let mut blocks = files(site.path().join("site"))?;
    blocks.retain(|block| {
        let within = |directory: &str| block.components().any(|it| it.as_os_str() == directory);
        let name = block.file_name().unwrap_or_default().to_string_lossy();
        match away {
            Some(Away::Value) => within("blob"),
            Some(Away::Leaf) => {
                within("archive") && asked_for.record(&format!("blake3#{name}")).requests == 0
            }
            None => false,
        }
    });
    assert_eq!(
        blocks.is_empty(),
        away.is_none(),
        "{case}: the site holds it"
    );
    if away.is_some() {
        for block in &blocks {
            rename(block, aside(block))?;
        }
        save(text(None, "cmd/done", gone, "a")?).await?;
        assert_eq!(waiting().await?, 1, "{case}: it waits");
    }

    let mut steps = Vec::new();
    for of in ["doc:8", "doc:9"] {
        let ((), took) = asked(save(text(None, "other/note", of, "a")?)).await?;
        steps.push(("a save that touches nothing it reads", took));
    }
    let ((), took) = asked(save(text(None, "cmd/done", here, "a")?)).await?;
    steps.push(("a save that wakes it for a document held here", took));
    let left = usize::from(away.is_some());
    assert_eq!(seen(here).await?, 1 - left, "{case}: it waits as a whole");
    if lacks != Away::Leaf {
        let into = text(Some(LAYER), "doc/kind", "doc:1005", "a")?;
        let ((), took) = asked(save(into)).await?;
        steps.push(("a save into the layer", took));
    }
    let ((), took) = asked(sync(branch, session)).await?;
    steps.push(("a sync while it is away", took));
    branch.refresh(session).await?;
    assert_eq!(waiting().await?, left, "{case}: after that sync");
    if away.is_none() {
        return Ok(steps);
    }
    // What the remote sends in place of it is not kept, and fails no sync. Nor
    // does a request that fails: here a directory, which no read opens. The
    // effect waits on through both, and a later sync asks again.
    for fails in [false, true] {
        for block in &blocks {
            match fails {
                true => create_dir(block)?,
                false => write_file(block, "something else")?,
            }
        }
        sync(branch, session).await?;
        for block in &blocks {
            match fails {
                true => remove_dir(block)?,
                false => remove_file(block)?,
            }
        }
        branch.refresh(session).await?;
        assert_eq!(waiting().await?, 1, "{case}: a request fails: {fails}");
    }

    let restore = || -> Result<()> {
        for block in &blocks {
            rename(aside(block), block)?;
        }
        Ok(())
    };
    match back {
        Back::Synced => {
            restore()?;
            sync(branch, session).await?;
        }
        Back::Replicated => {
            restore()?;
            let stack = branch.stack().perform(session).await?;
            let replication = stack.replicate(Download::MinimalRanges).pull();
            let steps = replication.every(iter([()])).perform(session);
            for step in steps.collect::<Vec<_>>().await {
                step?;
            }
        }
        Back::Read => {
            restore()?;
            // Nobody asks where the branch is pulled by itself.
            branch
                .pull(Download::MinimalRanges)
                .perform(session)
                .await?;
            save(text(None, "other/note", "doc:11", "a")?).await?;
            assert_eq!(waiting().await?, 1, "{case}: pulled by itself");
            let stack = branch.stack().perform(session).await?;
            let predicate = serde_json::from_value(serde_json::json!({
                "with": { "body": { "the": "doc/body", "as": "text:" } }
            }))?;
            let mut terms = Parameters::new();
            let this = Value::Entity(gone.parse()?);
            terms.insert("this".into(), Term::Constant(this));
            terms.insert("body".into(), Term::var("body"));
            let query = ConceptQuery { predicate, terms };
            let rows: Vec<ConceptConclusion> = stack
                .query()
                .select(query)
                .perform(session)
                .try_vec()
                .await?;
            assert_eq!(rows.len(), 1, "{case}");
        }
        Back::Retracted => {
            let mut undone = Changes::new();
            let a = Value::String("a".into());
            undone.dissociate("cmd/done".parse()?, gone.parse()?, a);
            let ((), took) = asked(save(undone)).await?;
            steps.push(("the retraction of what it lacks a value for", took));
        }
    }
    if back != Back::Retracted {
        save(text(None, "other/note", "doc:10", "a")?).await?;
    }
    assert_eq!(waiting().await?, 0, "{case}: it fired");
    let fired = (seen(here).await?, seen(gone).await?);
    assert_eq!(fired, (1, usize::from(back != Back::Retracted)), "{case}");
    Ok(steps)
}

/// An effect that waits for what no store answers costs no other step a round
/// trip: a save asks the remote for nothing, and a sync asks beside its pull.
async fn it_costs_nothing_beside_an_effect_that_waits() -> Result<()> {
    for ahead in [true, false] {
        for away in [Away::Value, Away::Leaf] {
            let without = beside(away, false, Back::Synced, ahead).await?;
            for back in [Back::Synced, Back::Replicated, Back::Read, Back::Retracted] {
                let with = beside(away, true, back, ahead).await?;
                for (step, (requests, trips)) in with {
                    let case = format!("{away:?}, {back:?}, read-ahead {ahead}: {step}");
                    let plain = without.iter().find(|(name, _)| *name == step);
                    let (alone, least) = plain.map_or((0, 0), |(_, took)| *took);
                    assert!(
                        trips <= least,
                        "{case}: {trips} round trips, {least} without"
                    );
                    // A value is asked of the blobs and of the blocks.
                    let more = match (step.starts_with("a sync"), away) {
                        (true, Away::Value) => 2,
                        (true, Away::Leaf) => 1,
                        (false, _) => 0,
                    };
                    assert!(
                        requests <= alone + more,
                        "{case}: {requests}, {alone} without"
                    );
                }
            }
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn it_fires_an_effect_that_waited_beside_the_commits_own_reads() -> Result<()> {
    let _alone = crate::ALONE.lock().await;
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
    for ahead in [true, false] {
        let (least, _) = unfiled(Takes::None, ahead).await?;
        for (takes, waits) in [(Takes::AllButOne, 1), (Takes::All, 0)] {
            let (took, waiting) = unfiled(takes, ahead).await?;
            let case = format!("a peer takes {takes:?}, read-ahead {ahead}");
            assert_eq!(waiting, waits, "{case}");
            assert_eq!(took, least, "{case}: requests and round trips");
        }
    }
    it_costs_nothing_beside_an_effect_that_waits().await
}
