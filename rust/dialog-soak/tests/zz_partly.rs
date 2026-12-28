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
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    Branch, CommitError, ConnectedReplica, Download, LayerDeclaration, LayerType,
    RepositoryExt as _, SiteAddress, contact,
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
    effect_of("doc/body")
}

/// [`effect`], copying what `body` holds.
fn effect_of(body: &str) -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let read = |field: &str, the: &str, is: &str| {
        serde_json::json!({
            "assert": { "with": { field: { "the": the, "as": "text:" } } },
            "where": { "this": var("this"), field: var(is) }
        })
    };
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } },
        "when": [read("done", "cmd/done", "done"), read("body", body, "seen")]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("cmd/done".into()),
    })?)
}

/// `cmd/ready` of what `cmd/done` is written of.
fn ready() -> Result<dialog_query::DeductiveRule> {
    let concept = |the: &str| serde_json::json!({ "with": { "is": { "the": the, "as": "text:" } } });
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": concept("cmd/ready"),
        "when": [{ "assert": concept("cmd/done"), "where": { "this": var("this"), "is": var("is") } }]
    }))?)
}

/// [`effect`], woken by the fact [`ready`] derives.
fn effect_on_ready() -> Result<InductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let read = |field: &str, the: &str, is: &str| {
        serde_json::json!({
            "assert": { "with": { field: { "the": the, "as": "text:" } } },
            "where": { "this": var("this"), field: var(is) }
        })
    };
    let rule: InductiveRule = serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } },
        "when": [read("done", "cmd/ready", "done"), read("body", "doc/body", "seen")]
    }))?;
    Ok(rule.labeled(Label {
        trigger: Some("cmd/ready".into()),
    })?)
}

/// The files under `site` that hold `content`.
fn files_with(site: PathBuf, content: &str) -> Result<Vec<PathBuf>> {
    let mut found = Vec::new();
    let mut within = vec![site];
    while let Some(directory) = within.pop() {
        for entry in read_dir(directory)? {
            let path = entry?.path();
            if path.is_dir() {
                within.push(path);
            } else if std::fs::read(&path)?
                .windows(content.len())
                .any(|at| at == content.as_bytes())
            {
                found.push(path);
            }
        }
    }
    Ok(found)
}

async fn stack_assert(branch: &Branch, operator: &Operator) -> Result<()> {
    let stack = branch.stack().perform(operator).await?;
    stack.assert(effect()?).perform(operator).await?;
    Ok(())
}

async fn partly(way: &str, ahead: bool, withdraw: &str) -> Result<()> {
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
        let is = match at {
            900 => "Z".repeat(40_000),
            _ => is,
        };
        documents.merge(text(Some(LAYER), "doc/body", &of, &is)?);
    }
    write(&upstream, &operator, documents).await?;
    let stack = upstream.stack().perform(&operator).await?;
    match withdraw.starts_with("derived") {
        true => {
            stack.assert(ready()?).perform(&operator).await?;
            stack.assert(effect_on_ready()?).perform(&operator).await?;
        }
        false => {
            stack.assert(effect()?).perform(&operator).await?;
        }
    }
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
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("adopts")?;

    branch.refresh(&session).await?;
    // The effect fires with every layer there, so the root of the layer and
    // the blocks on the way to one document are held.
    write(&branch, &session, text(None, "cmd/done", "doc:5", "a")?).await?;
    branch.refresh(&session).await?;
    let seen = async |branch: &Branch| -> Result<Vec<String>> {
        let stack = branch.stack().perform(&session).await?;
        let mut terms = dialog_query::Parameters::new();
        terms.insert("this".into(), dialog_query::Term::var("this"));
        terms.insert("seen".into(), dialog_query::Term::var("seen"));
        let predicate = serde_json::from_value(
            serde_json::json!({ "with": { "seen": { "the": "log/seen", "as": "text:" } } }),
        )?;
        let query = dialog_query::concept::query::ConceptQuery { predicate, terms };
        let rows: Vec<dialog_query::concept::descriptor::ConceptConclusion> = stack
            .query()
            .select(query)
            .perform(&session)
            .try_vec()
            .await?;
        let mut rows: Vec<String> = rows.iter().map(|row| row.entity().to_string()).collect();
        rows.sort();
        Ok(rows)
    };
    println!("ZZ {way} {ahead} first {:?}", seen(&branch).await?);
    let document = match way {
        "value" | "value-offline" => "doc:900",
        _ => "doc:1300",
    };
    let root = site.path().join("site");
    println!(
        "ZZ site {:?}",
        read_dir(site.path())?
            .map(|it| it.map(|it| it.path()))
            .collect::<Vec<_>>()
    );
    let mut files = vec![];
    let mut within = vec![site.path().to_path_buf()];
    while let Some(directory) = within.pop() {
        for entry in read_dir(directory)? {
            let path = entry?.path();
            if path.is_dir() {
                within.push(path);
            } else {
                files.push(path);
            }
        }
    }
    let z = "Z".repeat(1_000);
    let away: Vec<PathBuf> = match way {
        "value" => files
            .into_iter()
            .filter(|path| {
                std::fs::read(path)
                    .is_ok_and(|bytes| bytes.windows(z.len()).any(|at| at == z.as_bytes()))
            })
            .collect(),
        "leaf" => files
            .into_iter()
            .filter(|path| {
                let padded = format!("{:0>200}", 1300);
                std::fs::read(path)
                    .is_ok_and(|bytes| bytes.windows(200).any(|at| at == padded.as_bytes()))
            })
            .collect(),
        "absent" => files,
        _ => vec![root.clone()],
    };
    if way == "value-offline" {
        // The leaf that names the value is held, and the value is not.
        let value: Vec<PathBuf> = files_with(site.path().to_path_buf(), &z)?;
        for path in &value {
            rename(path, path.with_extension("away"))?;
        }
        let saved = write(&branch, &session, text(None, "cmd/done", document, "a")?).await;
        println!(
            "ZZ {way} {ahead} the leaf is read: refused {}",
            saved.is_err()
        );
        for path in &value {
            rename(path.with_extension("away"), path)?;
        }
    }
    println!("ZZ {way} away {}", away.len());
    assert!(!away.is_empty());
    let aside = |path: &PathBuf| path.with_extension("away");
    for path in &away {
        rename(path, aside(path))?;
        if way.ends_with("offline") {
            // Every read of the site is an error and not an absent block.
            std::fs::write(path, "")?;
        }
    }
    let branch = replica.branch("main").open().perform(&session).await?;
    let before = branch.revision();
    let into = async |at: &str, of: &str| -> Result<()> {
        // A save into the layer that needs nothing of what is away.
        let wrote = write(&branch, &session, text(Some(LAYER), "doc/kind", of, "a")?).await;
        branch.refresh(&session).await?;
        println!(
            "ZZ {way} {ahead} INTO THE LAYER {at}: {}",
            match &wrote {
                Ok(()) => "landed".to_string(),
                Err(error) => format!("REFUSED {error:?}").chars().take(300).collect(),
            }
        );
        Ok(())
    };
    into("before the save", "doc:2000").await?;
    let saved = write(&branch, &session, text(None, "cmd/done", document, "a")?).await;
    branch.refresh(&session).await?;
    let moved = branch.revision() != before;
    println!(
        "ZZ {way} {ahead} SAVE {} moved {moved}",
        match &saved {
            Ok(()) => "landed".to_string(),
            Err(error) => format!("REFUSED {error:?}").chars().take(500).collect(),
        }
    );
    if saved.is_ok() {
        let stack = branch.stack().perform(&session).await?;
        println!(
            "ZZ {way} {ahead} waiting {:?}",
            stack
                .waiting()
                .perform(&session)
                .await
                .map(|it| it
                    .iter()
                    .map(|it| format!("{:?}", it.layers))
                    .collect::<Vec<_>>())
                .map_err(|it| it.to_string())
        );
    }
    into("after the save, still away", "doc:2001").await?;
    if !withdraw.is_empty() {
        // The effect is taken back while it waits, or replaced by one that
        // reads another attribute, or its waking fact is taken back, here or
        // by a peer; and what it waits for never comes.
        let by_peer = withdraw.starts_with("peer");
        let (at, who) = match by_peer {
            true => (&upstream, &operator),
            false => (&branch, &session),
        };
        if by_peer {
            sync(&branch, &session).await?;
            upstream.refresh(&operator).await?;
            sync(&upstream, &operator).await?;
            upstream.refresh(&operator).await?;
        }
        let stack = at.stack().perform(who).await?;
        let mut transaction = stack.transaction();
        if withdraw.ends_with("fact") {
            let mut changes = Changes::new();
            let is = Value::String("a".into());
            changes.dissociate("cmd/done".parse()?, document.parse()?, is);
            transaction = transaction.assert(changes);
        } else if withdraw == "derived-rule" {
            transaction = transaction.retract(ready()?);
        } else if withdraw == "derived-effect" {
            transaction = transaction.retract(effect_on_ready()?);
        } else {
            transaction = transaction.retract(effect()?);
        }
        if withdraw.ends_with("newer") {
            transaction = transaction.assert(effect_of("doc/kind")?);
        }
        let taken = transaction.commit().publish().perform(who).await;
        println!(
            "ZZ WITHDRAWN {way} {ahead} {withdraw}: {:?}",
            taken.map(|_| ()).map_err(|it| it.to_string())
        );
        if by_peer {
            upstream.refresh(&operator).await?;
            sync(&upstream, &operator).await?;
            branch.refresh(&session).await?;
            sync(&branch, &session).await?;
        }
        for step in ["withdrawn", "one save on", "a sync on", "a save after it"] {
            branch.refresh(&session).await?;
            match step {
                "one save on" | "a save after it" => {
                    let note = text(None, "other/note", &format!("doc:{}", step.len()), "a")?;
                    write(&branch, &session, note).await?;
                }
                "a sync on" => {
                    let synced = sync(&branch, &session).await;
                    println!("ZZ WITHDRAWN synced {}", synced.is_ok());
                }
                _ => {}
            }
            branch.refresh(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            let waiting = stack.waiting().perform(&session).await?;
            println!(
                "ZZ WITHDRAWN {way} {ahead} {withdraw} {step}: waiting {}",
                waiting.len()
            );
        }
        // Installed again, it owes nothing of before.
        let away_still = stack_assert(&branch, &session).await;
        println!(
            "ZZ WITHDRAWN {way} {ahead} {withdraw} installed while away: {:?}",
            away_still.map_err(|it| it.to_string())
        );
        for path in &away {
            if way.ends_with("offline") {
                std::fs::remove_file(path)?;
            }
            rename(aside(path), path)?;
        }
        branch.refresh(&session).await?;
        sync(&branch, &session).await?;
        for step in ["back and synced", "one save on"] {
            branch.refresh(&session).await?;
            let note = text(None, "other/note", &format!("doc:{}", 40 + step.len()), "a")?;
            write(&branch, &session, note).await?;
            branch.refresh(&session).await?;
            let stack = branch.stack().perform(&session).await?;
            let waiting = stack.waiting().perform(&session).await?.len();
            println!(
                "ZZ WITHDRAWN {way} {ahead} {withdraw} {step}: waiting {waiting} seen {:?}",
                seen(&branch).await?
            );
        }
        stack_assert(&branch, &session).await?;
        branch.refresh(&session).await?;
        let wrote = write(&branch, &session, text(None, "cmd/done", "doc:6", "a")?).await;
        branch.refresh(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        println!(
            "ZZ WITHDRAWN {way} {ahead} {withdraw} installed again: landed {} waiting {} seen {:?}",
            wrote.is_ok(),
            stack.waiting().perform(&session).await?.len(),
            seen(&branch).await.map_err(|it| it.to_string())
        );
        return Ok(());
    }
    let near = write(&branch, &session, text(None, "cmd/done", "doc:6", "a")?).await;
    branch.refresh(&session).await?;
    println!(
        "ZZ {way} {ahead} a save of a document that is here: landed {} {:?}",
        near.is_ok(),
        seen(&branch).await.map_err(|it| it.to_string())
    );
    for path in &away {
        if way.ends_with("offline") {
            std::fs::remove_file(path)?;
        }
        rename(aside(path), path)?;
    }
    println!(
        "ZZ {way} {ahead} waiting once back {:?}",
        branch
            .stack()
            .perform(&session)
            .await?
            .waiting()
            .perform(&session)
            .await
            .map_err(|it| it.to_string())
    );
    into("after it is back, no sync", "doc:2002").await?;
    println!("ZZ {way} {ahead} before a sync {:?}", seen(&branch).await?);
    sync(&branch, &session).await?;
    branch.refresh(&session).await?;
    for of in ["doc:7", "doc:8"] {
        write(&branch, &session, text(None, "other/note", of, "a")?).await?;
        branch.refresh(&session).await?;
        println!("ZZ {way} {ahead} after {:?}", seen(&branch).await?);
    }
    into("after it fired", "doc:2003").await?;
    Ok(())
}

#[tokio::test]
async fn zz_partly() -> Result<()> {
    for ahead in [true, false] {
        for way in ["leaf", "value", "offline", "absent", "value-offline"] {
            partly(way, ahead, "").await?;
        }
        for withdraw in ["effect", "newer", "fact", "derived-fact", "derived-rule", "derived-effect"] {
            for way in ["value", "absent", "offline"] {
                partly(way, ahead, withdraw).await?;
            }
        }
        for withdraw in ["peer effect", "peer newer", "peer fact"] {
            partly("value", ahead, withdraw).await?;
        }
    }
    Ok(())
}
