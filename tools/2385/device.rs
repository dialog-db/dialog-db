//! Devices that keep their replicas in a browser (IndexedDB, and OPFS for blobs
//! and the shared directory they sync through), or natively in directories.
//! `run` plays a script, one step a line. The same source is built on 0.5.0 and
//! `tools/2156-2/web/README.md` of `wip/tools-migrate-once-2` says how to run it.
#![allow(clippy::all, dead_code, deprecated)]

use std::collections::BTreeMap;

use anyhow::{Context as _, Result, bail};
use dialog_capability::Subject;
use dialog_corpus::Cardinality::One as ONE;
use dialog_corpus::{Changes, Entity, Fact, Selector, Update as _, Value};
use dialog_credentials::{Credential, Ed25519Signer, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{onboard, test_grant, test_state, test_system};
use dialog_peer::{Peer, Session};
use dialog_query::query::Output as _;
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_repository::{Branch, Download, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace as Kept;
#[cfg(target_arch = "wasm32")]
use dialog_storage::provider::storage::WebSpace as Kept;
use dialog_storage::provider::storage::{CredentialStore, Storage};
use dialog_storage::resource::Resource;
use dialog_varsig::Principal;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};


fn valued(text: &str) -> Value {
    let rest = &text[1..];
    match &text[..1] {
        "u" => Value::UnsignedInt(rest.parse().unwrap()),
        "i" => Value::SignedInt(rest.parse().unwrap()),
        "f" => Value::Float(rest.parse().unwrap()),
        "b" => Value::Bytes(rest.as_bytes().to_vec()),
        "e" => Value::Entity(rest.parse().unwrap()),
        _ => Value::String(rest.into()),
    }
}

fn rule(name: &str) -> Json {
    let v = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str| json!({ "assert": { "with": { "is": { "the": the, "as": "text:" } } }, "where": { "this": v("this"), "is": v("out") } });
    let head = |the: &str| json!({ "with": { "out": { "the": the, "as": "text:" } } });
    match name {
        "labels" => json!({ "assert!": head("app.out/label"), "when": [read("app.user/name")] }),
        "later" => json!({ "assert!": head("app.out/later"), "when": [read("app.user/name")] }),
        "noted" => json!({ "assert!": head("app.out/noted"), "when": [read("app.user/name")] }),
        "alias" => json!({ "deduce": head("app.user/alias"), "when": [read("app.user/name")] }),
        other => panic!("no rule {other}"),
    }
}

/// Where a store `name` of a device is kept. In a browser `Directory::At` is a
/// directory a person picked, so an application names its stores instead.
fn at(out: &str, who: &str, name: &str) -> (Directory, String) {
    #[cfg(target_arch = "wasm32")]
    return (Directory::Profile, format!("{out}-{who}-{name}"));
    #[cfg(not(target_arch = "wasm32"))]
    return (Directory::At(format!("{out}/{who}")), name.into());
}

struct One {
    peer: Peer<Kept>,
    session: Peer<Kept, Session>,
    branch: Branch,
}

async fn open(out: &str, who: &str, fresh: bool) -> Result<One> {
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let (base, name) = at(out, who, "peer");
    #[cfg(not(target_arch = "wasm32"))]
    std::fs::create_dir_all(format!("{out}/{who}"))?;
    let credential = dialog_peer::OpenCredential::open(name.clone())
        .at(base.clone())
        .perform(&CredentialStore::<Kept>::default())
        .await?;
    let peer = Peer::new(credential.clone())
        .at(Location::new(base.clone(), name))
        .with(Storage::<Kept>::default().owned_by(test_system().await.did()))
        .space(test_state(&credential.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    if fresh {
        onboard(&peer).await?;
    }
    let session = peer.session(b"test").space(peer.state()).allow(Subject::any()).await?;
    if fresh {
        let chain = owned.access().claim(&owned).delegate(peer.did()).perform(&session).await?;
        peer.access().save(chain).perform(&session).await?;
        let host = Principal::did(&Ed25519Signer::import(&[9u8; 32]).await?);
        let (vault, name) = at(out, "shared", "vault");
        contact(&host).add_address(SiteAddress::Fs(FsAddress::new(Location::new(vault, name)))).name("origin").perform(&session).await?;
    }
    let state = test_state(&credential.did()).open().perform(&session).await?;
    let mine = peer.space(at(out, who, "replica").1).open().perform(&session).await?;
    let branch = mine.branch("main").open().perform(&session).await?;
    if fresh {
        let origin = contact("origin").connect().repository(Principal::did(&signer)).open().perform(&session).await?;
        let upstream = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(upstream).perform(&session).await?;
    }
    Ok(One { peer, session, branch })
}

async fn held(one: &One) -> Result<String> {
    let One { session, branch, .. } = one;
    let mut said = Vec::new();
    for the in ["app.user/name", "app.out/label", "app.out/later", "app.out/noted", "app.user/note", "view/over"] {
        let facts: Vec<Fact> = branch.claims().select(Selector::new().the(the.parse()?)).to_owned().perform(session).await?.try_collect().await?;
        for fact in facts {
            said.push(format!("{the} {}={}", fact.of, match fact.is { Value::String(text) => text.to_string(), Value::Entity(of) => of.to_string(), other => format!("{other:?}") }));
        }
    }
    let concept: dialog_query::ConceptDescriptor = serde_json::from_value(json!({ "with": { "out": { "the": "app.user/alias", "as": "text:" } } }))?;
    let mut terms = dialog_query::Parameters::new();
    for name in ["this", "out"] {
        terms.insert(name.to_string(), dialog_query::Term::<dialog_query::Any>::var(name));
    }
    for row in branch.select(dialog_query::ConceptQuery { predicate: concept, terms }).perform(session).try_vec().await? {
        said.push(format!("alias {}={}", row.get::<Entity>("this")?, row.get::<String>("out")?));
    }
    said.sort();
    Ok(said.join(", "))
}

async fn play(one: &One, step: &[&str]) -> Result<Option<String>> {
    let One { session, branch, .. } = one;
    let mut said = None;
    match step[0] {
        "open" => {}
"form" => {
            let kinds = [("t", "text:"), ("e", "entity:"), ("u", "natural:")];
            let mut with = serde_json::Map::new();
            let mut builder_values = Vec::new();
            for (at, value) in step[4..].iter().enumerate() {
                let kind = kinds.iter().find(|(first, _)| value.starts_with(first)).unwrap().1;
                with.insert(format!("f{at}"), json!({ "the": step[2], "as": kind }));
                builder_values.push((format!("f{at}"), valued(value)));
            }
            let concept: dialog_query::ConceptDescriptor = serde_json::from_value(json!({ "with": with }))?;
            let mut form = dialog_query::concept::descriptor::Builder::edit(step[3].parse()?, &concept);
            for (name, value) in builder_values {
                form = match value {
                    Value::UnsignedInt(value) => form.with(&name, u64::try_from(value)?),
                    Value::Entity(value) => form.with(&name, value),
                    Value::String(value) => form.with(&name, value.to_string()),
                    _ => bail!("no such field"),
                };
            }
            branch.transaction().assert(form.build()?).commit().publish().perform(session).await?;
        }
        "put" | "add" => {
            let mut batch = Changes::new();
            for row in step[2..].chunks(3) {
                let kind = if step[0] == "put" { ONE } else { dialog_corpus::Cardinality::Many };
                batch.associate(row[0].parse()?, row[1].parse()?, valued(row[2]), kind);
            }
            branch.transaction().integrate(batch).commit().publish().perform(session).await?;
        }
        "any" => {
            let mut reads = Vec::new();
            for (name, kind) in [("any", ""), ("text", "text:"), ("entity", "entity:"), ("float", "float:"), ("integer", "integer:")] {
                let mut field = json!({ "the": step[2] });
                if !kind.is_empty() { field["as"] = json!(kind); }
                let concept: dialog_query::ConceptDescriptor = serde_json::from_value(json!({ "with": { "v": field } }))?;
                let mut terms = dialog_query::Parameters::new();
                for name in ["this", "v"] {
                    terms.insert(name.to_string(), dialog_query::Term::<dialog_query::Any>::var(name));
                }
                use dialog_query::query::Output as _;
                let rows = branch.select(dialog_query::ConceptQuery { predicate: concept, terms }).perform(session).try_vec().await?;
                let mut said = Vec::new();
                for row in &rows { said.push(format!("{:?}", row.view("v"))); }
                reads.push(format!("{name} {}", said.join("+")));
            }
            said = Some(reads.join(", "));
        }
        "cut" => {
            let mut batch = Changes::new();
            for row in step[2..].chunks(3) {
                batch.dissociate(row[0].parse()?, row[1].parse()?, valued(row[2]));
            }
            branch.transaction().integrate(batch).commit().publish().perform(session).await?;
        }
        "cell" => {
            let facts: Vec<Fact> = branch.claims().select(Selector::new().the(step[2].parse()?)).to_owned().perform(session).await?.try_collect().await?;
            let mut held: Vec<String> = facts.into_iter().map(|fact| format!("{}={:?}", fact.of, fact.is)).collect();
            held.sort();
            said = Some(held.join(" "));
        }
        "level" => said = Some(format!("{:?} tree {:?}", branch.revision().map(|head| head.format.level().ok()), branch.revision().map(|head| head.tree))),
        "write" => {
            let mut batch = Changes::new();
            for row in step[2..].chunks(3) {
                batch.associate(row[0].parse()?, row[1].parse()?, Value::String(row[2].into()), ONE);
            }
            branch.transaction().integrate(batch).commit().publish().perform(session).await?;
        }
        "view" => {
            let rule: DeductiveRule = serde_json::from_value(rule(step[3]))?;
            let mut batch = Changes::new();
            batch.associate("view/over".parse()?, step[2].parse()?, Value::Entity(rule.conclusion().this()), ONE);
            branch.transaction().integrate(batch).commit().publish().perform(session).await?;
        }
        "concept" => {
            let rule: DeductiveRule = serde_json::from_value(rule(step[2]))?;
            said = Some(rule.conclusion().this().to_string());
        }
        "rules" => {
            let mut transaction = branch.transaction();
            for name in &step[2..] {
                transaction = match rule(name).get("deduce") {
                    Some(_) => transaction.assert(serde_json::from_value::<DeductiveRule>(rule(name))?),
                    None => transaction.assert(serde_json::from_value::<InductiveRule>(rule(name))?),
                };
            }
            transaction.commit().publish().perform(session).await?;
        }
        "push" => {
            branch.push().perform(session).await?;
        }
        "pull" => {
            branch.pull(Download::MinimalRanges).perform(session).await?;
        }
        "migrate" => {
            let done = branch.migrate().perform(session).await?;
            said = Some(format!("rules {} aside {:?}", done.rules.reinstalled.len(), done.set_aside));
        }
        "head" => said = Some(format!("{:?}", branch.revision())),
        "show" => said = Some(held(one).await?),
        other => bail!("no step {other}"),
    }
    branch.refresh(session).await?;
    Ok(said)
}

/// Plays `script` over the stores named under `out`, and answers what each
/// step said. A device is made by `new`, and opened by any other step.
pub async fn run(out: &str, script: &str) -> String {
    let mut open_now: BTreeMap<String, One> = BTreeMap::new();
    let mut said = String::new();
    for line in script.lines().map(str::trim).filter(|line| !line.is_empty()) {
        let step: Vec<&str> = line.split_whitespace().collect();
        let done: Result<Option<String>> = async {
            if step[0] == "vault" {
                let signer = Ed25519Signer::import(&[7u8; 32]).await?;
                let signer = SignerCredential::from(signer);
                let (vault, name) = at(out, "shared", "vault");
                #[cfg(not(target_arch = "wasm32"))]
                std::fs::create_dir_all(format!("{out}/shared/vault"))?;
                Principal::did(&signer).credential().key("self").save(Credential::Signer(signer.clone())).perform(&FileSystem::open(&Location::new(vault, name)).await?).await?;
                return Ok(None);
            }
            let who = step[1];
            if step[0] == "new" {
                open_now.insert(who.into(), open(out, who, true).await.context("new")?);
                return Ok(None);
            }
            if !open_now.contains_key(who) {
                open_now.insert(who.into(), open(out, who, false).await.context("open")?);
            }
            play(&open_now[who], &step).await
        }
        .await;
        match done {
            Ok(None) => said += &format!("{line}: ok\n"),
            Ok(Some(what)) => said += &format!("{line}: {what}\n"),
            Err(error) => said += &format!("{line}: ERROR {}\n", format!("{error:#}").replace('\n', " ")),
        }
    }
    said
}

#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
pub async fn play_in_page(out: String, script: String) -> String {
    run(&out, &script).await
}

#[cfg(not(target_arch = "wasm32"))]
#[test]
fn play_natively() {
    let (Ok(out), Ok(script)) = (std::env::var("OUT"), std::env::var("SCRIPT")) else { return };
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    print!("\n{}", runtime.block_on(run(&out, &script)));
}
