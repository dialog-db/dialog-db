//! A device, or several, on the released v0.5.0, driven from outside: it reads
//! one step a line from its standard input, plays it on the replicas kept on
//! disk under `OUT`, and answers `DONE`. After the player of
//! `wip/tools-2156`; see `tools/2156-2/README.md` of `wip/tools-migrate-once-2`.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{Context as _, Result, bail};
use dialog_capability::Subject;
use dialog_corpus::{Changes, Entity, Pick, Fact, Selector, Statement as _, Update as _, Value};
use dialog_credentials::{Credential, Ed25519Signer, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{onboard, test_grant, test_state, test_system};
use dialog_peer::{Peer, Session};
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::FsAddress;
use dialog_repository::{Branch, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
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
    let read = |the: &str, field: &str, is: &str| {
        json!({ "assert": { "with": { field: { "the": the, "as": "text:" } } }, "where": { "this": v("this"), field: v(is) } })
    };
    let head = |the: &str| json!({ "with": { "out": { "the": the, "as": "text:" } } });
    // One relation read as `one` or `many`, concluded as the same.
    let counted = |kind: &str, into: &str, from: &str, count: &str| {
        let field = |the: &str| json!({ "the": the, "as": "text:", "cardinality": count });
        json!({ kind: { "with": { "out": field(into) } },
            "when": [{ "assert": { "with": { "is": field(from) } }, "where": { "this": v("this"), "is": v("out") } }] })
    };
    match name {
        "tags" => counted("assert!", "app.out/tag", "app.user/tag", "many"),
        "tag" => counted("assert!", "app.out/last", "app.user/tag", "one"),
        "sees-tags" => counted("deduce", "app.see/tag", "app.user/tag", "many"),
        "sees-tag" => counted("deduce", "app.see/last", "app.user/tag", "one"),
        "sees-names" => counted("deduce", "app.see/name", "app.user/name", "one"),
        "labels" => json!({ "assert!": head("app.out/label"), "when": [read("app.user/name", "name", "out")] }),
        "titled" => json!({ "assert!": head("app.out/label"), "when": [read("app.user/title", "title", "out")] }),
        "later" => json!({ "assert!": head("app.out/later"), "when": [read("app.user/name", "name", "out")] }),
        "noted" => json!({ "assert!": head("app.out/noted"), "when": [read("app.user/name", "name", "out")] }),
        "forgets" => json!({ "retract!": head("app.user/nick"), "when": [read("app.user/name", "name", "name"), read("app.user/nick", "nick", "out")] }),
        "alias" => json!({ "deduce": head("app.user/alias"), "when": [read("app.user/name", "name", "out")] }),
        "echoes" => json!({ "assert!": head("app.out/echo"), "when": [read("app.user/alias", "alias", "out")] }),
        "doubles" => json!({ "deduce": head("app.user/alias"), "when": [read("app.user/alias", "alias", "n"), { "assert": "text/concatenate", "where": { "first": { "?": { "name": "n" } }, "second": { "?": { "name": "n" } }, "is": { "?": { "name": "out" } } } }] }),
        "pairs" => json!({ "deduce": head("app.user/alias"), "when": [read("app.user/alias", "alias", "n"), read("app.user/alias", "alias", "m"), { "assert": "text/concatenate", "where": { "first": { "?": { "name": "n" } }, "second": { "?": { "name": "m" } }, "is": { "?": { "name": "out" } } } }] }),
        json if json.starts_with('{') => serde_json::from_str(json).expect("a rule"),
        // The rule `at` of a library: one half deduce, the other half write.
        other => {
            let at: usize = other.strip_prefix("made-").and_then(|at| at.parse().ok()).unwrap_or_else(|| panic!("no rule {other}"));
            let kind = if at % 2 == 0 { "deduce" } else { "assert!" };
            json!({ kind: head(&format!("app.out/r{at}")), "when": [read(&format!("app.in/r{at}"), "is", "out")] })
        }
    }
}

struct Said { the: dialog_corpus::Relation, of: Entity, is: Value }

impl dialog_corpus::Statement for Said {
    fn assert(self, update: &mut impl dialog_corpus::Update) {
        update.associate(self.the, self.of, self.is, Pick::Last);
    }
    fn retract(self, update: &mut impl dialog_corpus::Update) {
        update.dissociate(self.the, self.of, self.is);
    }
}

struct One {
    session: Peer<NativeSpace, Session>,
    branch: Branch,
    repo: Repository<Credential>,
}

async fn open(out: &std::path::Path, who: &str, owned: &Repository<SignerCredential>, signer: &Ed25519Signer) -> Result<One> {
    let (name, line) = who.split_once('/').unwrap_or((who, "main"));
    let base = Directory::At(out.join(name).to_string_lossy().into_owned());
    let fresh = !out.join(name).exists();
    std::fs::create_dir_all(out.join(name))?;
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
    if fresh {
        onboard(&peer).await?;
    }
    let session = peer.session(b"test").space(peer.state()).allow(Subject::any()).await?;
    if fresh && std::env::var("ALONE").is_err() {
        let chain = owned.access().claim(owned).delegate(peer.did()).perform(&session).await?;
        peer.access().save(chain).perform(&session).await?;
        let host = Principal::did(&Ed25519Signer::import(&[9u8; 32]).await?);
        let vault = Location::at(out.join("vault").to_string_lossy().to_string());
        contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault))).name("origin").perform(&session).await?;
    }
    let mine = peer.space("replica").open().perform(&session).await?;
    let branch = mine.branch(line).open().perform(&session).await?;
    if fresh && std::env::var("ALONE").is_err() {
        let origin = contact("origin").connect().repository(Principal::did(signer)).open().perform(&session).await?;
        let upstream = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(upstream).perform(&session).await?;
    }
    Ok(One { session, branch, repo: mine })
}

#[tokio::test(flavor = "multi_thread")]
async fn play() -> Result<()> {
    let Ok(out) = std::env::var("OUT") else { return Ok(()) };
    let out = PathBuf::from(out);
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    if !out.join("vault").exists() {
        std::fs::create_dir_all(&out)?;
        let vault = Location::at(out.join("vault").to_string_lossy().to_string());
        owned.did().credential().key("self").save(Credential::Signer(owned.credential().clone())).perform(&FileSystem::open(&vault).await?).await?;
    }
    let mut peers: BTreeMap<String, One> = BTreeMap::new();
    println!("READY");
    let mut line = String::new();
    loop {
        line.clear();
        if tokio::task::block_in_place(|| std::io::stdin().read_line(&mut line))? == 0 {
            break;
        }
        let step: Vec<&str> = line.split_whitespace().collect();
        if step.is_empty() {
            continue;
        }
        let who = step[1];
        if step[0] == "close" {
            peers.remove(who);
            println!("DONE");
            continue;
        }
        if !peers.contains_key(who) {
            peers.insert(who.to_string(), open(&out, who, &owned, &signer).await.with_context(|| format!("open {who}"))?);
        }
        let One { session, branch, repo } = &peers[who];
        let done: Result<()> = async {
            match step[0] {
"put" | "add" => {
            let mut batch = Changes::new();
            for row in step[2..].chunks(3) {
                let kind = if step[0] == "put" { Pick::Last } else { Pick::All };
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
            println!("SHOW {who} {}", reads.join(", "));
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
            println!("cell {who} {}: {}", step[2], held.join(" "));
        }
        "write" => {
                    let mut batch = Changes::new();
                    for row in step[2..].chunks(3) {
                        batch.associate(row[0].parse()?, row[1].parse()?, Value::String(row[2].into()), Pick::Last);
                    }
                    branch.transaction().integrate(batch).commit().publish().perform(session).await?;
                }
                "unwrite" => {
                    let mut batch = Changes::new();
                    batch.dissociate(step[2].parse()?, step[3].parse()?, Value::String(step[4].into()));
                    branch.transaction().integrate(batch).commit().publish().perform(session).await?;
                }
                // Every fact but the release's own.
                "dump" => {
                    let mut said = Vec::new();
                    for of in &step[2..] {
                        let facts: Vec<Fact> = branch.claims().select(Selector::new().of(of.parse()?)).to_owned().perform(session).await?.try_collect().await?;
                        for fact in facts {
                            said.push(format!("{} {} {:?}", fact.the, fact.of, fact.is));
                        }
                    }
                    said.sort();
                    println!("SHOW {}", serde_json::to_string(&said)?);
                }
                // A fact in a layer, `into <who> <layer> <the> <of> <is>`.
                "into" => {
                    let stack = branch.stack().perform(session).await?;
                    let fact = Said { the: step[3].parse()?, of: step[4].parse()?, is: Value::String(step[5].into()) };
                    stack.transaction().assert(fact.at(step[2].parse::<Entity>()?)).commit().publish().perform(session).await?;
                }
                "several" => {
                    let mut batch = Changes::new();
                    for row in step[2..].chunks(3) {
                        batch.associate(row[0].parse()?, row[1].parse()?, Value::String(row[2].into()), Pick::All);
                    }
                    branch.transaction().integrate(batch).commit().publish().perform(session).await?;
                }
                // What a relation answers, read as `one` or `many`.
                "answers" => {
                    for ask in &step[2..] {
                        let (the, count) = ask.split_once('=').context("<relation>=<count>")?;
                        let concept: dialog_query::ConceptDescriptor = serde_json::from_value(json!({ "with": { "out": { "the": the, "as": "text:", "cardinality": count } } }))?;
                        let mut terms = dialog_query::Parameters::new();
                        for name in ["this", "out"] {
                            terms.insert(name.to_string(), dialog_query::Term::<dialog_query::Any>::var(name));
                        }
                        use dialog_query::query::Output as _;
                        let rows = branch.select(dialog_query::ConceptQuery { predicate: concept, terms }).perform(session).try_vec().await?;
                        let mut said = Vec::new();
                        for row in rows {
                            said.push(format!("{}={}", row.get::<Entity>("this")?, row.get::<String>("out")?));
                        }
                        said.sort();
                        println!("SHOW {who} {the} as {count}: {}", said.join(" "));
                    }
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
                // A library of so many rules, installed in one commit.
                "library" => {
                    let mut transaction = branch.transaction();
                    for at in 0..step[2].parse::<usize>()? {
                        let name = format!("made-{at}");
                        transaction = match at % 2 {
                            0 => transaction.assert(serde_json::from_value::<DeductiveRule>(rule(&name))?),
                            _ => transaction.assert(serde_json::from_value::<InductiveRule>(rule(&name))?),
                        };
                    }
                    transaction.commit().publish().perform(session).await?;
                }
                "drop" => {
                    let gone: InductiveRule = serde_json::from_value(rule(step[2]))?;
                    branch.transaction().retract(gone).commit().publish().perform(session).await?;
                }
                "layer" => {
                    let layer: Entity = step[2].parse()?;
                    branch.transaction().assert(LayerDeclaration::new(layer.clone(), LayerType::Branch)).commit().publish().perform(session).await?;
                    branch.refresh(session).await?;
                    let stack = branch.stack().perform(session).await?;
                    let mut transaction = stack.transaction();
                    for name in &step[3..] {
                        transaction = match rule(name).get("deduce") {
                            Some(_) => transaction.assert(serde_json::from_value::<DeductiveRule>(rule(name))?.at(layer.clone())),
                            None => transaction.assert(serde_json::from_value::<InductiveRule>(rule(name))?.at(layer.clone())),
                        };
                    }
                    transaction.commit().publish().perform(session).await?;
                }
                // A commit through the stack, as an app with layers makes.
                "stacked" => {
                    let stack = branch.stack().perform(session).await?;
                    let mut batch = Changes::new();
                    for row in step[2..].chunks(3) {
                        batch.associate(row[0].parse()?, row[1].parse()?, Value::String(row[2].into()), Pick::Last);
                    }
                    stack.transaction().integrate(batch).commit().publish().perform(session).await?;
                }
                // What the alias rule answers, on the branch and on the stack.
                "ask" => {
                    let concept: dialog_query::ConceptDescriptor = serde_json::from_value(json!({ "with": { "alias": { "the": "app.user/alias", "as": "text:" } } }))?;
                    let mut terms = dialog_query::Parameters::new();
                    for name in ["this", "alias"] {
                        terms.insert(name.to_string(), dialog_query::Term::<dialog_query::Any>::var(name));
                    }
                    let query = dialog_query::ConceptQuery { predicate: concept, terms };
                    use dialog_query::query::Output as _;
                    let alone = branch.select(query.clone()).perform(session).try_vec().await?.len();
                    let stack = branch.stack().perform(session).await?;
                    let through = stack.query().select(query).perform(session).try_vec().await?.len();
                    let pointer = branch.claims().select(Selector::new().the("dialog.branch/tree".parse()?)).to_owned().perform(session).await?.try_collect::<Vec<Fact>>().await?.len();
                    println!("SHOW {} {who} alias: {alone} rows alone, {through} through the stack, {pointer} layers pointed at", step.get(2).unwrap_or(&""));
                }
                // The branch and each layer under it, against their upstreams.
                "sync" => {
                    branch.stack().perform(session).await?.sync(Download::MinimalRanges).perform(session).await?;
                }
                "push" => {
                    branch.push().perform(session).await?;
                }
                "pull" => {
                    branch.pull(Download::MinimalRanges).perform(session).await?;
                }
                // What another branch of the same replica holds.
                "take" => {
                    let from = step[2].split_once('/').map_or("main", |(_, line)| line);
                    let from = repo.branch(from).open().perform(session).await?;
                    branch.pull(Download::MinimalRanges).from(&from).perform(session).await?;
                }
                // A person's own view, over the concept a rule concludes.
                "view" => {
                    let rule: DeductiveRule = serde_json::from_value(rule(step[3]))?;
                    let mut batch = Changes::new();
                    batch.associate("view/over".parse()?, step[2].parse()?, Value::Entity(rule.conclusion().this()), Pick::Last);
                    branch.transaction().integrate(batch).commit().publish().perform(session).await?;
                }
                "upgrade" => println!("UPGRADE {who}: {:?}", branch.upgrade_rules().perform(session).await?),
                "show" => {
                    for one in ["app.user/name", "app.user/nick", "app.out/label", "app.out/later", "app.out/noted", "app.out/echo"] {
                        let selector = Selector::new().the(one.parse()?);
                        let facts: Vec<Fact> = branch.claims().select(selector).to_owned().perform(session).await?.try_collect().await?;
                        let mut said: Vec<String> = facts.into_iter().map(|fact| format!("{}={}", fact.of.to_string().replace("user:", ""), match fact.is { Value::String(text) => text, other => format!("{other:?}") })).collect();
                        said.sort();
                        println!("SHOW {} {who} {one}: {}", step.get(2).unwrap_or(&""), said.join(" "));
                    }
                }
                other => bail!("no step {other}"),
            }
            branch.refresh(session).await?;
            Ok(())
        }
        .await;
        if let Err(error) = done {
            println!("ERROR {step:?}: {}", format!("{error:#}").replace('\n', " "));
        }
        println!("DONE");
    }
    Ok(())
}
