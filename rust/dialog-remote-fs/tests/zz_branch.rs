//! One store passed between two releases: STEP says what to do, OUT where it lies.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]
use std::path::PathBuf;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_corpus::{Changes, Entity, Cardinality, Selector, Update as _, Value};
use dialog_credentials::{Credential, Ed25519Signer, SignerCredential};
use dialog_effects::MethodExt as _;
use dialog_effects::branch::prelude::*;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{open_peer_as, test_owned};
use dialog_peer::{Peer, Session};
use dialog_query::query::Output as _;
use dialog_query::{Any, ConceptDescriptor, ConceptQuery, InductiveRule, DeductiveRule, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_repository::{Branch, Download, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_storage::resource::Resource;
use dialog_varsig::Principal;
use futures_util::TryStreamExt as _;
use serde_json::json;

type P = Peer<NativeSpace>;
type W = Peer<NativeSpace, Session>;

async fn peer(out: &PathBuf, device: &str, seed: u8) -> Result<(W, P)> {
    let base = Directory::At(out.join(device).to_string_lossy().into_owned());
    let key = SignerCredential::from(Ed25519Signer::import(&[seed; 32]).await?);
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer_as(storage, Location::new(base, "home"), key).await?;
    let worker = peer.session(b"zz").space(peer.state()).allow(Subject::any()).await?;
    Ok((worker, peer))
}

fn fact(of: &str, the: &str, is: &str) -> Changes {
    let mut batch = Changes::new();
    batch.associate(the.parse().unwrap(), of.parse::<Entity>().unwrap(), Value::String(is.into()), Cardinality::One);
    batch
}

async fn write(branch: &Branch, of: &str, the: &str, is: &str, env: &W) -> Result<()> {
    branch.transaction().integrate(fact(of, the, is)).commit().publish().perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

/// Every fact of the branch, and what the derived concept answers.
async fn read(branch: &Branch, env: &W) -> Result<serde_json::Value> {
    let mut facts = Vec::new();
    for the in ["zz.user/name", "zz.out/label", "zz.new/title"] {
        let found: Vec<_> = branch.claims().select(Selector::new().the(the.parse()?)).to_owned().perform(env).await?.try_collect().await?;
        for claim in found {
            facts.push(format!("{} {the} {:?}", claim.of, claim.is));
        }
    }
    let count = facts.len();
    facts.retain(|fact: &String| !fact.contains("name ") );
    facts.sort();
    let predicate: ConceptDescriptor = serde_json::from_value(json!({"with": {"loud": {"the": "zz.derived/loud", "as": "text:"}}}))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::<Any>::var("this"));
    terms.insert("loud".into(), Term::<Any>::var("loud"));
    let rows = branch.select(ConceptQuery { predicate, terms }).perform(env).try_vec().await;
    let derived = match rows {
        Ok(rows) => rows.len().to_string(),
        Err(error) => format!("ERROR {error}"),
    };
    let head = branch.revision().map(|head| format!("{}@{}", head.edition, head.origin()));
    Ok(json!({ "head": head, "facts": count, "special": facts, "derived rows": derived }))
}

#[tokio::test(flavor = "multi_thread")]
async fn step() -> Result<()> {
    let Ok(step) = std::env::var("STEP") else { return Ok(()) };
    let out = PathBuf::from(std::env::var("OUT")?);
    println!("{step}: this release mints level {}, reads up to {}", dialog_capability::identity::MINTS, dialog_capability::identity::READS_UP_TO);
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let vault = Location::at(out.join("vault").to_string_lossy().to_string());
    let (env, profile) = peer(&out, "device", 21).await.context("the peer does not open")?;
    let say = |what: &str, is: serde_json::Value| println!("{step}: {what}: {is}");

    if step == "make" {
        owned.did().credential().key("self").save(Credential::Signer(owned.credential().clone())).perform(&FileSystem::open(&vault).await?).await?;
        let chain = owned.access().claim(&owned).delegate(profile.did()).perform(&env).await?;
        profile.access().save(chain).perform(&env).await?;
        let host = Principal::did(&Ed25519Signer::import(&[9u8; 32]).await?);
        contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault.clone()))).name("origin").perform(&env).await?;
    }
    let space = profile.space("replica").open().perform(&env).await.context("the space does not open")?;
    let subject = Subject::from(space.did());
    if step == "make" {
        subject.clone().writer().branches().branch("main").create().perform(&env).await?;
    }
    let main = space.branch("main").open().perform(&env).await.context("main does not open")?;
    match step.as_str() {
        "make" => {
            let origin = contact("origin").connect().repository(Principal::did(&signer)).open().perform(&env).await?;
            let upstream = origin.branch("main").open().perform(&env).await?;
            main.set_upstream(upstream).perform(&env).await?;
            let name = json!({"with": {"name": {"the": "zz.user/name", "as": "text:"}}});
            let deduce: DeductiveRule = serde_json::from_value(json!({
                "deduce": {"with": {"loud": {"the": "zz.derived/loud", "as": "text:"}}},
                "when": [{"assert": name, "where": {"this": {"?": {"name": "this"}}, "name": {"?": {"name": "loud"}}}}]})).context("deductive")?;
            let induce: InductiveRule = serde_json::from_value(json!({
                "assert!": {"with": {"label": {"the": "zz.out/label", "as": "text:"}}},
                "when": [{"assert": name, "where": {"this": {"?": {"name": "this"}}, "name": {"?": {"name": "label"}}}}]})).context("inductive")?;
            main.transaction().assert(deduce).assert(induce).commit().publish().perform(&env).await?;
            main.refresh(&env).await?;
            for at in 0..40 {
                write(&main, &format!("user:{at}"), "zz.user/name", &format!("name {at}"), &env).await?;
            }
            // A person changes what the rule wrote.
            write(&main, "user:1", "zz.out/label", "mine", &env).await?;
            main.push().perform(&env).await?;
        }
        // Only what a mere open and read leave.
        "open" => {}
        "branch" => {
            let head = main.revision().context("a head")?;
            subject.clone().writer().branches().branch("moved").create().revision(head).perform(&env).await?;
            let moved = space.branch("moved").open().perform(&env).await?;
            let migrated = moved.migrate().perform(&env).await?;
            moved.refresh(&env).await?;
            println!("{step}: migrated: {migrated:?}");
            say("moved after migrate", read(&moved, &env).await?);
            write(&moved, "note:1", "zz.new/title", "converted", &env).await?;
            write(&moved, "user:2", "zz.user/name", "changed on moved", &env).await?;
            say("moved after writing", read(&moved, &env).await?);
            println!("{step}: push of moved: {:?}", moved.push().perform(&env).await.map(|pushed| pushed.is_some()).map_err(|error| error.to_string()));
        }
        "sync" => {
            let wrote = write(&main, "user:3", "zz.user/name", &std::env::var("SAY").unwrap_or("changed on main".into()), &env).await;
            println!("{step}: write on main: {:?}", wrote.map_err(|error| format!("{error:#}")));
            println!("{step}: push of main: {:?}", main.push().perform(&env).await.map(|pushed| pushed.is_some()).map_err(|error| error.to_string()));
            println!("{step}: pull of main: {:?}", main.pull(Download::MinimalRanges).perform(&env).await.map(|pulled| pulled.is_some()).map_err(|error| error.to_string()));
            main.refresh(&env).await?;
        }
        "delete" => {
            let moved = space.branch("moved").open().perform(&env).await?;
            subject.clone().voider().branches().branch("moved").delete(moved.revision()).perform(&env).await?;
        }
        // A branch made anew, under the deleted one's name or another, from the same head.
        "again" => {
            let name = std::env::var("NAME").unwrap_or("moved".into());
            let head = main.revision().context("a head")?;
            subject.clone().writer().branches().branch(name.as_str()).create().revision(head).perform(&env).await?;
            let moved = space.branch(name.as_str()).open().perform(&env).await?;
            moved.migrate().perform(&env).await?;
            moved.refresh(&env).await?;
            for at in 4..9 {
                write(&moved, &format!("user:{at}"), "zz.user/name", &format!("anew {at}"), &env).await?;
                let label: Vec<_> = moved.claims().select(Selector::new().the("zz.out/label".parse()?).of(format!("user:{at}").parse()?)).to_owned().perform(&env).await?.try_collect().await?;
                println!("{step} {name}: {:?}: the rule wrote {:?}", moved.revision().map(|head| head.edition), label.iter().map(|claim| claim.is.clone()).collect::<Vec<_>>());
            }
        }
        other => anyhow::bail!("no step {other}"),
    }
    match read(&main, &env).await {
        Ok(is) => say("main", is),
        Err(error) => println!("{step}: main: ERROR {error:#}"),
    }
    let branches = subject.clone().reader().branches().list().perform(&env).await;
    println!("{step}: branches: {:?}", branches.map(|all| all.iter().map(|branch| branch.name.clone()).collect::<Vec<_>>()).map_err(|error| error.to_string()));
    if step != "make" && std::env::var("ASIDE").is_ok() {
        // What else a release may do with the space, each by itself.
        let other = std::env::var("OTHER").unwrap_or("aside".into());
        println!("{step}: a branch {other}: {:?}", subject.clone().writer().branches().branch(other.as_str()).create().perform(&env).await.map_err(|error| error.to_string()));
        for name in ["moved", dialog_repository::REGISTRY] {
            match space.branch(name).open().perform(&env).await {
                Ok(branch) => println!("{step}: open {name}: at {:?}", branch.revision().map(|head| head.edition)),
                Err(error) => println!("{step}: open {name}: ERROR {error}"),
            }
        }
    }
    Ok(())
}
