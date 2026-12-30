//! The round trips of a device of 0.5.0 whose application replaced its whole
//! library on another device: its migration and first saves, or on integration,
//! which has no migration, its first saves, with or without `upgrade_rules`.
//! Lines marked NEW are for a checkout with #2156, OLD for one without: take the
//! other ones out. `Branch::zz_mark` is in `replace_trips.patch`.
//!
//!     SPACES=<spaces 0.5.0 wrote, by number of rules> cargo test \
//!         -p dialog-remote-fs --test replace_trips -- --nocapture
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use std::path::{Path, PathBuf};

use anyhow::Result;
use dialog_capability::{Provider, Subject};
use dialog_corpus::{FetchBudget, Selector, Speculation, Changes, Cardinality, Update as _, Value};
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::storage::{Directory, Location};
use dialog_peer::{Peer, Session};
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_query::rule::canonical::Label;
use futures_util::TryStreamExt as _;
use serde_json::json;
use dialog_peer::helpers::{onboard, test_grant, test_state, test_system};
use dialog_remote_fs::{FsAddress, simulation, simulation::longest_chain};
use dialog_repository::{Branch, Revision, Download, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::Principal;

macro_rules! counted {
    ($said:ident, $name:literal, $work:expr) => {{
        simulation::reset_tally();
        let done = $work;
        let gets = simulation::tally().total().0;
        let end = match &done { Ok(_) => String::new(), Err(error) => format!(" ERROR {}", format!("{error:?}").chars().take(60).collect::<String>()) };
        $said.push(format!("{} {} trips/{gets} requests{end}", $name, longest_chain()));
        done.ok()
    }};
}

fn note(is: &str) -> Changes {
    let mut batch = Changes::new();
    batch.associate("plain/note".parse().unwrap(), "id:mine".parse().unwrap(), Value::String(is.into()), Cardinality::One);
    batch
}

type Env = Peer<NativeSpace, Session>;

async fn device(out: &Path, ahead: bool) -> Result<(tempfile::TempDir, Env, Branch)> {
    let home = tempfile::tempdir()?;
    let signer = Ed25519Signer::import(&[7u8; 32]).await?;
    let owned: Repository<SignerCredential> = SignerCredential::from(signer.clone()).into();
    let base = Directory::At(home.path().to_string_lossy().into_owned());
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
    onboard(&peer).await?;
    let session = peer.session(b"test").space(peer.state()).allow(Subject::any()).await?;
    let chain = owned.access().claim(&owned).delegate(peer.did()).perform(&session).await?;
    peer.access().save(chain).perform(&session).await?;
    let host = Principal::did(&Ed25519Signer::import(&[9u8; 32]).await?);
    let vault = Location::at(out.join("vault").to_string_lossy().to_string());
    contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault))).name("origin").perform(&session).await?;
    let mine = peer.space("replica").open().perform(&session).await?;
    let branch = mine.branch("main").open().perform(&session).await?;
    let origin = contact("origin").connect().repository(Principal::did(&signer)).open().perform(&session).await?;
    let upstream = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(upstream).perform(&session).await?;
    if !ahead {
        Provider::<Speculation>::execute(&session, ()).await.set_budget(FetchBudget::ZERO);
    }
    branch.pull(Download::MinimalRanges).perform(&session).await?;
    branch.refresh(&session).await?;
    Ok((home, session, branch))
}

fn fact(the: &str, is: &str) -> Changes {
    let mut batch = Changes::new();
    batch.associate(the.parse().unwrap(), "id:one".parse().unwrap(), Value::String(is.into()), Cardinality::One);
    batch
}

fn writer(reads: &str, writes: &[String]) -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let (mut with, mut when) = (serde_json::Map::new(), Vec::new());
    for (at, the) in writes.iter().enumerate() {
        let name = format!("out{at}");
        with.insert(name.clone(), json!({ "the": the, "as": "text:" }));
        when.push(json!({
            "assert": { "the": { "symbol:": reads }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var(&name) }
        }));
    }
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": with }, "when": when,
        "unless": [{ "assert": { "with": { "held": { "the": writes.last(), "as": "text:" } } }, "where": { "this": var("this") } }]
    }))?;
    Ok(rule.labeled(Label { trigger: Some(reads.into()) })?)
}

/// Replaces the library on one device and pushes. Returns the head 0.5.0 wrote.
async fn replace(out: &Path, rules: usize, whole: bool) -> Result<Revision> {
    let (_home, env, branch) = device(out, true).await?;
    let ran = branch.revision().unwrap();
    let begun = branch.migration().perform(&env).await?.unwrap(); //NEW
    let mut batch = begun.batch; //NEW
    if whole { //NEW
        let mut transaction = batch.transaction(); //NEW
        for rule in begun.rules { transaction = transaction.retract(rule); } //NEW
        batch = transaction.commit().perform(&env).await?; //NEW
    } //NEW
    branch.upgrade_rules().perform(&env).await?; //OLD
    branch.refresh(&env).await?; //OLD
    if whole {
        let mut transaction = branch.transaction(); //OLD
        let of = Selector::new().the("dialog.rule/source".parse()?); //OLD
        let stored: Vec<_> = branch.claims().select(of).to_owned().perform(&env).await?.try_collect().await?; //OLD
        let mut gone = 0; //OLD
        for held in stored { //OLD
            let Value::Bytes(body) = &held.is else { continue }; //OLD
            if let Ok(rule) = InductiveRule::decode(body) { transaction = transaction.retract(rule); gone += 1; } //OLD
            else if let Ok(rule) = DeductiveRule::decode(body) { transaction = transaction.retract(rule); gone += 1; } //OLD
        } //OLD
        assert_eq!(gone, rules); //OLD
        transaction.commit().publish().perform(&env).await?; //OLD
        branch.refresh(&env).await?; //OLD
        let mut transaction = batch.transaction(); //NEW
        let mut transaction = branch.transaction(); //OLD
        for at in (1..rules).step_by(2) {
            transaction = transaction.assert(writer(&format!("app.in/r{at}"), &[format!("app.out/r{at}"), format!("app.more/r{at}")])?);
        }
        batch = transaction.commit().perform(&env).await?; //NEW
        transaction.commit().publish().perform(&env).await?; //OLD
    }
    batch.migrate().perform(&env).await?; //NEW
    branch.refresh(&env).await?;
    branch.push().perform(&env).await?;
    Ok(ran)
}

async fn holds(branch: &Branch, env: &Env, the: &str) -> Result<Vec<Value>> {
    let of = Selector::new().of("id:one".parse()?).the(the.parse()?);
    let facts: Vec<_> = branch.claims().select(of).to_owned().perform(env).await?.try_collect().await?;
    Ok(facts.into_iter().map(|fact: dialog_corpus::Fact| fact.is).collect())
}

#[tokio::test(start_paused = true)]
async fn replaced() -> Result<()> {
    let Ok(spaces) = std::env::var("SPACES") else { return Ok(()) };
    simulation::configure(None);
    simulation::lockstep(true);
    for space in spaces.split(',') {
        let space = PathBuf::from(space);
        let rules: usize = space.file_name().unwrap().to_string_lossy().parse()?;
        for whole in [false, true] {
            let shared = tempfile::tempdir()?;
            copy(&space.join("vault"), &shared.path().join("vault"))?;
            let ran = replace(shared.path(), rules, whole).await?;
            for ahead in [false, true] {
                let ways = ["migrate"]; //NEW
                let ways = ["save", "upgrade"]; //OLD
                for way in ways {
                    let (_home, env, branch) = device(shared.path(), ahead).await?;
                    branch.zz_mark(ran.clone(), &env).await?;
                    let mut said = Vec::new();
                    counted!(said, "migrate", branch.migrate().perform(&env).await); //NEW
                    if way == "upgrade" { counted!(said, "upgrade", branch.upgrade_rules().perform(&env).await); } //OLD
                    branch.refresh(&env).await?;
                    counted!(said, "save a note", branch.transaction().integrate(note("mine")).commit().publish().perform(&env).await);
                    branch.refresh(&env).await?;
                    let last = rules - 1;
                    let wakes = fact(&format!("app.in/r{last}"), "b");
                    counted!(said, "save a fact an effect reads", branch.transaction().integrate(wakes).commit().publish().perform(&env).await);
                    branch.refresh(&env).await?;
                    let (one, more, end) = (holds(&branch, &env, "app.out/r1").await?, holds(&branch, &env, "app.more/r1").await?, holds(&branch, &env, &format!("app.more/r{last}")).await?);
                    println!("REPLACE {rules} rules, {} library, reads ahead {ahead}, {way}: {}; r1 {one:?} {more:?}, r{last} {end:?}", if whole { "another" } else { "the same" }, said.join("; "));
                }
            }
        }
    }
    Ok(())
}

/// Copies the shared directory, so that a push does not change it.
fn copy(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let into = to.join(entry.file_name());
        if entry.file_type()?.is_dir() { copy(&entry.path(), &into)? } else { std::fs::copy(entry.path(), into)?; }
    }
    Ok(())
}

