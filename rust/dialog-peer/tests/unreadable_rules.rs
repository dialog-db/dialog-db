//! A rule another replica stored that this one cannot use stops no read: it
//! concludes nothing, and every other rule and fact of what it concludes
//! answers, live and asked anew, before and after the store is opened again.
#![cfg(all(feature = "helpers", not(target_arch = "wasm32")))]
#![allow(deprecated)]

use anyhow::Result;
use dialog_capability::Subject;
use dialog_corpus::{Change, Changes, Statement, Update, Value};
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{open_peer, test_owned};
use dialog_peer::{Peer, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::error::TypeError;
use dialog_query::rule::deductive::descriptor::DeductiveRuleDescriptor;
use dialog_query::*;
use dialog_repository::{Branch, Download, RepositoryExt as _};
use dialog_storage::provider::storage::{NativeSpace, Storage};
use serde_json::{Value as Json, json};

type Device = Peer<NativeSpace, Session>;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read_of(the: &str) -> Json {
    json!({
        "assert": { "with": { "v": { "the": the, "as": "integer:" } } },
        "where": { "this": var("this"), "v": var("v") }
    })
}

/// A rule concluding `o/r` from `when`.
fn concluding(when: Vec<Json>) -> Result<DeductiveRuleDescriptor> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "v": { "the": "o/r", "as": "integer:" } } },
        "when": when
    }))?)
}

/// The facts a peer stores a rule concluding `o/r` as, its body `bytes`.
fn stored(bytes: Vec<u8>) -> Result<Changes> {
    let model = concluding(vec![read_of("x/other")])?.compile()?;
    let entity: Entity = "rule:of-another-release".parse()?;
    let mut genuine = Changes::new();
    model.clone().assert(&mut genuine);
    let mut made = Changes::new();
    for (of, the, change) in genuine.iter() {
        let Change::Assert(value, pick) = change else {
            continue;
        };
        let value = match the.as_str() {
            "dialog.rule/source" => Value::Bytes(bytes.clone()),
            _ => value.clone(),
        };
        let of = match *of == model.this() {
            true => entity.clone(),
            false => of.clone(),
        };
        made.associate(the.clone(), of, value, pick.clone());
    }
    Ok(made)
}

fn query() -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("v".into(), Term::var("v"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "v": { "the": "o/r", "as": "integer:" } } }),
        )?,
        terms,
    })
}

async fn rows(branch: &Branch, device: &Device) -> Result<usize> {
    let session = branch.query();
    let found = session.select(query()?).perform(device).try_vec();
    Ok(found.await?.len())
}

async fn open(at: &Location) -> Result<(Device, Peer<NativeSpace>)> {
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer(storage, at.clone()).await?;
    let session = peer.session(b"test").space(peer.state());
    Ok((session.allow(Subject::any()).await?, peer))
}

/// `o/r` holds a fact and what a sound rule concludes from `x/n`, and a peer
/// adds a rule whose body is `bytes`.
async fn stops_no_read(bytes: Vec<u8>) -> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = Directory::At(root.path().to_string_lossy().into_owned());
    let at = Location::new(directory, "home");
    {
        let (device, peer) = open(&at).await?;
        let repo = peer.space("repo").open().perform(&device).await?;
        let main = repo.branch("main").open().perform(&device).await?;
        main.transaction()
            .assert(the!("o/r").of("e:1".parse::<Entity>()?).is(9i128))
            .assert(the!("x/n").of("e:2".parse::<Entity>()?).is(3i128))
            .assert(concluding(vec![read_of("x/n")])?.compile()?)
            .commit()
            .publish()
            .perform(&device)
            .await?;
        let mut live = main.subscribe(query()?);
        let first = live.poll(&device).await?.expect("the first answer");
        assert_eq!(first.asserted.len(), 2);

        let theirs = repo.branch("peer").open().perform(&device).await?;
        theirs.set_upstream(&main).perform(&device).await?;
        theirs
            .pull(Download::MinimalRanges)
            .perform(&device)
            .await?;
        theirs
            .transaction()
            .assert(stored(bytes)?)
            .commit()
            .publish()
            .perform(&device)
            .await?;
        main.set_upstream(&theirs).perform(&device).await?;
        main.pull(Download::MinimalRanges).perform(&device).await?;

        assert_eq!(rows(&main, &device).await?, 2, "asked anew");
        if let Some(delta) = live.poll(&device).await? {
            assert_eq!((delta.asserted.len(), delta.retracted.len()), (0, 0));
        }
        main.transaction()
            .assert(the!("x/n").of("e:3".parse::<Entity>()?).is(8i128))
            .commit()
            .publish()
            .perform(&device)
            .await?;
        let next = live.poll(&device).await?.expect("the commit is answered");
        assert_eq!((next.asserted.len(), next.retracted.len()), (1, 0));
    }
    let (device, peer) = open(&at).await?;
    let repo = peer.space("repo").open().perform(&device).await?;
    let main = repo.branch("main").open().perform(&device).await?;
    assert_eq!(rows(&main, &device).await?, 3, "opened again");
    let said = main.upgrade_rules().perform(&device).await?;
    assert_eq!(said.undecodable.len(), 1, "the rule is listed");
    assert_eq!(rows(&main, &device).await?, 3);
    Ok(())
}

#[tokio::test]
async fn it_reads_beside_a_rule_that_does_not_decode() -> Result<()> {
    stops_no_read(vec![0xa1, 0x61, 0x78, 0x01]).await
}

/// `?v > _` compiled in 0.5.0, and failed every read as it was evaluated.
#[tokio::test]
async fn it_reads_beside_a_rule_that_compares_a_blank() -> Result<()> {
    let blank = || json!({ "?": {} });
    for (constraint, terms, slot) in [
        ("<", json!({ "of": var("v"), "with": blank() }), "with"),
        ("<=", json!({ "of": blank(), "with": var("v") }), "of"),
        (">", json!({ "of": blank(), "with": blank() }), "of"),
        (">=", json!({ "of": var("v"), "with": blank() }), "with"),
        ("==", json!({ "this": blank(), "is": blank() }), "this"),
        ("starts-with", json!({ "of": blank(), "prefix": "a" }), "of"),
        (
            "coalesce",
            json!({ "source": blank(), "fallback": { "integer:": 3 }, "is": blank() }),
            "source",
        ),
    ] {
        let premise = json!({ "assert": constraint, "where": terms });
        let body = concluding(vec![read_of("x/n"), premise])?;
        let refused = body.clone().compile();
        assert!(
            matches!(&refused, Err(TypeError::BlankRequirement { binding }) if binding == slot),
            "{constraint}: {refused:?}"
        );
        stops_no_read(serde_ipld_dagcbor::to_vec(&body)?).await?;
    }
    Ok(())
}
