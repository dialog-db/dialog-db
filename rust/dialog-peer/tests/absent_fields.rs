//! A rule another replica stored, one of whose fields its body leaves absent
//! in every row, stops no read: it concludes its other fields, and every other
//! rule and fact answers, live and asked anew, before and after the store is
//! opened again.
#![cfg(all(feature = "helpers", not(target_arch = "wasm32")))]
#![allow(deprecated)]

use anyhow::Result;
use dialog_capability::Subject;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{open_peer, test_owned};
use dialog_peer::{Peer, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::rule::deductive::descriptor::DeductiveRuleDescriptor;
use dialog_query::*;
use dialog_repository::{Branch, Download, RepositoryExt as _};
use dialog_storage::provider::storage::{NativeSpace, Storage};
use serde_json::{Value as Json, json};

type Device = Peer<NativeSpace, Session>;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The title, with `the` read as `kind` into `?v` where it is there.
fn titled(the: &str, kind: &str) -> Json {
    json!({
        "assert": { "with": {
            "title": { "the": "doc/title", "as": "text:" },
            "v": { "the": the, "as": kind, "optional": true }
        } },
        "where": { "this": var("this"), "title": var("text"), "v": var("v") }
    })
}

fn compiled(rule: Json) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(rule)?;
    Ok(descriptor.compile()?)
}

fn query(the: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("v".into(), Term::var("v"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "v": { "the": the, "as": "text:" } } }),
        )?,
        terms,
    })
}

/// How many rows a read of `out/text` and one of `out/v` answer.
async fn rows(branch: &Branch, device: &Device) -> Result<(usize, usize)> {
    let mut found = [0, 0];
    for (rows, the) in found.iter_mut().zip(["out/text", "out/v"]) {
        let session = branch.query();
        let read = session.select(query(the)?).perform(device).try_vec();
        *rows = read.await?.len();
    }
    Ok((found[0], found[1]))
}

async fn open(at: &Location) -> Result<(Device, Peer<NativeSpace>)> {
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let peer = open_peer(storage, at.clone()).await?;
    let session = peer.session(b"test").space(peer.state());
    Ok((session.allow(Subject::any()).await?, peer))
}

/// `out/v` holds what a sound rule concludes from the title, and a peer adds a
/// rule concluding `out/text` and, where `?v` is there, `out/v`: `?v` is read
/// as a `count` and as a boolean, so it is there in no row.
async fn stops_no_read(count: &str) -> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = Directory::At(root.path().to_string_lossy().into_owned());
    let at = Location::new(directory, "home");
    {
        let (device, peer) = open(&at).await?;
        let repo = peer.space("repo").open().perform(&device).await?;
        let main = repo.branch("main").open().perform(&device).await?;
        let sound = compiled(json!({
            "deduce": { "with": { "v": { "the": "out/v", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "v": { "the": "doc/title", "as": "text:" } } },
                "where": { "this": var("this"), "v": var("v") }
            }]
        }))?;
        let title = |of: &str| anyhow::Ok(the!("doc/title").of(of.parse::<Entity>()?));
        main.transaction()
            .assert(title("doc:1")?.is("hello".to_string()))
            .assert(sound)
            .commit()
            .publish()
            .perform(&device)
            .await?;
        assert_eq!(rows(&main, &device).await?, (0, 1));
        let mut live = main.subscribe(query("out/v")?);
        let first = live.poll(&device).await?.expect("the first answer");
        assert_eq!(first.asserted.len(), 1);

        let theirs = repo.branch("peer").open().perform(&device).await?;
        theirs.set_upstream(&main).perform(&device).await?;
        theirs
            .pull(Download::MinimalRanges)
            .perform(&device)
            .await?;
        let absent = compiled(json!({
            "deduce": { "with": {
                "text": { "the": "out/text", "as": "text:" },
                "v": { "the": "out/v", "as": "text:", "optional": true }
            } },
            "when": [titled("doc/count", count), titled("doc/done", "boolean:")]
        }))?;
        theirs
            .transaction()
            .assert(absent)
            .commit()
            .publish()
            .perform(&device)
            .await?;
        main.set_upstream(&theirs).perform(&device).await?;
        main.pull(Download::MinimalRanges).perform(&device).await?;

        assert_eq!(rows(&main, &device).await?, (1, 1), "asked anew");
        if let Some(delta) = live.poll(&device).await? {
            assert_eq!((delta.asserted.len(), delta.retracted.len()), (0, 0));
        }
        main.transaction()
            .assert(title("doc:2")?.is("again".to_string()))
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
    assert_eq!(rows(&main, &device).await?, (2, 2), "opened again");
    Ok(())
}

#[tokio::test]
async fn it_reads_beside_a_rule_of_a_field_that_is_always_absent() -> Result<()> {
    for count in ["natural:", "natural:8"] {
        stops_no_read(count).await?;
    }
    Ok(())
}
