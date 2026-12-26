//! A rule's write under cardinality one is what the cell reads as, where
//! replicas wrote it side by side and it holds the value already.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Statement, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::{ConceptQuery, InductiveRule, Parameters, Term, the};
use serde_json::json;

use crate::Download;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::repository::branch::Branch;

/// `out/label` of whoever is named is the name.
fn labels() -> Result<InductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "name": { "the": "user/name", "as": "text:" } } },
            "where": { "this": var("this"), "name": var("label") }
        }]
    }))?)
}

async fn writes<S: PeerSpace, W: Statement + 'static>(
    branch: &Branch,
    session: &Peer<S, Session>,
    what: W,
) -> Result<()> {
    let write = branch.transaction().assert(what);
    write.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

async fn pulls<S: PeerSpace>(
    session: &Peer<S, Session>,
    from: &Branch,
    into: &Branch,
) -> Result<()> {
    let pull = into.pull(Download::MinimalRanges).from(from);
    pull.perform(session).await?;
    into.refresh(session).await?;
    Ok(())
}

async fn label<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<Value>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::constant("id:x".parse::<Entity>()?));
    terms.insert("label".into(), Term::var("label"));
    let predicate = serde_json::from_value(json!({
        "with": { "label": { "the": "out/label", "as": "text:" } }
    }))?;
    let query = ConceptQuery { predicate, terms };
    let answers = branch.query();
    let rows = answers.select(query).perform(session).try_vec().await?;
    let labels = rows.iter().filter_map(|row| row.source().value_of("label"));
    Ok(labels.cloned().collect())
}

async fn rivals_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let thing: Entity = "id:x".parse()?;
    for says in ["a", "b", "c", "new"] {
        let repo = test_repo(session, peer).await;
        let mut replicas = Vec::new();
        for name in ["one", "two", "three", "last"] {
            replicas.push(repo.branch(name).open().perform(session).await?);
        }
        let main = &replicas[0];
        writes(main, session, labels()?).await?;
        for other in &replicas[1..3] {
            pulls(session, main, other).await?;
        }
        for (replica, is) in replicas.iter().zip(["a", "b", "c"]) {
            let label = the!("out/label").of(thing.clone()).is(is.to_string());
            writes(replica, session, label).await?;
        }
        for other in &replicas[1..3] {
            pulls(session, other, main).await?;
        }
        let name = the!("user/name").of(thing.clone()).is(says.to_string());
        writes(main, session, name).await?;
        let said = [Value::String(says.into())];
        assert_eq!(label(main, session).await?, said, "as it fires");
        let note = the!("plain/note").of(thing.clone()).is("n".to_string());
        writes(main, session, note).await?;
        assert_eq!(label(main, session).await?, said, "a commit later");
        pulls(session, main, &replicas[3]).await?;
        assert_eq!(label(&replicas[3], session).await?, said, "on a peer");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_what_a_rule_wrote_beside_rivals_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(rivals_scenario(&session, &peer)).await
}

/// The filesystem provider is native only: the volatile test above covers the
/// web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_what_a_rule_wrote_beside_rivals_on_a_filesystem_branch() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(directory.path()).await?;
    Box::pin(rivals_scenario(&session, &peer)).await
}
