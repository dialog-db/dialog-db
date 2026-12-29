//! An `unless` that reads in the layer each row was read in drops the
//! same rows whether each row is checked by a read of its own or, over
//! many, all of them by one read (#1437). That one read was asked in no
//! layer, so a value two layers hold came back in one of them, and the
//! row of the other was kept.
//!
//! The rule that reads in whichever layer, and names none, is one no
//! definition says: it is laid over the read, and no branch holds it. Each
//! runs on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptQuery, DeductiveRule, Parameters, Term, the};
use serde_json::{Value as Json, json};

use super::unsaid::assert_never_held;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{memory_layer, session_layer};

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A field reading the text `the`, in `layer`.
fn field(the: &str, layer: Json) -> Json {
    json!({ "the": the, "as": "Text", "cardinality": "many", "in": layer })
}

/// The layers each of the first three documents is answered in,
/// `<document> <layer>`, where `the` is not "dark" there, of `count` marks:
/// each document is marked in memory and in the session. In turn, a
/// document is dark in both, in the session alone, or in neither.
async fn not_dark<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    the: &str,
    count: usize,
) -> Result<BTreeSet<String>> {
    let branch = test_repo(operator, peer)
        .await
        .branch("main")
        .open()
        .perform(operator)
        .await?;
    // A shade is a tag, whichever layer the tag is read in.
    let shade: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "tag": { "the": "doc/shade", "as": "Text", "cardinality": "many" }
        } },
        "when": [{
            "assert": { "with": { "tag": field("doc/tag", variable("somewhere")) } },
            "where": { "this": variable("this"), "tag": variable("tag") }
        }]
    }))?;
    let shade = shade.compile_unstored()?;
    assert_never_held(&branch, operator, &shade).await?;
    let answer = json!({ "with": {
        "on": { "the": "doc/on", "as": "Entity", "cardinality": "many" }
    } });
    let rule: DeductiveRule = serde_json::from_value(json!({
        "deduce": answer.clone(),
        "when": [{
            "assert": { "with": { "mark": field("doc/mark", variable("at")) } },
            "where": { "this": variable("this"), "at": variable("on") }
        }],
        "unless": [{
            "assert": { "with": { "tag": field(the, variable("at")) } },
            "where": { "this": variable("this"), "tag": "dark", "at": variable("on") }
        }]
    }))?;
    branch
        .transact(|transaction| {
            let staged = transaction.assert(rule.clone());
            async move { Ok::<_, crate::CommitError>(staged) }
        })
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;

    let stack = branch.stack().perform(operator).await?;
    let (memory, session) = (memory_layer(), session_layer());
    for at in 0..count.div_ceil(2) {
        let document: Entity = format!("doc:{at}").parse()?;
        for layer in [&memory, &session].into_iter().take(count - at * 2) {
            let mark = the!("doc/mark").of(document.clone()).is("m".to_string());
            stack
                .assert(mark.at(layer.clone()))
                .perform(operator)
                .await?;
        }
        let dark: &[&Entity] = match at % 3 {
            0 => &[&memory, &session],
            1 => &[&session],
            _ => &[],
        };
        for layer in dark {
            let tag = the!("doc/tag").of(document.clone()).is("dark".to_string());
            stack
                .assert(tag.at((*layer).clone()))
                .perform(operator)
                .await?;
        }
    }

    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("on".into(), Term::var("on"));
    let rows = stack
        .query()
        .with(&shade)
        .select(ConceptQuery {
            predicate: serde_json::from_value(answer)?,
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    let mut answered = BTreeSet::new();
    for row in rows {
        let bound = |name: &str| match row.source().value_of(name) {
            Some(Value::Entity(entity)) => entity.to_string(),
            other => panic!("{name} is bound to {other:?}"),
        };
        let (document, layer) = (bound("this"), bound("on"));
        if ["doc:0", "doc:1", "doc:2"].contains(&document.as_str()) {
            answered.insert(format!("{document} {layer}"));
        }
    }
    Ok(answered)
}

/// The layers in which a stored tag is not "dark".
const STORED: [&str; 3] = ["doc:1 memory:", "doc:2 memory:", "doc:2 session:"];

/// A deduced shade is in memory, whichever layer the tag it is deduced
/// from is in, so one read in the layer of the row hides the row in memory
/// of each document dark anywhere.
const DEDUCED: [&str; 4] = [
    "doc:0 session:",
    "doc:1 session:",
    "doc:2 memory:",
    "doc:2 session:",
];

async fn drops_alike<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    // 15 marks are checked one by one, 16 and more by one read.
    for count in [6, 15, 16, 17, 60] {
        for (the, kept) in [("doc/tag", &STORED[..]), ("doc/shade", &DEDUCED[..])] {
            assert_eq!(
                not_dark(operator, peer, the, count).await?,
                kept.iter().map(|row| row.to_string()).collect(),
                "{the} of {count} marks"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_drops_the_same_rows_of_few_and_of_many() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    drops_alike(&operator, &peer).await
}

/// The filesystem provider is native: on the web
/// `it_drops_the_same_rows_of_few_and_of_many` covers the same reads.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_drops_the_same_rows_of_few_and_of_many_on_disk() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, peer) = filesystem_session_with_peer(root.path()).await?;
    drops_alike(&operator, &peer).await
}
