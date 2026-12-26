//! A rule concluding a field its body always leaves absent: `?v` read as a
//! natural and as a boolean, each where it may be missing, is there in no
//! row. It concludes its other fields and nothing for that one, and a read of
//! either relation answers (#1869), whoever wrote the rule.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::{DeductiveRule, Parameters, Term};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What a read of `attribute`, of type `kind`, answers on `branch`: each
/// subject and value, sorted.
async fn answers<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    attribute: &str,
    kind: &str,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let mut found: Vec<(Entity, Value)> = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "is": { "the": attribute, "as": kind, "cardinality": "many" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("is")?.clone())))
        .collect();
    found.sort_by_key(|(of, _)| of.to_string());
    Ok(found)
}

async fn absent_field_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    // The title, with a field beside it that may be missing.
    let read = |the: &str, kind: &str| {
        json!({
            "assert": { "with": {
                "title": { "the": "doc/title", "as": "text:" },
                "v": { "the": the, "as": kind, "optional": true }
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "text" } },
                "v": { "?": { "name": "v" } }
            }
        })
    };
    let rule: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": {
            "text": { "the": "out/text", "as": "text:" },
            "v": { "the": "out/v", "as": "text:", "optional": true }
        } },
        "when": [read("doc/count", "natural:"), read("doc/done", "boolean:")]
    }))?;
    let beside: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "is": { "the": "out/v", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "is": { "the": "doc/title", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "is": { "?": { "name": "is" } } }
        }]
    }))?;

    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let written = dialog_query::the!("out/v")
        .of("doc:2".parse::<Entity>()?)
        .is("written".to_owned());
    let title = dialog_query::the!("doc/title")
        .of("doc:1".parse::<Entity>()?)
        .is("hello".to_owned());
    local
        .transaction()
        .assert(title)
        .assert(written)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&rule).assert(&mut changes);
    (&beside).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;

    let local = repo.branch("main").open().perform(session).await?;
    let row = |of: &str, is: &str| anyhow::Ok((of.parse::<Entity>()?, Value::String(is.into())));
    assert_eq!(
        answers(&local, session, "out/text", "text:").await?,
        vec![row("doc:1", "hello")?],
        "the rule concludes its other field"
    );
    assert_eq!(
        answers(&local, session, "out/v", "text:").await?,
        vec![row("doc:1", "hello")?, row("doc:2", "written")?],
        "the rule beside it answers, and the fact written there is read"
    );
    // The rule is sound, and is not set aside.
    for (diagnostic, kind) in [
        ("dialog.rule/invalid", "text:"),
        ("dialog.rule/error", "text:"),
        ("dialog.rule/quarantined", "entity:"),
    ] {
        assert_eq!(
            answers(&local, session, diagnostic, kind).await?,
            Vec::new(),
            "{diagnostic}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_beside_a_field_always_absent_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    absent_field_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_beside_a_field_always_absent_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    absent_field_scenario(&session, &peer).await
}
