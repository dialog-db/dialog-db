//! A rule concluding a field its body always leaves absent: `?v` read as a
//! natural and as a boolean, each where it may be missing, is there in no
//! row. It concludes its other fields and nothing for that one, and a read of
//! either relation answers (#1869), whoever wrote the rule.
//!
//! So does a rule concluding a field no premise names, which releases to 0.5
//! take and answer.
//!
//! A rule concluding a number its relation does not hold is no such rule: no
//! read of the relation can be made of it. It is refused as it compiles and as
//! it is committed, and one a peer wrote is set aside, with why, and fails no
//! read.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::rule::body::WRITES_FORMAT;
use dialog_query::{DeductiveRule, Parameters, Term, TypeError};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, RuleError};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What a read of `attribute`, of type `kind`, answers on `branch`: each
/// subject and value, sorted.
async fn answers<S: PeerSpace>(
    branch: &Branch,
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

/// The title into `?text`, with `the` as `kind` into `named` beside it, which
/// may be missing.
fn titled(the: &str, kind: &str, named: &str) -> Json {
    json!({
        "assert": { "with": {
            "title": { "the": "doc/title", "as": "text:" },
            "v": { "the": the, "as": kind, "optional": true }
        } },
        "where": {
            "this": { "?": { "name": "this" } },
            "title": { "?": { "name": "text" } },
            "v": { "?": { "name": named } }
        }
    })
}

/// Each `when` that leaves `?v` absent in every row: read as two
/// types where either may be missing, and named by no premise.
fn leaving_absent() -> Vec<Vec<Json>> {
    let apart = |count: &str| {
        let count = titled("doc/count", count, "v");
        vec![count, titled("doc/done", "boolean:", "v")]
    };
    vec![
        apart("natural:"),
        apart("natural:8"),
        vec![titled("doc/count", "natural:", "other")],
    ]
}

async fn absent_field_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    when: Vec<Json>,
) -> Result<()> {
    let rule: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": {
            "text": { "the": "out/text", "as": "text:" },
            "v": { "the": "out/v", "as": "text:", "optional": true }
        } },
        "when": when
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
    for when in leaving_absent() {
        let (session, peer) = test_session_with_peer().await;
        absent_field_scenario(&session, &peer, when).await?;
    }
    Ok(())
}

/// A browser has no filesystem: `it_reads_beside_a_field_always_absent_on_a_volatile_branch`
/// runs the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_beside_a_field_always_absent_on_a_filesystem_branch() -> Result<()> {
    for when in leaving_absent() {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        absent_field_scenario(&session, &peer, when).await?;
    }
    Ok(())
}

async fn misfit_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let titled = json!([{
        "assert": { "with": { "text": { "the": "doc/title", "as": "text:" } } },
        "where": { "this": { "?": { "name": "this" } }, "text": { "?": { "name": "text" } } }
    }]);
    let text = |the: &str| json!({ "the": the, "as": "text:" });
    let var = |name: &str| json!({ "?": { "name": name } });
    let misfit = json!({
        "deduce": [
            { "attribute": text("out/text"), "of": var("this"), "is": var("text") },
            { "attribute": { "the": "out/v", "as": "natural:" }, "of": var("this"), "is": -4 }
        ],
        "when": titled
    });
    let descriptor: DeduceDescriptor = serde_json::from_value(misfit.clone())?;
    let refused = descriptor.compile();
    assert!(
        matches!(&refused, Err(TypeError::TypeInference { reason }) if reason.contains("-4")),
        "{refused:?}"
    );

    // Its body as a writer that does not refuse it stores it.
    let rule: Entity = "rule:misfit".parse()?;
    let mut changes = Changes::new();
    let body = serde_ipld_dagcbor::to_vec(&json!({ "format": WRITES_FORMAT, "rule": misfit }))?;
    let mut fact = |the: &str, is: Value| -> Result<()> {
        changes.associate(the.parse()?, rule.clone(), is, Cardinality::Many);
        Ok(())
    };
    fact("dialog.rule/source", Value::Bytes(body))?;
    for on in ["on:out/text", "on:out/v"] {
        fact("dialog.rule/derives", Value::Entity(on.parse()?))?;
    }

    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let title = dialog_query::the!("doc/title")
        .of("doc:1".parse::<Entity>()?)
        .is("hello".to_owned());
    let mut transaction = local.transaction().assert(title);
    for the in ["out/text", "out/v"] {
        let beside: DeductiveRule = serde_json::from_value(json!({
            "deduce": { "with": { "text": text(the) } },
            "when": titled
        }))?;
        transaction = transaction.assert(beside);
    }
    transaction.commit().publish().perform(session).await?;

    let before = local.revision();
    let refused = local
        .transaction()
        .assert(changes.clone())
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { rule: said, reason: RuleError::IllTyped { .. } })
                if *said == rule
        ),
        "{refused:?}"
    );
    let local = repo.branch("main").open().perform(session).await?;
    assert_eq!(local.revision(), before, "a refused commit writes nothing");

    let remote = repo.branch("remote").open().perform(session).await?;
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let local = repo.branch("main").open().perform(session).await?;
    for the in ["out/text", "out/v", "doc/title"] {
        assert_eq!(
            answers(&local, session, the, "text:").await?,
            vec![("doc:1".parse()?, Value::String("hello".into()))],
            "{the}, by the rule beside it or as written"
        );
    }
    let said = answers(&local, session, "dialog.rule/error", "text:").await?;
    assert!(
        matches!(
            said.as_slice(),
            [(of, Value::String(why))] if *of == rule && why.starts_with("ill-typed")
        ),
        "{said:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_rule_of_a_number_its_relation_does_not_hold_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    misfit_scenario(&session, &peer).await
}

/// A browser has no filesystem: `it_sets_aside_a_rule_of_a_number_its_relation_does_not_hold_on_a_volatile_branch`
/// runs the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_rule_of_a_number_its_relation_does_not_hold_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    misfit_scenario(&session, &peer).await
}
