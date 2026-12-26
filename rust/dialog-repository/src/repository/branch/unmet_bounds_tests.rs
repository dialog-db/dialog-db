//! A rule whose comparisons leave a variable no value (#1813), as a peer
//! writes it. Typing this one never ended, so a replica that pulled it hung.
//! It concludes nothing, and a branch that holds it opens, reads, commits and
//! syncs, and answers every other rule and fact as before. Run on the
//! volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Value;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Parameters, Relation, Term, TypeError,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Download};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `the` of `?this` is each `?a` equal to its `note/size` `?b`, a natural,
/// where `?a` is less than 4 and `?b` at most `bound`.
fn small(the: &str, bound: i64) -> Result<DeductiveRuleDescriptor> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "a": { "the": the, "cardinality": "many" } } },
        "when": [
            {
                "assert": { "with": { "b": { "the": "note/size", "as": "natural:" } } },
                "where": { "this": var("this"), "b": var("b") }
            },
            { "assert": "==", "where": { "this": var("a"), "is": var("b") } },
            { "assert": "<", "where": { "of": var("a"), "with": 4 } },
            { "assert": "<=", "where": { "of": var("b"), "with": bound } }
        ]
    }))?)
}

/// `rule` compiled, which has a minute to be: typing that does not end is
/// told as that before a branch meets it. A browser has no thread to wait on,
/// so there the runner's own limit tells it.
fn compiled(rule: DeductiveRuleDescriptor) -> Result<DeductiveRule, TypeError> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        use std::sync::mpsc::channel;
        use std::thread::spawn;
        use std::time::Duration;
        let (sender, receiver) = channel();
        spawn(move || sender.send(rule.compile()));
        receiver
            .recv_timeout(Duration::from_secs(60))
            .expect("compiling the rule ends")
    }
    #[cfg(target_arch = "wasm32")]
    rule.compile()
}

/// What `the` holds on `branch`, by entity.
async fn rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(String, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("is".into(), Term::var("is"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "is": { "the": the, "cardinality": "many" }
            } }))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut rows: Vec<_> = rows
        .iter()
        .filter_map(|row| {
            Some((
                row.entity().to_string(),
                row.source().value_of("is")?.clone(),
            ))
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(rows)
}

fn size(of: &str, is: u128) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: "note/size".parse::<Relation>()?,
        of: of.parse()?,
        is: Value::UnsignedInt(is),
        cardinality: Some(Cardinality::One),
    })
}

/// On `branch`: the rule concludes nothing, the one beside it `sizes`, and no
/// rule is set aside.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    sizes: &[(&str, u128)],
    how: &str,
) -> Result<()> {
    let sizes: Vec<_> = sizes
        .iter()
        .map(|(of, is)| (of.to_string(), Value::UnsignedInt(*is)))
        .collect();
    assert_eq!(rows(branch, session, "note/small").await?, sizes, "{how}");
    for the in ["note/none", "dialog.rule/invalid"] {
        assert_eq!(rows(branch, session, the).await?, vec![], "{how}: {the}");
    }
    Ok(())
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let theirs = repo.branch("theirs").open().perform(session).await?;
    theirs
        .transaction()
        .assert(&compiled(small("note/none", -4)?)?)
        .assert(&compiled(small("note/small", 9)?)?)
        .assert(size("id:nine", 9)?)
        .assert(size("id:one", 1)?)
        .commit()
        .publish()
        .perform(session)
        .await?;

    let ours = repo.branch("ours").open().perform(session).await?;
    ours.set_upstream(&theirs).perform(session).await?;
    ours.pull(Download::MinimalRanges).perform(session).await?;
    answers(&ours, session, &[("id:one", 1)], "pulled").await?;

    let ours = repo.branch("ours").load().perform(session).await?;
    ours.transaction()
        .assert(size("id:two", 2)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let sizes = [("id:one", 1), ("id:two", 2)];
    answers(&ours, session, &sizes, "opened and committed to").await?;
    ours.push().perform(session).await?;
    let theirs = repo.branch("theirs").load().perform(session).await?;
    answers(&theirs, session, &sizes, "pushed to").await
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_answers_beside_a_peers_rule_no_number_meets_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser a
/// branch is kept in IndexedDB and OPFS, and the web run of
/// `it_answers_beside_a_peers_rule_no_number_meets_on_a_volatile_branch` pins
/// the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_beside_a_peers_rule_no_number_meets_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
