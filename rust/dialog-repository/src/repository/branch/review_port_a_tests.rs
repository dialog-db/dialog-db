//! Review probes for port A (`wip/m1-port-a-cloud` at 3002d7dbe), past
//! the notation's check: where a deduction's conclusion goes, and what
//! else is set aside.
//!
//! A deduction concludes in the layer its head says, `session:x`,
//! `memory:` or one a variable binds, committed here or a peer's; one a
//! variable binds to `channel:outbox` at run time, through data, past
//! every check, concludes nothing. A constant channel is refused and set
//! aside (`RuleError::ChannelConclusion`).
//!
//! The rest pass at 3002d7dbe and pin what the slice claims without a
//! test: a rule laid over a query that concludes an attribute Dialog-DB
//! keeps fails the query, `EvaluationError::RefusedRule`, on a branch
//! and on a stack; and a peer's set-aside deduction may be retracted by
//! a local commit, which leaves nothing of it and no report.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{DeductiveRule, EvaluationError, Parameters, Term, TypeError};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A deduction concluding `attribute`'s text from `doc/title`, its head
/// in `layer`: a constant layer, or `{"?": {"name": "layer"}}`, which a
/// premise reading `doc/layer` binds.
fn placed(layer: serde_json::Value, attribute: &str) -> Result<DeductiveRule> {
    let mut when = vec![serde_json::json!({
        "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
        "where": {
            "this": { "?": { "name": "this" } },
            "title": { "?": { "name": "text" } }
        }
    })];
    if layer.is_object() {
        when.push(serde_json::json!({
            "assert": { "with": { "layer": { "the": "doc/layer", "as": "entity:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "layer": { "?": { "name": "layer" } }
            }
        }));
    }
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": attribute, "as": "text:", "in": layer } } },
        "when": when
    }))?;
    match descriptor.clone().compile() {
        // No definition says one that concludes in a channel.
        Err(TypeError::NoDefinition { .. }) => Ok(descriptor.compile_unstored()?),
        compiled => Ok(compiled?),
    }
}

/// The deductions that say where their conclusion goes, other than into
/// a constant channel, by what they say.
fn placed_deductions() -> Result<Vec<(&'static str, DeductiveRule)>> {
    Ok(vec![
        ("session:x", placed("session:x".into(), "mail/body")?),
        ("memory:", placed("memory:".into(), "mail/body")?),
        (
            "?layer",
            placed(serde_json::json!({ "?": { "name": "layer" } }), "mail/body")?,
        ),
    ])
}

/// What `branch` answers under the rule diagnostic `attribute`: each
/// rule's entity and its text, sorted.
async fn diagnosed<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    attribute: &str,
) -> Result<Vec<(Entity, String)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "text": { "the": attribute, "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut listed: Vec<(Entity, String)> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect();
    listed.sort();
    Ok(listed)
}

/// Every fact of `doc:1`, read past every rule.
async fn doc_facts<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<Fact>> {
    let doc: Entity = "doc:1".parse()?;
    Ok(branch
        .claims()
        .select(dialog_corpus::Selector::new().of(doc))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?)
}

/// The entities `stack` answers a `mail/body` of, read in `layer`.
async fn mailed<S: PeerSpace>(
    stack: &crate::Stack,
    session: &Peer<S, Session>,
    layer: &str,
) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = stack
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "text": { "the": "mail/body", "as": "text:", "in": layer }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows.iter().map(|row| row.entity().clone()).collect())
}

/// Whether [`placed_deductions`]' rules answer where each says, `doc:1`
/// being titled and naming `channel:outbox` its layer: into `session:x` and
/// `memory:` there alone, and into the layer a variable binds nowhere, a
/// channel being none a deduction concludes in. The channel receives
/// nothing and no rule is reported.
async fn answers_where_placed<S: PeerSpace>(
    branch: &crate::Branch,
    operator: &Peer<S, Session>,
    said: &str,
) -> Result<()> {
    let stack = branch.stack().perform(operator).await?;
    let outbox: Entity = "channel:outbox".parse()?;
    let mut arrivals = stack.arrivals_rows(&outbox).expect("a channel");
    let doc: Entity = "doc:1".parse()?;
    stack
        .assert(
            dialog_query::the!("doc/title")
                .of(doc.clone())
                .is("hello".to_owned()),
        )
        .perform(operator)
        .await?;
    stack
        .assert(
            dialog_query::the!("doc/layer")
                .of(doc.clone())
                .is(outbox.clone()),
        )
        .perform(operator)
        .await?;
    for layer in ["session:x", "memory:", "channel:outbox"] {
        let expected = if said == layer {
            vec![doc.clone()]
        } else {
            vec![]
        };
        assert_eq!(
            mailed(&stack, operator, layer).await?,
            expected,
            "{said}, read in {layer}"
        );
    }
    for attribute in ["dialog.rule/invalid", "dialog.rule/error"] {
        let reported = diagnosed(stack.primary(), operator, attribute).await?;
        assert_eq!(reported, vec![], "{said}: {attribute}");
    }
    assert!(
        arrivals.rows().is_empty(),
        "{said}: the channel receives nothing"
    );
    let facts = doc_facts(stack.primary(), operator).await?;
    assert_eq!(facts.len(), 2, "{said}: an unrelated read answers");
    Ok(())
}

/// This replica's own commit of a deduction into `session:x`, `memory:`
/// or a layer a variable binds lands, and the rule answers where it says.
async fn placed_commit_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (said, rule) in placed_deductions()? {
        let repo = test_repo(operator, peer).await;
        let local = repo.branch("main").open().perform(operator).await?;
        local
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        assert!(
            !rule_facts(&local, operator, &rule.this()).await?.is_empty(),
            "{said}: the rule is written"
        );
        let reopened = repo.branch("main").open().perform(operator).await?;
        answers_where_placed(&reopened, operator, said).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_commits_a_deduction_into_a_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    placed_commit_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_commits_a_deduction_into_a_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    placed_commit_scenario(&session, &peer).await
}

/// A peer's deduction into `session:x`, `memory:` or a layer a variable
/// binds, arriving already written and pulled, answers where it says.
async fn placed_peer_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (said, rule) in placed_deductions()? {
        let repo = test_repo(operator, peer).await;
        let local = repo.branch("main").open().perform(operator).await?;
        let remote = repo.branch("remote").open().perform(operator).await?;
        let mut changes = Changes::new();
        (&rule).assert(&mut changes);
        arrive(&remote, operator, changes).await?;
        local
            .pull(crate::Download::MinimalRanges)
            .from(&remote)
            .perform(operator)
            .await?;
        let reopened = repo.branch("main").open().perform(operator).await?;
        answers_where_placed(&reopened, operator, said).await?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_peers_deduction_into_a_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    placed_peer_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_peers_deduction_into_a_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    placed_peer_scenario(&session, &peer).await
}

/// A rule a caller lays over a query, concluding an attribute Dialog-DB
/// keeps (`dialog.rule/invalid`), fails the query with
/// `EvaluationError::RefusedRule` naming the rule and the reason, on a
/// branch and on a stack, and writes nothing. The slice's own test pins
/// only the channel-conclusion arm of `RefusedRule`.
async fn laid_reserved_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule: DeductiveRule = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "dialog.rule/invalid", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "text" } }
            }
        }]
    }))?;
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    stack
        .assert(
            dialog_query::the!("doc/title")
                .of("doc:1".parse::<Entity>()?)
                .is("hello".to_owned()),
        )
        .perform(operator)
        .await?;
    let branch = repo.branch("main").open().perform(operator).await?;
    let before = branch.revision();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let query = ConceptQuery {
        predicate: rule.conclusion().clone(),
        terms,
    };
    let on_stack = stack
        .query()
        .with(&rule)
        .select(query.clone())
        .perform(operator)
        .try_vec()
        .await;
    let on_branch = branch
        .query()
        .with(&rule)
        .select(query)
        .perform(operator)
        .try_vec()
        .await;
    for (on, refused) in [("stack", on_stack), ("branch", on_branch)] {
        assert!(
            matches!(
                &refused,
                Err(EvaluationError::RefusedRule { rule: refused, reason })
                    if *refused == rule.this().to_string() && reason.starts_with("reserved:")
            ),
            "{on}: {refused:?}"
        );
    }
    assert_eq!(branch.revision(), before, "nothing is written");
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_laid_rule_concluding_a_reserved_attribute_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    laid_reserved_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_laid_rule_concluding_a_reserved_attribute_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    laid_reserved_scenario(&session, &peer).await
}

/// The CHANGELOG's compatibility bullet says an embedder "may retract
/// the set-aside rule": a peer's deduction into `channel:`, set aside on
/// this replica and reported, is retracted by a local commit, which
/// leaves no fact of the rule and no report.
async fn retract_set_aside_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = placed("channel:".into(), "mail/body")?;
    let id = rule.this();
    let repo = test_repo(operator, peer).await;
    let local = repo.branch("main").open().perform(operator).await?;
    let remote = repo.branch("remote").open().perform(operator).await?;
    let mut changes = Changes::new();
    (&rule).assert(&mut changes);
    arrive(&remote, operator, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(operator)
        .await?;
    let local = repo.branch("main").open().perform(operator).await?;
    let reported = diagnosed(&local, operator, "dialog.rule/invalid").await?;
    assert!(
        matches!(reported.as_slice(), [(entity, _)] if *entity == id),
        "set aside before: {reported:?}"
    );
    local
        .transaction()
        .retract(&rule)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let local = repo.branch("main").open().perform(operator).await?;
    assert_eq!(
        diagnosed(&local, operator, "dialog.rule/invalid").await?,
        vec![],
        "no report is left"
    );
    assert!(
        rule_facts(&local, operator, &id).await?.is_empty(),
        "no fact of the rule is left"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_a_peers_set_aside_deduction_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    retract_set_aside_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_a_peers_set_aside_deduction_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    retract_set_aside_scenario(&session, &peer).await
}
