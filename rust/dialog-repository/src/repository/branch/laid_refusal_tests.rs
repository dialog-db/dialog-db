//! A rule laid over a read that the store would refuse for what it
//! concludes fails the read at once, whatever the read reaches.
//!
//! The kinds are a conclusion into a channel, into what is no layer, and an
//! attribute Dialog-DB keeps. The rule's own body tells each, so what a
//! peer writes changes nothing: a read that answered cannot begin to fail
//! for a rule its caller laid, and one that fails reads nothing first.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    ConceptConclusion, ConceptDescriptor, ConceptQuery, DeductiveRule, EvaluationError,
    Output as _, Parameters, Term, TypeError, the,
};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Counting, arrive, test_repo};
use crate::{Branch, CommitError, Download, RuleError, session_layer};

/// A rule the store refuses: its code, its reason's end, the relation it
/// concludes and the rule.
type Refused = (&'static str, &'static str, &'static str, DeductiveRule);

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `to` from `from`, the value copied, where `x/layer` binds a text, no layer.
fn copy(to: Json, from: &str) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "v": to } },
        "when": [{
            "assert": { "with": {
                "value": { "the": from, "as": "text:" },
                "layer": { "the": "x/layer", "as": "text:" }
            } },
            "where": { "this": var("this"), "value": var("v"), "layer": var("place") }
        }]
    }))?;
    match descriptor.clone().compile() {
        // No definition says one that concludes in a channel.
        Err(TypeError::NoDefinition { .. }) => Ok(descriptor.compile_unstored()?),
        compiled => Ok(compiled?),
    }
}

/// One rule of each kind. The one concluding in what its body binds to a
/// text says the variable by its name as written.
fn refused() -> Result<Vec<Refused>> {
    let placed = |layer: Json| copy(json!({ "the": "x/v", "as": "text:", "in": layer }), "x/s");
    Ok(vec![
        (
            "channel-conclusion",
            "channel:, a channel",
            "x/v",
            placed(json!("channel:"))?,
        ),
        ("placed", "no layer", "x/v", placed(var("v"))?),
        (
            "placed",
            "id:x, which is no layer",
            "x/v",
            placed(json!("id:x"))?,
        ),
        ("placed", "?place", "x/v", placed(var("place"))?),
        (
            "reserved",
            "",
            "dialog.rule/invalid",
            copy(
                json!({ "the": "dialog.rule/invalid", "as": "text:" }),
                "x/s",
            )?,
        ),
    ])
}

/// A read of `z/o`, which nothing laid here concludes.
fn query() -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "value": { "the": "z/o", "as": "text:" } } }))?;
    let mut terms = Parameters::new();
    for name in ["this", "value"] {
        terms.insert(name.to_string(), Term::<Any>::var(name));
    }
    Ok(ConceptQuery { predicate, terms })
}

/// Whether `read` failed for `rule`, of the kind `code`, saying `said`.
fn refuses<T>(read: &Result<T, EvaluationError>, (code, said, _, rule): &Refused) -> bool {
    matches!(
        read,
        Err(EvaluationError::RefusedRule { rule: refused, reason })
            if *refused == rule.this().to_string()
                && reason.starts_with(&format!("{code}:"))
                && reason.contains(said)
    )
}

async fn seeded<S: PeerSpace>(
    repo: &crate::Repository,
    session: &Peer<S, Session>,
    name: String,
) -> Result<Branch> {
    let alice: Entity = "id:alice".parse()?;
    let branch = repo.branch(name).open().perform(session).await?;
    branch
        .transaction()
        .assert(the!("x/s").of(alice.clone()).is("one".to_string()))
        .assert(the!("x/layer").of(alice.clone()).is("session:".to_string()))
        .assert(the!("z/o").of(alice).is("own".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(branch)
}

/// Who wrote the rule that leads the read of `z/o` to the rule laid.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Leading {
    Nobody,
    Host,
    Peer,
}

/// Each kind, laid by a caller over a read that does not reach it, one a
/// rule of the caller's own replica leads to it, and one a peer's rule
/// does: a select, a first poll, a poll after the rule is laid over a
/// subscription that answered, a select through a stack and one of a
/// transaction are refused alike, and again when asked again, before they
/// read. Nothing is written, and a read with nothing laid answers.
async fn laid_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    for (at, kind) in refused()?.into_iter().enumerate() {
        let (code, _, concludes, rule) = &kind;
        let leading = copy(json!({ "the": "z/o", "as": "text:" }), concludes)?;
        for led in [Leading::Nobody, Leading::Host, Leading::Peer] {
            let name = format!("{code}-{at}-{led:?}");
            let branch = seeded(&repo, session, name.clone()).await?;
            let mut subscribed = branch.subscribe(query()?);
            subscribed.poll(session).await?;
            match led {
                Leading::Nobody => {}
                Leading::Host => {
                    let transaction = branch.transaction().assert(&leading);
                    transaction.commit().publish().perform(session).await?;
                }
                Leading::Peer => {
                    let other = seeded(&repo, session, format!("{name}-other")).await?;
                    let mut changes = Changes::new();
                    leading.clone().assert(&mut changes);
                    arrive(&other, session, changes).await?;
                    branch
                        .pull(Download::MinimalRanges)
                        .from(&other)
                        .perform(session)
                        .await?;
                }
            }
            let before = branch.revision();

            let env = Counting::new(session.clone());
            let mut first = branch.subscribe(query()?).with(rule);
            let mut subscribed = subscribed.with(rule);
            let stack = branch.stack().perform(session).await?;
            for ask in ["first", "again"] {
                let layer = branch.query().with(rule);
                let read = layer.select(query()?).perform(&env).try_vec().await;
                assert!(refuses(&read, &kind), "{name} {ask} select: {read:?}");
                let read = first.poll(&env).await;
                assert!(refuses(&read, &kind), "{name} {ask} poll: {read:?}");
                let read = subscribed.poll(&env).await;
                assert!(refuses(&read, &kind), "{name} {ask} laid later: {read:?}");
                let layer = stack.query().with(rule);
                let read = layer.select(query()?).perform(&env).try_vec().await;
                assert!(refuses(&read, &kind), "{name} {ask} stack: {read:?}");
                let transaction = branch.transaction();
                let select = transaction.query().with_rule(rule.clone()).select(query()?);
                let read = select.perform(&env).try_vec().await;
                assert!(refuses(&read, &kind), "{name} {ask} transaction: {read:?}");
            }
            let read = env.snapshot();
            assert!(
                read.keys().all(|effect| effect.contains("Identify")),
                "{name}: nothing is read before the refusal: {read:?}"
            );

            let layer = branch.query();
            let rows = layer.select(query()?).perform(&env);
            assert_eq!(rows.try_vec().await?.len(), 1, "{name}: nothing laid");
            assert!(
                env.snapshot()
                    .keys()
                    .any(|effect| !effect.contains("Identify")),
                "{name}: a read that answers is counted"
            );
            assert_eq!(branch.revision(), before, "{name}: nothing is written");
        }
    }
    Ok(())
}

/// The same rules not laid: a commit of each is refused with its variant
/// and writes nothing, and one a peer synced fails no read, though a rule
/// leads the read to it.
async fn stored_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    for (at, (code, _, concludes, rule)) in refused()?.into_iter().enumerate() {
        let name = format!("{code}-{at}");
        let branch = seeded(&repo, session, name.clone()).await?;
        let mut subscription = branch.subscribe(query()?);
        subscription.poll(session).await?;
        let before = branch.revision();
        let transaction = branch.transaction().assert(&rule);
        let committed = transaction.commit().publish().perform(session).await;
        let variant = match &committed {
            Err(CommitError::InvalidRule { reason, .. }) => match reason {
                // No definition says it, so it has no name to be stored by.
                RuleError::IllTyped { .. } if rule.named_definition().is_none() => {
                    "channel-conclusion"
                }
                RuleError::Placed { .. } => "placed",
                RuleError::Reserved { .. } => "reserved",
                _ => "another",
            },
            _ => "none",
        };
        assert_eq!(variant, code, "{name}: {committed:?}");
        assert_eq!(branch.revision(), before, "{name}: nothing is written");

        let mut changes = Changes::new();
        rule.assert(&mut changes);
        copy(json!({ "the": "z/o", "as": "text:" }), concludes)?.assert(&mut changes);
        arrive(&branch, session, changes).await?;
        subscription.poll(session).await?;
        let layer = branch.query();
        let rows = layer.select(query()?).perform(session);
        assert_eq!(rows.try_vec().await?.len(), 1, "{name}: a peer's");
    }
    Ok(())
}

/// A rule an engine evaluates and no branch stores ([`DeductiveRule::laid`])
/// answers the read it is laid over. A commit that brings it, to the branch or
/// into a session layer, is refused, and writes nothing.
async fn unnamed_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = seeded(&repo, session, "unnamed".into()).await?;
    let named = copy(json!({ "the": "z/o", "as": "text:" }), "x/s")?;
    let rule = named.clone().laid();
    assert!(named.named_definition().is_some());
    assert!(rule.named_definition().is_none());
    let before = branch.revision();
    for layer in [None, Some(session_layer())] {
        let transaction = match &layer {
            None => branch.transaction().assert(&rule),
            Some(layer) => branch.transaction().assert(rule.clone().at(layer.clone())),
        };
        let committed = transaction.commit().publish().perform(session).await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::InvalidRule { rule: refused, reason: RuleError::Older { .. } })
                    if *refused == rule.this()
            ),
            "{layer:?}: {committed:?}"
        );
        assert_eq!(branch.revision(), before, "{layer:?}: nothing is written");
        let query_layer = branch.query();
        let rows = query_layer.select(query()?).perform(session);
        assert_eq!(rows.try_vec().await?.len(), 1, "{layer:?}: its own alone");
    }
    let layer = branch.query().with(&rule);
    let rows = layer.select(query()?).perform(session).try_vec().await?;
    assert_eq!(rows.len(), 1, "one text is elected: {rows:?}");
    let said = |rows: &[ConceptConclusion]| {
        let values = rows.iter().map(|row| {
            let value = row.source().value_of("value").cloned();
            (row.entity().clone(), value)
        });
        values.collect::<Vec<_>>()
    };
    let concluded = said(&rows);
    assert!(
        concluded.iter().all(|(_, value)| value.is_some()),
        "{rows:?}"
    );
    let layer = branch.query().with(&named);
    let rows = layer.select(query()?).perform(session).try_vec().await?;
    assert_eq!(concluded, said(&rows), "as the rule with a name");
    Ok(())
}

#[dialog_common::test]
async fn it_stores_no_rule_without_a_name_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    unnamed_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_no_rule_without_a_name_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    unnamed_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_a_laid_rule_whatever_the_read_reaches_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    laid_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_laid_rule_whatever_the_read_reaches_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    laid_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_fails_no_read_for_such_a_rule_that_is_not_laid_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    stored_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fails_no_read_for_such_a_rule_that_is_not_laid_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    stored_scenario(&session, &peer).await
}
