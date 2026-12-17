//! Review probes for port A, fix round 4 (`wip/m1-port-a-cloud`,
//! 2b7be96fe..e45766ef1): a stored rule concluding a relation only the
//! notation lays (`dialog_query::notation::is_laid_only`) is refused at a
//! local write and set aside where a peer stored it, on the paths the
//! round's own tests leave open.
//!
//! - The upgrade from an earlier release, meeting such a rule under an
//!   entity other than its identity, completes: every other rule answers
//!   as before, and the rule is reported and answers nothing.
//! - A stack's write of such a rule is refused, `RuleError::Reserved`,
//!   and writes nothing; laid over a stack's query it answers.
//! - One commit asserting such a rule beside a valid one is refused and
//!   writes neither; a peer's two, arriving together, leave the valid
//!   one answering.
//! - A peer's rule whose head concludes a relation a read asks for beside
//!   a laid-only relation is not silently dropped from that read: the
//!   read's report says it was left out.
//!
//! The upgrade probe fails at e45766ef1: `upgrade_rules` stops at the
//! reserved rule, `CommitError::InvalidRule` with `RuleError::Reserved`,
//! and upgrades no rule on the branch. The upgrade judges a body by
//! `judge` and reinstalls it through a checked transaction, which now
//! applies `stored`. Introduced by this range.
//!
//! The two-headed probe fails at e45766ef1: the rule is reported under
//! `dialog.rule/invalid` and answers nothing, but the read of
//! `mail/subject` reports nothing left out, where it reports the same
//! head with a placed field. `gather_rules` drops every `Reserved` of a
//! laid-only relation from the read's report. Introduced by this range.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::{DeductiveRule, Parameters, Term};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Entry, RuleError};

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A select's report relation, as the notation names one.
const REPORT: &str = "dialog.n.report.qabc123/c0";

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

fn title_premise() -> serde_json::Value {
    serde_json::json!({
        "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
        "where": { "this": var("this"), "title": var("text") }
    })
}

/// A deduction concluding `attribute`'s text from `doc/title`.
fn concluding(attribute: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": attribute, "as": "text:" } } },
        "when": [title_premise()]
    }))?)
}

/// A deduction whose head concludes `mail/subject` and `other`, both the
/// title.
fn two_headed(other: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": {
            "text": { "the": other, "as": "text:" },
            "subject": { "the": "mail/subject", "as": "text:" }
        } },
        "when": [title_premise(), {
            "assert": "==",
            "where": { "this": var("text"), "is": var("subject") }
        }]
    }))?)
}

fn conclusion_query(rule: &DeductiveRule) -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for (name, _) in rule.conclusion().with().iter() {
        terms.insert(name.into(), Term::var(name));
    }
    ConceptQuery {
        predicate: rule.conclusion().clone(),
        terms,
    }
}

/// What `mail/subject` alone answers on `branch`, and what the read
/// reports it left out.
async fn subjects<S: PeerSpace>(
    branch: &crate::Branch,
    operator: &Peer<S, Session>,
) -> Result<(Vec<Value>, Vec<Entry>)> {
    let (rows, report) = branch
        .query()
        .select(conclusion_query(&concluding("mail/subject")?))
        .perform(operator)
        .try_report()
        .await?;
    Ok((
        rows.iter()
            .filter_map(|row| row.source().value_of("text").cloned())
            .collect(),
        report.entries(),
    ))
}

/// What `rule`'s conclusion answers on `branch`, `rule` laid or not.
async fn texts<S: PeerSpace>(
    branch: &crate::Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<Value>> {
    let rows = branch
        .query()
        .select(conclusion_query(rule))
        .perform(operator)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.source().value_of("text").cloned())
        .collect())
}

/// What `branch` reports under `dialog.rule/invalid` and
/// `dialog.rule/error`, by rule.
async fn diagnosed<S: PeerSpace>(
    branch: &crate::Branch,
    operator: &Peer<S, Session>,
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
        .perform(operator)
        .try_vec()
        .await?;
    let mut found: Vec<(Entity, String)> = rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect();
    found.sort();
    found.dedup();
    Ok(found)
}

async fn seeded<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(
    crate::Repository<dialog_credentials::Credential>,
    crate::Branch,
)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of("doc:1".parse::<Entity>()?)
                .is("hello".to_owned()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let branch = repo.branch("main").open().perform(operator).await?;
    Ok((repo, branch))
}

fn hello() -> Vec<Value> {
    vec![Value::String("hello".into())]
}

/// A rule concluding the report, stored by an earlier release under an
/// entity other than its identity, beside a valid rule: the upgrade
/// completes, the valid rule answers before and after it, and the
/// reserved rule is reported and answers nothing.
async fn upgrade_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let (repo, branch) = seeded(operator, peer).await?;
    let valid = concluding("mail/subject")?;
    let report = concluding(REPORT)?;
    branch
        .transaction()
        .assert(&valid)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let scratch = test_repo(operator, peer).await;
    let scratch = scratch.branch("main").open().perform(operator).await?;
    let mut written = Changes::new();
    (&report).assert(&mut written);
    arrive(&scratch, operator, written).await?;
    let before = Entity::new()?;
    let mut changes = Changes::new();
    for fact in rule_facts(&scratch, operator, &report.this()).await? {
        dialog_query::AttributeStatement {
            the: dialog_query::Relation::from(fact.the),
            of: before.clone(),
            is: fact.is,
            cardinality: Some(dialog_query::Cardinality::Many),
        }
        .assert(&mut changes);
    }
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;
    assert_eq!(subjects(&branch, operator).await?.0, hello(), "before");

    let upgraded = branch.upgrade_rules().perform(operator).await;
    assert!(upgraded.is_ok(), "the upgrade completes: {upgraded:?}");
    let branch = repo.branch("main").load().perform(operator).await?;
    assert_eq!(subjects(&branch, operator).await?.0, hello(), "after");
    assert_eq!(
        texts(&branch, operator, &report).await?,
        Vec::<Value>::new()
    );
    let invalid = diagnosed(&branch, operator, "dialog.rule/error").await?;
    assert!(
        invalid
            .iter()
            .any(|(_, reason)| reason.starts_with("reserved:") && reason.contains(REPORT)),
        "reported: {invalid:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_upgrades_past_a_stored_rule_concluding_a_laid_relation_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgrade_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_past_a_stored_rule_concluding_a_laid_relation_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgrade_scenario(&session, &peer).await
}

/// A stack's write of a rule concluding the report is refused,
/// `RuleError::Reserved`, and writes nothing; laid over the stack's
/// query, the rule answers. One commit asserting it beside a valid rule
/// is refused and writes neither. A peer's two arriving together: the
/// valid one answers, the reserved one is reported and answers nothing.
async fn writes_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let report = concluding(REPORT)?;
    let valid = concluding("mail/subject")?;
    let (repo, branch) = seeded(operator, peer).await?;
    let before = branch.revision();

    let stack = branch.stack().perform(operator).await?;
    let staged = stack.assert(&report).perform(operator).await;
    let refused = format!("{staged:?}");
    assert!(
        staged.is_err() && refused.contains("Reserved") && refused.contains(REPORT),
        "a stack's write is refused: {refused}"
    );
    assert_eq!(branch.revision(), before, "the stack writes nothing");
    let reopened = branch.stack().perform(operator).await?;
    assert!(
        rule_facts(reopened.primary(), operator, &report.this())
            .await?
            .is_empty(),
        "the stack holds no fact of the rule"
    );
    let rows = reopened
        .query()
        .with(&report)
        .select(conclusion_query(&report))
        .perform(operator)
        .try_vec()
        .await?;
    assert_eq!(rows.len(), 1, "laid over a stack's query, it answers");

    let committed = branch
        .transaction()
        .assert(&valid)
        .assert(&report)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(
            &committed,
            Err(crate::CommitError::InvalidRule {
                rule,
                reason: RuleError::Reserved { attribute },
            }) if *rule == report.this() && attribute == REPORT
        ),
        "{committed:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
    for this in [valid.this(), report.this()] {
        assert!(
            rule_facts(&branch, operator, &this).await?.is_empty(),
            "no fact of {this} is written"
        );
    }

    let mut changes = Changes::new();
    (&valid).assert(&mut changes);
    (&report).assert(&mut changes);
    arrive(&branch, operator, changes).await?;
    let branch = repo.branch("main").load().perform(operator).await?;
    let (answered, left_out) = subjects(&branch, operator).await?;
    assert_eq!(answered, hello(), "the valid rule answers");
    assert!(left_out.is_empty(), "{left_out:?}");
    assert_eq!(
        texts(&branch, operator, &report).await?,
        Vec::<Value>::new()
    );
    let invalid = diagnosed(&branch, operator, "dialog.rule/invalid").await?;
    assert!(
        matches!(invalid.as_slice(), [(entity, _)] if *entity == report.this()),
        "{invalid:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_laid_conclusion_on_a_stack_and_beside_a_valid_rule_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    writes_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_laid_conclusion_on_a_stack_and_beside_a_valid_rule_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    writes_scenario(&session, &peer).await
}

/// A peer's rule whose head concludes `mail/subject` beside the report:
/// a read of `mail/subject` answers without it and its report says so,
/// `Entry::RuleSkipped` with `RuleError::Reserved`, as it says of the
/// same head with `session:x` in place of the report (`Placed`). The
/// same head beside `mail/body` answers.
async fn two_headed_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    // The control: a valid head of two fields answers `mail/subject`.
    let (_repo, branch) = seeded(operator, peer).await?;
    let control = two_headed("mail/body")?;
    let mut changes = Changes::new();
    (&control).assert(&mut changes);
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;
    let (answered, left_out) = subjects(&branch, operator).await?;
    assert_eq!(answered, hello(), "a valid head of two fields answers");
    assert!(left_out.is_empty(), "{left_out:?}");

    let (_repo, branch) = seeded(operator, peer).await?;
    let rule = two_headed(REPORT)?;
    let mut changes = Changes::new();
    (&rule).assert(&mut changes);
    arrive(&branch, operator, changes).await?;
    branch.refresh(operator).await?;
    let (answered, left_out) = subjects(&branch, operator).await?;
    assert_eq!(answered, Vec::<Value>::new(), "the rule answers nothing");
    let invalid = diagnosed(&branch, operator, "dialog.rule/invalid").await?;
    assert!(
        matches!(invalid.as_slice(), [(entity, _)] if *entity == rule.this()),
        "reported invalid: {invalid:?}"
    );
    assert!(
        left_out.iter().any(|entry| matches!(
            entry,
            Entry::RuleSkipped { rule: skipped, reason: RuleError::Reserved { attribute }, .. }
                if *skipped == rule.this() && attribute == REPORT
        )),
        "the read of mail/subject says it left the rule out: {left_out:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reports_a_two_headed_rule_left_out_of_a_read_it_concludes_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    two_headed_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reports_a_two_headed_rule_left_out_of_a_read_it_concludes_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    two_headed_scenario(&session, &peer).await
}
