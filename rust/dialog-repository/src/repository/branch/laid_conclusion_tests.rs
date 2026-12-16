//! A relation only the notation's laid rules conclude
//! (`dialog_query::notation::is_laid_only`: a select's report, a view
//! layer's rows, anything under `dialog.n` but a concept's derived fields
//! and a fold's count) is concluded by no stored rule: a commit writing
//! one is refused, `RuleError::Reserved`, and writes nothing; a peer's is
//! set aside and reported, answers nothing, and every other rule answers
//! as before. The same rule laid over a query answers, as the notation's
//! own report rules do. A stored rule concluding a concept's derived
//! field, `dialog.n.c.<hash>/…`, is accepted as before.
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

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A select's report relation, as the notation names one.
const REPORT: &str = "dialog.n.report.qabc123/c0";

/// A concept's derived field, as the notation names one.
const DERIVED: &str = "dialog.n.c.aaaaaaaaaaaaaaaaaaaaaaaaaa/title";

/// A deduction concluding `attribute`'s text from `doc/title`.
fn concluding(attribute: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": attribute, "as": "text:" } } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "text" } }
            }
        }]
    }))?)
}

/// What a read of `rule`'s conclusion answers on `branch`, `rule` laid
/// over it or not: each subject and its text.
async fn answered<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
    laid: bool,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let query = branch.query();
    let query = if laid { query.with(rule) } else { query };
    let rows = query
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut answered: Vec<(Entity, Value)> = rows
        .iter()
        .filter_map(|row| Some((row.entity().clone(), row.source().value_of("text")?.clone())))
        .collect();
    answered.sort_by_key(|(entity, value)| format!("{entity} {value:?}"));
    Ok(answered)
}

/// What `branch` answers under the rule diagnostic `attribute`: each
/// rule's entity and its text.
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
    Ok(rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect())
}

/// A branch holding `doc:1`'s title.
async fn seeded<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    name: &str,
) -> Result<(
    crate::Repository<dialog_credentials::Credential>,
    crate::Branch,
)> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch(name).open().perform(session).await?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of("doc:1".parse::<Entity>()?)
                .is("hello".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    let branch = repo.branch(name).open().perform(session).await?;
    Ok((repo, branch))
}

async fn laid_conclusion_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let report = concluding(REPORT)?;
    let derived = concluding(DERIVED)?;
    let unrelated = concluding("mail/subject")?;
    let hello = vec![("doc:1".parse::<Entity>()?, Value::String("hello".into()))];

    // A local commit of a rule concluding the report is refused, and
    // nothing is written.
    let (_repo, branch) = seeded(session, peer, "main").await?;
    let before = branch.revision();
    let committed = branch
        .transaction()
        .assert(&report)
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &committed,
            Err(crate::CommitError::InvalidRule {
                rule,
                reason: crate::RuleError::Reserved { attribute },
            }) if *rule == report.this() && attribute == REPORT
        ),
        "{committed:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
    assert!(
        rule_facts(&branch, session, &report.this())
            .await?
            .is_empty(),
        "no fact of the rule is written"
    );

    // Laid over a query, as the notation lays its report, it answers.
    assert_eq!(answered(&branch, session, &report, true).await?, hello);

    // A concept's derived field stays a family a stored rule concludes.
    branch
        .transaction()
        .assert(&derived)
        .assert(&unrelated)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(answered(&branch, session, &derived, false).await?, hello);

    // A peer's rule concluding the report, arriving already written and
    // pulled: set aside and reported, answering nothing, and the rules
    // beside it answer as before.
    let (repo, local) = seeded(session, peer, "peered").await?;
    local
        .transaction()
        .assert(&unrelated)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let local = repo.branch("peered").open().perform(session).await?;
    assert_eq!(answered(&local, session, &unrelated, false).await?, hello);
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&report).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let local = repo.branch("peered").open().perform(session).await?;
    assert!(
        !rule_facts(&local, session, &report.this())
            .await?
            .is_empty(),
        "the peer's rule is held"
    );
    let invalid = diagnosed(&local, session, "dialog.rule/invalid").await?;
    assert!(
        matches!(invalid.as_slice(), [(entity, reason)]
            if *entity == report.this() && reason.contains(REPORT)),
        "reported invalid: {invalid:?}"
    );
    let error = diagnosed(&local, session, "dialog.rule/error").await?;
    assert!(
        matches!(error.as_slice(), [(entity, reason)]
            if *entity == report.this() && reason.starts_with("reserved:")),
        "reported under error: {error:?}"
    );
    assert_eq!(
        answered(&local, session, &report, false).await?,
        Vec::new(),
        "the peer's rule answers nothing"
    );
    assert_eq!(
        answered(&local, session, &unrelated, false).await?,
        hello,
        "an unrelated rule answers as before"
    );
    assert_eq!(
        answered(&local, session, &report, true).await?,
        hello,
        "laid over a query, the rule answers still"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_relation_only_the_notation_lays_from_stored_rules_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    laid_conclusion_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_relation_only_the_notation_lays_from_stored_rules_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    laid_conclusion_scenario(&session, &peer).await
}
