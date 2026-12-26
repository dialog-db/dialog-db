//! A relation only the notation's laid rules conclude
//! (`dialog_query::notation::is_laid_only`: a select's report, a view
//! layer's rows, anything under `dialog.n` but a fold's count) is concluded
//! by no stored rule: a commit writing one is refused,
//! `RuleError::Reserved`, and writes nothing; a peer's is set aside and
//! reported, answers nothing, and every other rule answers as before. The
//! same rule laid over a query answers, as the notation's own report rules
//! do. A stored fold, `dialog.n.f.<hash>/count`, is accepted where the name
//! is made from it, and any other rule under such a name is refused.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::notation::fold;
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, InductiveRule, Parameters, Term,
};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A select's report relation, as the notation names one.
const REPORT: &str = "dialog.n.report.qabc123/c0";

/// A relation in the family of a fold's count, named for no rule.
const FOLDED: &str = "dialog.n.f.aaaaaaaaaaaaaaaaaaaaaaaaaa/title";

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

/// The fold counting the titles of a thing, under the name made from it.
fn counting() -> Result<DeductiveRule> {
    let under = |attribute: &str| -> Result<DeductiveRule> {
        let stored: DeduceDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": [{
                "attribute": { "the": attribute, "cardinality": "one" },
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "title" } },
                "fold": { "apply": "count" }
            }],
            "when": [{
                "assert": { "the": { "symbol:": "doc/title" }, "cardinality": "one" },
                "where": {
                    "of": { "?": { "name": "this" } },
                    "is": { "?": { "name": "title" } }
                }
            }]
        }))?;
        Ok(stored.compile()?)
    };
    let name = fold::name(&under("dialog.n.f.a/count")?);
    under(&name.expect("a fold by count has a name"))
}

/// What a read of `rule`'s conclusion answers on `branch`, `rule` laid
/// over it or not: each subject and its text, whatever the rule names it.
async fn answered<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
    laid: bool,
) -> Result<Vec<(Entity, Value)>> {
    let (_, field) = rule.conclusion().with().iter().next().expect("one field");
    let predicate = serde_json::from_value(serde_json::json!({ "with": { "text": field } }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let query = branch.query();
    let query = if laid { query.with(rule) } else { query };
    let rows = query
        .select(ConceptQuery { predicate, terms })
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
    let counted = counting()?;
    let misnamed = concluding(FOLDED)?;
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

    // A rule under a fold's name that is not that fold is refused too.
    let before = branch.revision();
    let committed = branch
        .transaction()
        .assert(&misnamed)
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
            }) if *rule == misnamed.this() && attribute == FOLDED
        ),
        "{committed:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");

    // The fold itself is stored, and counts.
    branch
        .transaction()
        .assert(&counted)
        .assert(&unrelated)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let rows = answered(&branch, session, &counted, false).await?;
    assert!(
        matches!(rows.as_slice(), [(of, Value::UnsignedInt(1))] if *of == hello[0].0),
        "{rows:?}"
    );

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

/// `REPORT` of `doc:9`, `"Z"`: a fact under a select's report relation.
fn forged() -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: REPORT.parse()?,
        of: "doc:9".parse()?,
        is: Value::String("Z".into()),
        cardinality: Some(Cardinality::Many),
    })
}

/// What a read of `REPORT` answers on `branch`, `rule` laid over it.
async fn report_rows<S: PeerSpace>(
    branch: &crate::Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(Entity, Value)>> {
    answered(branch, session, rule, true).await
}

/// A fact under a relation only the notation's laid rules conclude is
/// written into no layer by this replica: an assertion into the primary
/// or into `session:`, through a branch's transaction or a stack, is
/// refused, `ReservedRelation`, and writes nothing; an inductive rule
/// writing one into `session:` or `memory:` is refused at the commit
/// installing it. A peer's fact there, arriving already written, is held
/// and answers nothing: a read of the relation answers what the rules
/// laid over it derive, and no stored fact.
async fn laid_fact_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let report = concluding(REPORT)?;
    let hello = vec![("doc:1".parse::<Entity>()?, Value::String("hello".into()))];
    let (repo, branch) = seeded(session, peer, "main").await?;
    fn reserved<T>(result: &Result<T, crate::CommitError>) -> bool {
        matches!(
            result,
            Err(crate::CommitError::Fact(
                dialog_corpus::DialogCorpusError::ReservedRelation(said)
            )) if said.contains(REPORT)
        )
    }

    for into in ["primary", "session:"] {
        let before = branch.revision();
        let statement = forged()?;
        let transaction = match into {
            "primary" => branch.transaction().assert(statement),
            _ => branch
                .transaction()
                .assert(statement.at(crate::session_layer())),
        };
        let committed = transaction.commit().publish().perform(session).await;
        assert!(reserved(&committed), "{into}: {committed:?}");
        assert_eq!(branch.revision(), before, "{into}: nothing is written");
    }
    let stack = branch.stack().perform(session).await?;
    let staged = stack
        .assert(forged()?.at(crate::session_layer()))
        .perform(session)
        .await;
    assert!(reserved(&staged), "a stack's write is refused: {staged:?}");
    assert_eq!(report_rows(&branch, session, &report).await?, hello);

    for layer in ["session:", "memory:"] {
        let rule: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "text": { "the": REPORT, "as": "text:", "in": layer } } },
            "when": [{
                "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "title": { "?": { "name": "text" } }
                }
            }]
        }))?;
        let before = branch.revision();
        let committed = branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(session)
            .await;
        assert!(reserved(&committed), "{layer}: {committed:?}");
        assert_eq!(branch.revision(), before, "{layer}: nothing is written");
        assert!(
            rule_facts(&branch, session, &rule.this()).await?.is_empty(),
            "{layer}: no fact of the rule is written"
        );
    }

    // A peer's fact under the report, arrived and pulled: held, and a
    // read of the report answers what the laid rule derives alone.
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    forged()?.assert(&mut changes);
    arrive(&remote, session, changes).await?;
    branch
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let branch = repo.branch("main").open().perform(session).await?;
    let held: Vec<dialog_corpus::Fact> = branch
        .claims()
        .select(dialog_corpus::Selector::new().of("doc:9".parse::<Entity>()?))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    assert_eq!(held.len(), 1, "the peer's fact is held");
    assert_eq!(
        report_rows(&branch, session, &report).await?,
        hello,
        "the read answers no stored fact"
    );
    assert_eq!(
        answered(&branch, session, &report, false).await?,
        Vec::new(),
        "with no rule laid, the read answers nothing"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_writes_no_fact_under_a_relation_only_the_notation_lays_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    laid_fact_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_no_fact_under_a_relation_only_the_notation_lays_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    laid_fact_scenario(&session, &peer).await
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
