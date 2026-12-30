//! A rule that asks a formula an application registered
//! (`dialog_query::formula::registered`) answers laid over a query, and is
//! stored nowhere: a commit writing one, deductive or inductive, to the branch
//! or to a layer, is refused, `RuleError::ApplicationFormula`, and writes
//! nothing. A peer's is set aside and reported, on a device that has the
//! application and on one that has not, and every other rule answers as
//! before.
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::formula::registered::register;
use dialog_query::query::Output as _;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Formula, InductiveRule, Parameters, Term,
};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, RuleError};

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The kind of thing a selector names.
#[derive(Formula, Debug, Clone)]
#[formula(name = "shop/kind")]
pub struct Kind {
    /// The selector.
    pub of: String,
    /// What comes before its first `:`.
    #[output]
    pub is: String,
}

impl Kind {
    fn compute(input: KindInput) -> Vec<Self> {
        let KindInput { of } = input;
        let kind = of.split_once(':').map(|(kind, _)| kind.to_string());
        kind.into_iter()
            .map(|is| Kind { of: of.clone(), is })
            .collect()
    }
}

/// The premises of a rule that asks `formula` of a view's source.
fn asking(formula: &str) -> serde_json::Value {
    json!([
        {
            "assert": { "with": { "source": { "the": "view/source", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "source": { "?": { "name": "source" } }
            }
        },
        {
            "assert": formula,
            "where": {
                "of": { "?": { "name": "source" } },
                "is": { "?": { "name": "text" } }
            }
        }
    ])
}

/// `attribute` of a view, deduced through `formula`.
fn deducing(attribute: &str, formula: &str) -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "text": { "the": attribute, "as": "text:" } } },
        "when": asking(formula)
    }))?)
}

/// What `rule` concludes on `branch`, `rule` laid over the query or not.
async fn answered<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
    laid: bool,
) -> Result<Vec<Value>> {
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
    Ok(rows
        .iter()
        .filter_map(|row| row.source().value_of("text").cloned())
        .collect())
}

/// What `branch` answers under the rule diagnostic `attribute`.
async fn diagnosed<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    attribute: &str,
) -> Result<Vec<(Entity, String)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("text".into(), Term::var("text"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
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

/// The body of `rule` with the formula it asks named `shop/kinx`: what a
/// device whose application registered no `shop/kind` finds, a body asking a
/// formula it has never heard of.
fn unheard_of(rule: &DeductiveRule) -> Vec<u8> {
    let mut body = rule.encode();
    let at = body
        .windows(9)
        .position(|name| name == b"shop/kind")
        .expect("the body names the formula");
    body[at + 8] = b'x';
    body
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    register::<Kind>()?;
    let kind = deducing("view/kind", "shop/kind")?;
    let shout = deducing("view/shout", "text/upper-case")?;
    let inductive: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "text": { "the": "view/kind", "as": "text:" } } },
        "when": asking("shop/kind")
    }))?;
    let space = [Value::from("space".to_string())];
    let shouted = [Value::from("SPACE:GARDEN".to_string())];

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("view/source")
                .of("view:1".parse::<Entity>()?)
                .is("space:garden".to_owned()),
        )
        .assert(&shout)
        .commit()
        .publish()
        .perform(session)
        .await?;

    // Laid over a query, it answers.
    assert_eq!(answered(&branch, session, &kind, true).await?, space);
    assert_eq!(answered(&branch, session, &kind, false).await?, []);

    // Stored, it is refused by name and nothing is written, whichever kind
    // of rule it is and wherever it is written.
    let transactions = [
        ("deduced", kind.this(), branch.transaction().assert(&kind)),
        (
            "induced",
            inductive.this(),
            branch.transaction().assert(&inductive),
        ),
        (
            "deduced in the session",
            kind.this(),
            branch
                .transaction()
                .assert((&kind).at(crate::session_layer())),
        ),
    ];
    for (which, entity, transaction) in transactions {
        let before = branch.revision();
        let committed = transaction.commit().publish().perform(session).await;
        assert!(
            matches!(
                &committed,
                Err(CommitError::InvalidRule {
                    rule,
                    reason: RuleError::ApplicationFormula { formula },
                }) if *rule == entity && formula == "shop/kind"
            ),
            "{which}: {committed:?}"
        );
        assert_eq!(branch.revision(), before, "{which}: nothing is written");
        assert!(
            rule_facts(&branch, session, &entity).await?.is_empty(),
            "{which}: no fact of the rule is written"
        );
    }
    assert_eq!(answered(&branch, session, &kind, false).await?, []);

    // A peer stored one all the same, and beside it another whose formula
    // this device has not.
    let other: Entity = "rule:other".parse()?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&kind).assert(&mut changes);
    AttributeStatement {
        the: "dialog.rule/source".parse()?,
        of: other.clone(),
        is: Value::Bytes(unheard_of(&kind)),
        cardinality: Some(Cardinality::Many),
    }
    .assert(&mut changes);
    AttributeStatement {
        the: "dialog.rule/conclusion".parse()?,
        of: other.clone(),
        is: Value::Entity(kind.conclusion().this()),
        cardinality: Some(Cardinality::Many),
    }
    .assert(&mut changes);
    arrive(&remote, session, changes).await?;
    branch
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let branch = repo.branch("main").open().perform(session).await?;
    for entity in [&kind.this(), &other] {
        assert!(
            !rule_facts(&branch, session, entity).await?.is_empty(),
            "the peer's rule {entity} is held"
        );
    }
    let mut errors = diagnosed(&branch, session, "dialog.rule/error").await?;
    errors.sort_by_key(|(entity, _)| *entity == other);
    assert!(
        matches!(errors.as_slice(), [(one, asked), (two, unheard)]
            if *one == kind.this()
                && asked.starts_with("application-formula:")
                && asked.contains("shop/kind")
                && *two == other
                && unheard.contains("shop/kinx")),
        "{errors:?}"
    );

    // Neither answers, and nothing else is changed by them.
    assert_eq!(answered(&branch, session, &kind, false).await?, []);
    assert_eq!(answered(&branch, session, &shout, false).await?, shouted);
    assert_eq!(answered(&branch, session, &kind, true).await?, space);
    branch
        .transaction()
        .assert(
            dialog_query::the!("view/source")
                .of("view:2".parse::<Entity>()?)
                .is("plain".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(answered(&branch, session, &kind, true).await?, space);
    Ok(())
}

#[dialog_common::test]
async fn it_stores_no_rule_asking_an_applications_formula_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one, and the web run of
/// `it_stores_no_rule_asking_an_applications_formula_on_a_volatile_branch`
/// covers the browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_no_rule_asking_an_applications_formula_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
