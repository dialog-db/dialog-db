//! A rule whose head has a field that may be missing deduces a row for
//! every entity its body matches, the field absent where the entity has
//! no value for it, and that row is read back with the field absent: by a
//! concept premise over the head, by attribute premises over the derived
//! relations, and by another rule reading the head. Each scenario runs on
//! the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeQuery, Cardinality, ConceptQuery, DeductiveRule, OptionalAttributeQuery, Parameters,
    Premise, Proposition, Relation, Term, the,
};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

/// A card: a required `title` and a `due` that may be missing.
fn card() -> Json {
    json!({ "with": {
        "title": { "the": "probe.card/title", "as": "text:" },
        "due": { "the": "probe.card/due", "as": "text:", "optional": true }
    } })
}

/// A card of every task, its `due` the task's where it has one.
fn carding() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": card(),
        "when": [{
            "assert": { "with": {
                "title": { "the": "probe.task/title", "as": "text:" },
                "due": { "the": "probe.task/due", "as": "text:", "optional": true }
            } },
            "where": {
                "this": variable("this"),
                "title": variable("title"),
                "due": variable("due")
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A listing of every card, read through the card concept, its `due`
/// carried over where the card has one.
fn listing() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "title": { "the": "probe.listing/title", "as": "text:" },
            "due": { "the": "probe.listing/due", "as": "text:", "optional": true }
        } },
        "when": [{
            "assert": card(),
            "where": {
                "this": variable("this"),
                "title": variable("title"),
                "due": variable("due")
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A row of every task, as the notation reports a query's row: fields
/// of no declared type, each of many values, `due` the task's where it
/// has one.
fn row() -> Json {
    json!({ "with": {
        "title": { "the": "probe.row/title", "cardinality": "many" },
        "due": { "the": "probe.row/due", "cardinality": "many", "optional": true }
    } })
}

fn rowing() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": row(),
        "when": [{
            "assert": { "with": {
                "title": { "the": "probe.task/title", "as": "text:" },
                "due": { "the": "probe.task/due", "as": "text:", "optional": true }
            } },
            "where": {
                "this": variable("this"),
                "title": variable("title"),
                "due": variable("due")
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A task with a due date and one without, and both rules.
async fn seed<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<()> {
    let dated: Entity = "id:dated".parse()?;
    let undated: Entity = "id:undated".parse()?;
    branch
        .transaction()
        .assert(
            the!("probe.task/title")
                .of(dated.clone())
                .is("dated".to_string()),
        )
        .assert(the!("probe.task/due").of(dated).is("monday".to_string()))
        .assert(
            the!("probe.task/title")
                .of(undated)
                .is("undated".to_string()),
        )
        .assert(&carding()?)
        .assert(&listing()?)
        .assert(&rowing()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// `{title, due}` of `concept`, read as a concept premise.
fn through_concept(concept: Json) -> Result<Premise> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("title".into(), Term::var("title"));
    terms.insert("due".into(), Term::var("due"));
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: serde_json::from_value(concept)?,
        terms,
    })))
}

/// `(?this title ?title)` and, where there is one, `(?this due ?due)`,
/// read as attribute premises.
fn through_attributes(title: &str, due: &str) -> Vec<Premise> {
    vec![
        AttributeQuery::new(
            Term::from(relation(title)),
            Term::<Entity>::var("this"),
            Term::var("title"),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into(),
        OptionalAttributeQuery::new(
            Term::from(relation(due)),
            Term::<Entity>::var("this"),
            Term::var("due"),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into(),
    ]
}

/// Each row as `title due`, `-` for an absent due, sorted.
fn spelled(rows: &[PremiseRow]) -> Vec<String> {
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            let field = |name: &str| match row.get(name) {
                Some(Value::String(text)) => text.clone(),
                Some(other) => format!("{other:?}"),
                None => "-".to_string(),
            };
            format!("{} {}", field("title"), field("due"))
        })
        .collect();
    spelled.sort();
    spelled
}

async fn rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    premises: Vec<Premise>,
) -> Result<Vec<String>> {
    let query = PremiseQuery::new(premises, ["title", "due"])?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(spelled(&rows))
}

async fn reads_back<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    seed(&branch, session).await?;
    let both = vec!["dated monday".to_string(), "undated -".to_string()];

    assert_eq!(
        rows(&branch, session, vec![through_concept(card())?]).await?,
        both,
        "a concept premise over the head"
    );
    assert_eq!(
        rows(
            &branch,
            session,
            through_attributes("probe.card/title", "probe.card/due")
        )
        .await?,
        both,
        "attribute premises over the derived relations"
    );
    assert_eq!(
        rows(
            &branch,
            session,
            through_attributes("probe.row/title", "probe.row/due")
        )
        .await?,
        both,
        "attribute premises over a head of untyped fields of many values"
    );
    assert_eq!(
        rows(&branch, session, vec![through_concept(row())?]).await?,
        both,
        "a concept premise over a head of untyped fields of many values"
    );
    let listed = json!({ "with": {
        "title": { "the": "probe.listing/title", "as": "text:" },
        "due": { "the": "probe.listing/due", "as": "text:", "optional": true }
    } });
    assert_eq!(
        rows(&branch, session, vec![through_concept(listed)?]).await?,
        both,
        "a rule reading the head, read through its own"
    );
    assert_eq!(
        rows(
            &branch,
            session,
            through_attributes("probe.listing/title", "probe.listing/due")
        )
        .await?,
        both,
        "a rule reading the head, read through its relations"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_back_a_deduced_field_that_may_be_missing_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reads_back(&session, &peer).await
}

/// Native only: see
/// `it_reads_back_a_deduced_field_that_may_be_missing_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_back_a_deduced_field_that_may_be_missing_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reads_back(&session, &peer).await
}
