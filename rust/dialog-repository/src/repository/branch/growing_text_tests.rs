//! A stored rule that makes ever longer text out of what it concludes itself
//! fails the reads of that relation, as a rule that counts without end does,
//! and does not take the process's memory first (#1375).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Entity;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::error::EvaluationError;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, the};
use serde_json::{Value as Json, json};

use crate::helpers::test_repo;
use crate::{Branch, Download};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn name() -> Json {
    json!({ "with": { "name": { "the": "x/name", "as": "text:" } } })
}

/// `x/name` of an entity is `first` followed by `second`, two of the names
/// `named` it has.
fn joined(named: &[&str], first: &str, second: &str) -> Result<DeductiveRule> {
    let read = |of: &&str| {
        let terms = json!({ "this": var("this"), "name": var(of) });
        json!({ "assert": name(), "where": terms })
    };
    let mut when: Vec<Json> = named.iter().map(read).collect();
    when.push(json!({
        "assert": "text/concatenate",
        "where": { "first": var(first), "second": var(second), "is": var("name") }
    }));
    let rule: DeductiveRuleDescriptor =
        serde_json::from_value(json!({ "deduce": name(), "when": when }))?;
    Ok(rule.compile()?)
}

/// The texts `branch` reads under `the`.
async fn read<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>, EvaluationError> {
    let predicate: ConceptDescriptor =
        serde_json::from_value(json!({ "with": { "value": { "the": the, "as": "text:" } } }))
            .expect("a concept of one field");
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(env)
        .try_vec()
        .await?;
    let texts = rows.iter().map(|row| row.get::<String>("value"));
    Ok(texts.collect::<Result<_, _>>().expect("a text"))
}

/// `rule` arrives from another replica: a read of `x/name` fails, and the
/// replica goes on reading and writing the rest.
async fn fails_its_own_reads(rule: DeductiveRule) -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let far = repo.branch("far").open().perform(&env).await?;
    let alice: Entity = "id:alice".parse()?;
    let facts = branch
        .transaction()
        .assert(the!("x/name").of(alice.clone()).is("a".to_string()))
        .assert(the!("x/title").of(alice.clone()).is("t".to_string()));
    facts.commit().publish().perform(&env).await?;
    let theirs = far.transaction().assert(rule).commit().publish();
    theirs.perform(&env).await?;
    let pull = branch.pull(Download::MinimalRanges).from(&far);
    pull.perform(&env).await?;
    branch.refresh(&env).await?;

    assert!(matches!(
        read(&branch, &env, "x/name").await,
        Err(EvaluationError::FixpointDivergence { .. })
    ));
    assert_eq!(read(&branch, &env, "x/title").await?, ["t"]);
    let more = branch
        .transaction()
        .assert(the!("x/note").of(alice).is("n".to_string()));
    more.commit().publish().perform(&env).await?;
    assert_eq!(read(&branch, &env, "x/note").await?, ["n"]);
    Ok(())
}

#[dialog_common::test]
async fn it_ends_a_rule_that_doubles_the_text_it_makes() -> Result<()> {
    fails_its_own_reads(joined(&["n"], "n", "n")?).await
}

/// Two texts of a rule's own joined to each other: many of a middling size
/// within one round, so no single text is large.
#[dialog_common::test]
async fn it_ends_a_rule_that_joins_every_two_texts_it_makes() -> Result<()> {
    fails_its_own_reads(joined(&["n", "k"], "n", "k")?).await
}
