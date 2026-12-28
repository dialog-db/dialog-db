//! A rule that tests, under `unless`, for what it concludes itself. It
//! answers nothing: the analysis sets it aside. It stops no read of what it
//! concludes (#1843): no rule a read makes of it, re-headed onto the concept
//! read or split by relation, fails the read. One that tests for a part of
//! what it concludes answers the rest.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Entity;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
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

/// A premise reading `relations` of the entity `this`, each a text into the
/// variable of its name.
fn reads(relations: &[(&str, &str)]) -> Json {
    let mut with = serde_json::Map::new();
    let mut terms = serde_json::Map::new();
    terms.insert("this".into(), var("this"));
    for (name, the) in relations {
        with.insert(name.to_string(), json!({ "the": the, "as": "text:" }));
        terms.insert(name.to_string(), var(name));
    }
    json!({ "assert": { "with": with }, "where": terms })
}

/// The relations `concludes` of an entity, from its `x/a` and `x/b`, unless
/// `test` holds.
fn unless(concludes: &[(&str, &str)], test: Json) -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": reads(concludes)["assert"]["with"] },
        "when": [reads(&[("a", "x/a"), ("b", "x/b")])],
        "unless": [test]
    }))?;
    Ok(rule.compile()?)
}

/// `y/a` of an entity from its `x/c`.
fn another() -> Result<DeductiveRule> {
    let mut when = reads(&[("a", "x/c")]);
    when["where"]["a"] = var("a");
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": reads(&[("a", "y/a")])["assert"]["with"] },
        "when": [when]
    }))?;
    Ok(rule.compile()?)
}

/// Every row of `relations`, the entity first, sorted.
async fn rows<S: PeerSpace>(
    branch: &Branch,
    env: &Peer<S, Session>,
    relations: &[(&str, &str)],
) -> Result<Vec<Vec<String>>> {
    let read = reads(relations);
    let predicate: ConceptDescriptor = serde_json::from_value(read["assert"].clone())?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    for (name, _) in relations {
        terms.insert(name.to_string(), Term::<Any>::var(*name));
    }
    let found = branch
        .select(ConceptQuery { predicate, terms })
        .perform(env)
        .try_vec()
        .await?;
    let mut rows = found
        .iter()
        .map(|row| {
            let mut values = vec![row.get::<Entity>("this")?.to_string()];
            for (name, _) in relations {
                values.push(row.get::<String>(name)?);
            }
            Ok(values)
        })
        .collect::<Result<Vec<_>>>()?;
    rows.sort();
    Ok(rows)
}

/// A replica that pulls `rule` from another answers every read of what it
/// concludes as it did without it, where `y/a` is stored for alice, where
/// another rule concludes it for bob, both, and neither.
async fn stops_no_read<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
    rule: &DeductiveRule,
    rest: bool,
) -> Result<()> {
    let repo = test_repo(env, peer).await;
    let alice: Entity = "id:alice".parse()?;
    let bob: Entity = "id:bob".parse()?;
    for (stored, concluded) in [(true, true), (true, false), (false, true), (false, false)] {
        let name = format!("{stored}-{concluded}");
        let branch = repo.branch(name.as_str()).open().perform(env).await?;
        let mut facts = branch
            .transaction()
            .assert(the!("x/a").of(alice.clone()).is("a".to_string()))
            .assert(the!("x/b").of(alice.clone()).is("b".to_string()))
            .assert(the!("x/c").of(bob.clone()).is("c".to_string()));
        if stored {
            facts = facts.assert(the!("y/a").of(alice.clone()).is("stored".to_string()));
        }
        if concluded {
            facts = facts.assert(another()?);
        }
        facts.commit().publish().perform(env).await?;

        let far = repo
            .branch(format!("far-{name}"))
            .open()
            .perform(env)
            .await?;
        let theirs = far.transaction().assert(rule.clone()).commit().publish();
        theirs.perform(env).await?;
        let pull = branch.pull(Download::MinimalRanges).from(&far);
        pull.perform(env).await?;
        branch.refresh(env).await?;

        let aside: ConceptDescriptor = serde_json::from_value(json!({ "with": {
            "concept": { "the": "dialog.rule/quarantined", "as": "entity:" }
        } }))?;
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        let aside = branch
            .select(ConceptQuery {
                predicate: aside,
                terms,
            })
            .perform(env)
            .try_vec()
            .await?;
        assert_eq!(aside.len(), 1, "{name}: one rule is reported set aside");

        let row =
            |values: &[&str]| -> Vec<String> { values.iter().map(|v| v.to_string()).collect() };
        let mut expected = Vec::new();
        if stored {
            expected.push(row(&["id:alice", "stored"]));
        }
        if concluded {
            expected.push(row(&["id:bob", "c"]));
        }
        assert_eq!(
            rows(&branch, env, &[("a", "y/a")]).await?,
            expected,
            "{name}"
        );
        let expected = match stored {
            true => vec![row(&["id:alice", "stored", "b"])],
            false => Vec::new(),
        };
        let both = [("a", "y/a"), ("b", "x/b")];
        assert_eq!(rows(&branch, env, &both).await?, expected, "{name}: both");
        assert_eq!(
            rows(&branch, env, &[("b", "x/b")]).await?,
            [row(&["id:alice", "b"])],
            "{name}"
        );
        if rest {
            assert_eq!(
                rows(&branch, env, &[("b", "y/c")]).await?,
                [row(&["id:alice", "b"])],
                "{name}: the rest"
            );
            let both = [("a", "y/a"), ("b", "y/c")];
            assert_eq!(
                rows(&branch, env, &both).await?,
                expected,
                "{name}: with the rest"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_past_a_rule_testing_for_what_it_concludes_among_others() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let rule = unless(&[("a", "y/a")], reads(&[("a", "y/a"), ("b", "x/b")]))?;
    stops_no_read(&env, &peer, &rule, false).await
}

#[dialog_common::test]
async fn it_answers_the_rest_of_a_rule_testing_for_a_part_of_what_it_concludes() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let rule = unless(&[("a", "y/a"), ("b", "y/c")], reads(&[("a", "y/a")]))?;
    stops_no_read(&env, &peer, &rule, true).await
}
