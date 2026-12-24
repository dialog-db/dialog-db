//! A live query keeps the plan of a body while it reads the changes of one
//! poll (#1369), and answers as a fresh one does: with several facts
//! changed in one commit, and with the rules it reads through installed and
//! retracted between commits. Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{ConceptConclusion, ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

const CARDS: usize = 12;
const AUTHORS: usize = 4;

fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": { "?": { "name": of } }, "is": { "?": { "name": is } } }
    })
}

/// A rule writing `the` of `?of` as `?name` where `when` holds.
fn rule(the: &str, of: &str, when: Vec<Json>) -> Result<DeductiveRule> {
    Ok(serde_json::from_value::<DeduceDescriptor>(json!({
        "deduce": [{
            "attribute": { "the": the, "cardinality": "many" },
            "of": { "?": { "name": of } },
            "is": { "?": { "name": "name" } }
        }],
        "when": when
    }))?
    .compile()?)
}

fn thing(kind: &str, at: usize) -> Result<Entity> {
    Ok(format!("{kind}:{at}").parse()?)
}

/// Every author's `the` as of `round`.
fn called(facts: &mut Changes, the: &str, round: usize) -> Result<()> {
    for at in 0..AUTHORS {
        facts.associate(
            the.parse()?,
            thing("author", at)?,
            Value::String(format!("{the} {at} as of {round}")),
            Cardinality::One,
        );
    }
    Ok(())
}

fn rows(rows: &[ConceptConclusion]) -> BTreeSet<String> {
    rows.iter()
        .map(|row| format!("{} {:?}", row.entity(), row.source().value_of("x")))
        .collect()
}

async fn kept_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let byline = rule(
        "card/byline",
        "card",
        vec![
            read("card/author", "card", "author"),
            read("author/name", "author", "name"),
        ],
    )?;
    // Another way to an author's name, there in some of the rounds only.
    let alias = rule(
        "author/name",
        "author",
        vec![read("author/alias", "author", "name")],
    )?;
    let mut first = Changes::new();
    byline.assert(&mut first);
    for at in 0..CARDS {
        first.associate(
            "card/author".parse()?,
            thing("card", at)?,
            Value::Entity(thing("author", at % AUTHORS)?),
            Cardinality::Many,
        );
    }
    called(&mut first, "author/name", 0)?;
    called(&mut first, "author/alias", 0)?;
    arrive(&branch, session, first).await?;
    branch.refresh(session).await?;

    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("x".into(), Term::var("x"));
    let asked = ConceptQuery {
        predicate: serde_json::from_value(
            json!({ "with": { "x": { "the": "card/byline", "cardinality": "many" } } }),
        )?,
        terms,
    };
    let mut subscription = branch.subscribe(asked.clone());
    subscription.poll(session).await?;
    assert_eq!(rows(subscription.results()).len(), CARDS);

    let mut named = 0;
    for round in 1..=6 {
        let mut facts = Changes::new();
        let aliased = (2..=4).contains(&round);
        match round {
            2 => alias.clone().assert(&mut facts),
            5 => alias.clone().retract(&mut facts),
            _ => {}
        }
        // Names are written only where no rule also concludes them: what
        // such a write replaces is not asked here.
        if matches!(round, 1 | 6) {
            called(&mut facts, "author/name", round)?;
            named = round;
        }
        called(&mut facts, "author/alias", round)?;
        branch
            .transaction()
            .assert(facts)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let maintained = subscription.maintenances();
        subscription.poll(session).await?;
        let fresh = branch
            .query()
            .select(asked.clone())
            .perform(session)
            .try_vec()
            .await?;
        let mut expected = BTreeSet::new();
        for at in 0..CARDS {
            let author = at % AUTHORS;
            let mut names = vec![format!("author/name {author} as of {named}")];
            if aliased {
                names.push(format!("author/alias {author} as of {round}"));
            }
            for name in names {
                expected.insert(format!(
                    "{} {:?}",
                    thing("card", at)?,
                    Some(Value::String(name))
                ));
            }
        }
        assert_eq!(rows(&fresh), expected, "round {round}");
        assert_eq!(rows(subscription.results()), expected, "round {round}");
        if !matches!(round, 2 | 5) {
            assert!(
                subscription.maintenances() > maintained,
                "round {round} is kept up, not read anew"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_answers_as_a_fresh_query_with_plans_kept_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    kept_scenario(&session, &peer).await
}

/// Native only: the web has no filesystem. The web run of
/// `it_answers_as_a_fresh_query_with_plans_kept_on_a_volatile_branch` pins
/// the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_as_a_fresh_query_with_plans_kept_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    kept_scenario(&session, &peer).await
}
